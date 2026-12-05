# The codex driver

How auriga drives `codex` (verified against codex-cli 0.167.0 with gpt-6-luna; recordings in
[`fixtures/codex/0.167.0`](../fixtures/codex/0.167.0)). The protocol is `codex app-server`'s
JSON-RPC 2.0; `codex app-server generate-json-schema --out DIR` (or `generate-ts`) prints the
installed version's full schema, and the shapes below were checked against it.

## Process

```
codex app-server        # cwd = temp dir; one process per account, shared by its sessions
```

- One app-server per account: the default account (`CODEX_HOME` and `CODEX_SQLITE_HOME` removed
  from the environment) or an added one (`CODEX_HOME=<dir>`, `CODEX_SQLITE_HOME=$HOME/.codex`, as
  frnk does: a fresh per-account state DB times out backfilling). Sessions that opt into API keys get
  their own server. Each session is one codex **thread** on it.
- The server lives while a session (or a probe) holds it: the last session's idle stop or close
  stops the process. A server that does not answer `turn/interrupt` or `thread/unsubscribe` within
  3 s on close is killed (every session on it sees its process exit and resumes on its next turn).
- Environment: the same builder as claude (login-shell `PATH`, `OPENAI_API_KEY`, `CODEX_API_KEY`
  and every `*_API_KEY` removed unless the session opts in). `$AURIGA_CODEX_BIN` overrides the binary.
- Messages are one JSON object per line; codex omits `"jsonrpc"` on what it sends and accepts it
  on what it receives.

## Messages auriga sends

| method | params | notes |
| --- | --- | --- |
| `initialize` | `{clientInfo:{name:"auriga",title,version}, capabilities:{experimentalApi:true, requestAttestation:false, optOutNotificationMethods:[hook/started, hook/completed, turn/moderationMetadata, mcpServer/startupStatus/updated, thread/readState/changed, rawResponse*]}}` | → `{userAgent:"auriga/0.167.0 (…)", codexHome, platformFamily, platformOs}`. The version after `auriga/` is **codex's**. Then the `initialized` notification. |
| `account/read` | `{}` | → `{account:{type:"chatgpt", email, planType, workspaceName} \| {type:"apiKey"} \| null, requiresOpenaiAuth}` → `providers.probe` |
| `account/rateLimits/read` | none | → `{rateLimits:{limitId:"codex", primary:{usedPercent, windowDurationMins, resetsAt}, secondary, credits, planType, rateLimitReachedType}, rateLimitsByLimitId, rateLimitResetCredits, …}` |
| `model/list` | `{}` | → `{data:[{id, hidden, supportedReasoningEfforts, defaultReasoningEffort, …}]}` |
| `thread/start` | `{cwd, approvalPolicy, sandbox, model?, config?}` | → `{thread:{id, sessionId, …}, model, approvalPolicy, sandbox:{type,…}, reasoningEffort}`; `thread/started` races the response |
| `thread/resume` | `{threadId, cwd, approvalPolicy, sandbox, model?, config?, excludeTurns:true}` | unknown id → error `-32600` `no rollout found for thread id <id>`; a non-UUID → `invalid session id: …` |
| `turn/start` | `{threadId, input:[{type:"text", text, text_elements:[]}], approvalPolicy, sandboxPolicy, model?, effort?}` | → `{turn:{id, status:"inProgress", items:[], …}}`; overrides apply to later turns too |
| `turn/steer` | `{threadId, expectedTurnId, input}` | → `{turnId}`; the input shows up as a `userMessage` item in the running turn. Idle: error `no active turn to steer`. |
| `turn/interrupt` | `{threadId, turnId}` | → `{}`, then `turn/completed` with `status:"interrupted"`. Idle: error `no active turn to interrupt`. |
| `thread/unsubscribe` | `{threadId}` | → `{status:"unsubscribed"}` (on close) |

### Policy

| auriga mode | `approvalPolicy` | `sandbox` / `sandboxPolicy` | auriga answers by itself |
| --- | --- | --- | --- |
| `ask` | `untrusted` | `workspace-write` / `{type:"workspaceWrite", writableRoots:allow_dirs, networkAccess:network}` | nothing |
| `auto_edits` | `untrusted` | same | patches whose every path is inside cwd / `allow_dirs` |
| `auto` | `on-request` | same, `networkAccess:false` | patches inside cwd / `allow_dirs` |
| `full` | `untrusted` | `danger-full-access` / `{type:"dangerFullAccess"}` | every approval except `always_ask` |

- Never `never`: it rejects requests silently. `untrusted` asks before every command codex does not
  know to be read-only (anything with `&&` included) and before every patch, so auriga's policy,
  including `always_ask`, sees them. An approved command still runs in the sandbox.
- `auto` lets codex run whatever its sandbox allows. The sandbox has no network in `auto`, so a
  publishing command (`git push`) fails inside it and the model's escalation request reaches
  `always_ask`. `[eng-call]`
- `network: false` also sets `config: {web_search: "disabled"}` (a bad value fails `thread/start`
  with `failed to load configuration: unknown variant …`).
- Verified live: `ask` asks for commands and patches; `full` asked for `touch c.txt` and auriga
  allowed it (`answered_by: "policy"`).

## Messages codex sends

Notifications carry `threadId` (or `thread.id`) and are routed to that session;
`account/rateLimits/updated` has none and goes to every session on the server.

| message | auriga |
| --- | --- |
| `turn/started {threadId, turn}` | the running turn's id |
| `item/started` / `item/completed {item, threadId, turnId}` | items by `item.type`: `agentMessage` and `plan` → `message`; `reasoning {summary[], content[]}` → `reasoning`; `commandExecution {command, cwd, status, aggregatedOutput, exitCode}` → `command`; `fileChange {changes:[{path, kind:{type:add\|delete\|update}, diff}], status}` → `file_change`; `mcpToolCall {server, tool, arguments, result, error}` and `dynamicToolCall` → `tool`; `webSearch {query, action}` → `web`; `collabAgentToolCall` / `subAgentActivity` → `subagent`; `userMessage`, `hookPrompt`, `functionCallOutput` hidden; `contextCompaction` → `session.notice compacted`; others → `tool` named after the type |
| `item/agentMessage/delta`, `item/reasoning/summaryTextDelta`, `item/reasoning/textDelta`, `item/plan/delta` | `item.delta` `text` |
| `item/commandExecution/outputDelta` | `item.delta` `output` |
| `item/fileChange/patchUpdated {itemId, changes}` | `item.updated` |
| `turn/plan/updated {plan:[{step, status: pending\|inProgress\|completed}]}` | one `plan` item per turn |
| `thread/tokenUsage/updated {tokenUsage:{total, last, modelContextWindow}}` | the thread's cumulative totals; the turn's `usage` is the difference |
| `account/rateLimits/updated {rateLimits}` | a `rate_limit` item, once per turn unless it changes. `windowDurationMins` 300 → `five_hour`, 10080 → `seven_day`; `usedPercent ≥ 100` → `rejected` |
| `error {error:{message, codexErrorInfo}, willRetry}` | `willRetry` → `session.notice api_retry`; else kept for the turn's failure |
| `turn/completed {turn:{id, status, error, durationMs}}` | `usage` item + `turn.terminal`; open items are closed (`cancelled`) |
| `serverRequest/resolved {requestId}` | a request still pending in auriga is withdrawn |
| `thread/status/changed`, `thread/settings/updated`, `turn/diff/updated`, `account/updated`, … | ignored |

Failure classes: `codexErrorInfo` `usageLimitExceeded` / `rateLimitExceeded` / HTTP 429 →
`usage_limit` with `reset_at` from the rejected rate-limit window (the session goes `idle` +
`limited`); `unauthorized` / 401 / 403 / login wording → `auth`; `no rollout found` /
`thread not found` / `invalid session id` → `resume_lost`; else `provider_error`.

## Requests (server → auriga)

| request | auriga request | answers |
| --- | --- | --- |
| `item/commandExecution/requestApproval {itemId, command, cwd, commandActions, reason?, networkApprovalContext?, proposedExecpolicyAmendment?, availableDecisions}` | approval `command` (`network` with a network context), `input.command` without the shell wrapper (`/bin/zsh -lc '…'`), `raw_command`, `item_id` | allow → `accept`, allow_for_session → `acceptForSession` when offered else `accept`, deny → `decline`, deny_and_stop → `cancel` |
| `item/fileChange/requestApproval {itemId, reason?, grantRoot?}` | approval `file`; paths and diffs come from the `fileChange` item that started just before | `accept` / `acceptForSession` / `decline` / `cancel` |
| `item/permissions/requestApproval {permissions, reason}` | approval `network` or `file` | `{permissions: <requested>, scope: turn\|session}`; deny grants `{}` |
| `item/tool/requestUserInput {questions:[{id, header, question, options, isOther}]}` | question | `{answers:{<id>:{answers:[<label>]}}}`; deny answers `{}` and deny_and_stop interrupts |
| `mcpServer/elicitation/request {serverName, mode, message}` | approval `tool` | `{action: accept\|decline\|cancel, content}` |
| anything else (`item/tool/call`, `account/chatgptAuthTokens/refresh`, `attestation/generate`, legacy v1 approvals) | – | JSON-RPC error `-32601` |

The request's JSON-RPC id (a number per server) is the driver key.

## Surprises found in the spike

- `item/started` for a command or patch arrives **before** its approval request, already
  `inProgress`; the request carries only the item id (patches: no paths, no diff).
- An interrupted command never gets its `item/completed`; `turn/completed` (`interrupted`) arrives
  with `items: []`. auriga closes the open items as `cancelled`.
- Untrusted command approvals offer `availableDecisions: ["accept", {acceptWithExecpolicyAmendment},
  "cancel"]`: no `decline`, no `acceptForSession`. `decline` still works (the item completes
  `declined`). auriga never sends `acceptWithExecpolicyAmendment`: it writes a rule into the user's
  `~/.codex/rules/`, and "for session" never touches the user's files, so allow_for_session on such a
  command is a one-time accept.
- `fileChange` diffs are the file content for `add` (auriga prefixes `+`), a unified diff for `update`.
- Token usage is cumulative per thread and repeated (with the same totals) after a steer; the
  first report after a resume includes earlier turns, so the baseline is `total − last`.
- `account/rateLimits/updated` repeats the same snapshot after every model call.
- The user's codex config applies to auriga's threads: `AGENTS.md`, hooks (`hook/*`), MCP servers
  (`mcpServer/startupStatus/updated`), the thread's default `reasoningEffort`. A thread started with
  a `model` and no effort used the config's effort; auriga sends `effort` per turn when set.
- `thread/resume` works across app-server processes (verified after an aurigad restart); a lost
  thread fails with `no rollout found for thread id …`, which auriga treats as `resume_lost`.
- `turn/steer` needs `expectedTurnId`; codex folds the input into the running turn (no new turn).
- The app-server dies with its parent; nothing is left behind after aurigad stops.
