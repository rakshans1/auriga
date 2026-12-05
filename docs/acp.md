# The ACP driver

How auriga drives agents that speak the [Agent Client Protocol](https://agentclientprotocol.com)
on stdio: Antigravity (`agy`), Grok Build (`grok`), opencode and Gemini CLI. One generic driver
(`crates/driver-acp`) plus a per-agent quirks table (`agents.rs`). Provider ids are `acp:<agent>`;
the CLI accepts the short names (`auriga run grok …`).

Recordings: [`fixtures/acp/grok/1.0.70`](../fixtures/acp/grok/1.0.70) and
[`fixtures/acp/agy/1.4.12`](../fixtures/acp/agy/1.4.12), sanitised (home paths, hostnames,
signatures, sign-in links and noisy `_x.ai/*` announcements removed). `*.in.jsonl` is what auriga
sent, `*.out.jsonl` what the agent printed. `AURIGA_ACP_TRACE=<file>` in aurigad's environment
appends every line in both directions (`>` sent, `<` received), which is how `e2e`/`resume` were
captured.

The JSON-RPC client is auriga's own (~300 lines, `rpc.rs`), not the `agent-client-protocol` crate:
that crate's client futures are `!Send` (a `LocalSet` per connection), it types away the vendor
`_meta` and `_x.ai/*` extensions the quirks depend on, and auriga needs one extra behaviour: the
`session/prompt` answer is delivered in order with the `session/update`s, not to a waiting future,
so the turn end never overtakes the updates before it.

## Verified invocations

| agent | version | command | notes |
| --- | --- | --- | --- |
| agy | 1.4.12 | `agy acp` | env `AGY_CLI_DISABLE_AUTO_UPDATE=true`; uses the CLI's own sign-in (`~/.gemini/antigravity-cli`) |
| grok | 1.0.70 | `grok --permission-mode <default\|auto> [--add-dir D…] [--disable-web-search] agent stdio` | env `GROK_DISABLE_AUTOUPDATER=1`; argv overrides the user's config so an "always approve" there cannot leak in |
| opencode | 1.17.11 | `opencode acp` | handshake and `session/new` verified; turns [unverified] |
| gemini | – | `gemini --experimental-acp` | not installed here: [unverified] |

All run with auriga's environment (login-shell `PATH`, every `*_API_KEY` removed unless the policy
allows keys); agy and gemini also lose `GOOGLE_APPLICATION_CREDENTIALS` and
`GOOGLE_GENAI_USE_VERTEXAI`. cwd is the session's cwd.

## Messages auriga sends

```json
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{"fs":{"readTextFile":false,"writeTextFile":false},"terminal":false},"clientInfo":{"name":"auriga","version":"0.1.0"},"_meta":{"clientType":"extension"}}}
{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/w","mcpServers":[],"additionalDirectories":["/extra"]}}
{"jsonrpc":"2.0","id":2,"method":"session/load","params":{"cwd":"/w","mcpServers":[],"sessionId":"<native id>"}}
{"jsonrpc":"2.0","id":3,"method":"session/set_model","params":{"sessionId":"…","modelId":"gemini-4-hydrogen-low"}}
{"jsonrpc":"2.0","id":3,"method":"session/set_config_option","params":{"sessionId":"…","configId":"reasoning_effort","value":"low"}}
{"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"…","prompt":[{"type":"text","text":"…"}],"_meta":{"promptId":"acp_…-1","requestId":"acp_…-1"}}}
{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"…","_meta":{"cancelTrigger":"ctrl_c"}}}
{"jsonrpc":"2.0","id":0,"result":{"outcome":{"outcome":"selected","optionId":"allow-once"}}}
```

- No `fs`/`terminal` client capabilities: the agent reads, writes and runs commands itself. Any
  `fs/*`, `terminal/*` or unknown request from the agent is answered `-32601`.
- `mcpServers` is always empty; agents still load the user's own MCP config (grok does).
- `additionalDirectories` only when the agent advertises
  `sessionCapabilities.additionalDirectories` (agy); grok gets `--add-dir` on argv.
- `model`: `session/set_model` when it is in `models.availableModels`, else a `model` config
  option; a model the agent does not offer fails the turn (`provider_error`, listing what it
  offers). Skipped when already current, and on a resume whose answer lists no models.
- `effort`: the `configOptions` entry with `category: "thought_level"` (grok `reasoning_effort`,
  agy `thought_level`); absent → a `session.notice` warning, not a failure.
- Modes: `session/set_mode` only if `session/new` returns `modes` (neither agy 1.4.12 nor grok
  1.0.70 does). `auto` → `auto`, everything else → `default`: the agent asks and auriga's policy
  answers, so `always_ask` holds in every mode.
- `_meta` on `initialize`/`session/cancel`/`session/prompt`: grok only (see quirks).

## Messages auriga reads

| message | auriga |
| --- | --- |
| `initialize` result `{agentCapabilities:{loadSession, sessionCapabilities}, authMethods}` | `loadSession` gates resume |
| `session/new` result `{sessionId, models:{currentModelId, availableModels}, configOptions, modes?}` | `session.native` (id + model) |
| `session/update` `agent_message_chunk` / `agent_thought_chunk` | `message` / `reasoning` items, `text` deltas; one item per contiguous run |
| `session/update` `tool_call` / `tool_call_update` `{toolCallId, kind, title, status, rawInput, rawOutput, content, locations}` | by `kind`: `execute` → `command` (`rawInput.command`, output from `rawOutput.output_for_prompt`/`output`/`stdout` or text content, `exit_code` only once completed/failed); `edit`/`delete`/`move` → `file_change` (`diff` content → `-old`/`+new` lines, `oldText` null/empty = add); `fetch` → `web`; anything else → `tool` (`server__tool` names split into server/name). `status` `completed`/`failed` completes the item. |
| `session/update` `plan` `{entries:[{content, status}]}` | one `plan` item per turn, updated in place |
| `session/update` `user_message_chunk`, `available_commands_update`, `current_mode_update`, `config_option_update`, `session_info_update`, `usage_update` | ignored |
| `session/request_permission` `{toolCall, options:[{optionId, name, kind}]}` | an approval request (`execute` → command, edits → file, `fetch` → network, else tool); `input` = `rawInput` plus normalised `command` / `file_path` for policy |
| `session/prompt` result `{stopReason, _meta?}` | `turn.terminal` (+ `usage` item) |

Decisions → permission outcome:

| decision | outcome |
| --- | --- |
| allow | `allow_once` (else `allow_always`) |
| allow_for_session | `allow_always` when it is session-scoped (agy: all; grok: only `allow-edits-session`), else `allow_once` |
| deny | `reject_once` (else `reject_always`); the message is not transmitted (ACP has no field) |
| deny_and_stop | `{"outcome":"cancelled"}` then `session/cancel` (the spec's way to stop) |

`reject_always` is never chosen for `deny_and_stop`: it records a standing rule and the turn would
go on. [eng-call]

Stop reasons: `end_turn`, `max_tokens`, `max_turn_requests` → `completed`; `cancelled` →
`interrupted`; `refusal` → agy `usage_limit` (agy maps only QUOTA_EXHAUSTED to refusal), others
`provider_error`; grok `rate_limit` → `usage_limit`; `error` → classified from `agentResult`. A
JSON-RPC error on the prompt is classified from its text (quota / RESOURCE_EXHAUSTED / 429 →
`usage_limit`; -32000, sign-in wording, "not eligible" → `auth`; else `provider_error`).

Resume: `session/load` with the stored native id. The agent replays the conversation as
`session/update`s before answering; auriga already has them and drops them. A load error that is
not auth/usage → `resume_lost` (the manager starts fresh with a summary and a `session.notice`).

## Probe (no tokens)

| agent | how | gives |
| --- | --- | --- |
| agy | `agy --output-format json -p /usage` (a headless slash command, no model turn; frnk's usage meter does the same) | signed in; `limits` from the Gemini group's buckets (`5h` → `five_hour`, `weekly` → `seven_day`, `used = (1 − remaining_fraction) × 100`). Success shape from frnk's fixture [unverified here: this account fails the eligibility check, recorded as `usage_ineligible.json`]. Plan: agy names the tier only in `session/new`'s `_meta.antigravity.tier` ("Google AI Pro · Trial"), which would create a conversation; not reported. |
| grok | `grok models` (exits 0 either way; "You are logged in with grok.com." and the model list) | signed in, models. No plan or limits: no CLI command exposes them; frnk and T3 Code read `~/.grok/auth.json` and call the billing API, which auriga must not do. |
| opencode, gemini | `initialize` handshake | starts and answers [unverified as a sign-in check] |

The manager keeps a driver's fresh `limits`; otherwise it reports the last ones seen in the log.

## Quirks (verified)

**grok 1.0.70**

- Without `--permission-mode default` grok inherits the user's config: here `always approve`
  (`"yolo": true` in `_x.ai/sessions/changed`), and no permission was ever asked.
- `initialize._meta.clientType = "extension"`: as the generic client grok silently denies what its
  auto classifier refuses; as an extension it asks.
- In `default` mode benign commands (`sleep 40 && echo done`) run without asking; writes and `rm`
  ask.
- Turn end arrives three times: `_x.ai/session_notification` `turn_completed` (with usage),
  `_x.ai/session/prompt_complete`, then the `session/prompt` answer. auriga ends the turn on the
  first of the latter two whose `promptId` matches the one it sent in `_meta` (grok echoes it).
- **After `session/cancel` without `_meta.cancelTrigger:"ctrl_c"` grok never answers the
  `session/prompt` request**; only `prompt_complete` (`stopReason: cancelled`) arrives
  (`cancel.out.jsonl`). With `ctrl_c` it answers both (`e2e.out.jsonl`).
- Rejecting a permission (`reject-once`) ends the turn with `stopReason: cancelled`, so a `deny`
  in auriga ends grok's turn as `interrupted`, not `completed` (`approve.out.jsonl`).
- The first `tool_call` has no `kind`; it comes in `_meta["x.ai/tool"].kind` (`write`, `execute`)
  and in the next `tool_call_update`. Execute content blocks hold the *description*; output is in
  `rawOutput.output_for_prompt`. `exit_code: 0` is reported while still running.
- Option ids: `allow-edits-session` (session-scoped), `always-allow` ("don't ask again for bash
  commands": a persistent project grant, never chosen), `allow-once`, `reject-once`,
  `reject-always`. Permission request ids are numbers from 0.
- Cost: `usage.costUsdTicks` in units of 1e-10 USD.
- `session/load` replays history (including `_x.ai/session/update` hook runs marked
  `isReplay`) and answers; an unknown id answers `-32603 "Path not found."`
  (`data.code: FS_NOT_FOUND`).
- Steer: `_x.ai/interject {sessionId, text}` answered `{status:"queued"}` (from T3 Code)
  [unverified here].
- `_x.ai/ask_user_question` becomes a question request, answered
  `{outcome:"accepted", answers:{question:[labels]}}` (shape from T3 Code) [unverified here].

**agy 1.4.12**

- `initialize`, `session/new`, `session/load`, `session/set_model` work. No `modes`; models are
  `gemini-4-hydrogen-{low,medium,high,xhigh}` plus a `thought_level` config option.
- An account that fails Google's eligibility check (`403 PERMISSION_DENIED VALIDATION_REQUIRED`
  in agy's log) does not fail the prompt: agy replies with the message `⚠ Verification Required`
  and `stopReason: end_turn`. auriga turns exactly that reply into a failed turn with class `auth`.
  `/usage` reports the same as `{"status":"ERROR","error":"Eligibility check failed: …"}`.
- **`session/load` of an unknown id succeeds** (returns models, replays nothing). auriga treats
  a load with no conversation replayed as `resume_lost` (a session with no turns yet also
  replays nothing; restarting it fresh loses nothing).
- `agentCapabilities` is sent twice, camelCase and snake_case.

**opencode 1.17.11**: `initialize` (loadSession, sessionCapabilities close/fork/list/resume, auth
method "opencode-login") and `session/new` verified with no prompt.

## Not done / open

- agy turns past the eligibility check (tool calls, permissions, cancel, quota stop) are
  unverified on this machine: the account must be verified in a browser first.
- Steering is supported only for grok; others answer `turn.steer` with an error.
- agy question requests (permission requests with `qN` option ids, per T3 Code) are treated as
  plain approvals.
- Background wakes (grok `task-completed-*` prompts, agy finished background commands) after a
  turn are ignored.
