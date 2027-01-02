# auriga protocol

Version 1 (`PROTOCOL_VERSION`). The types live in [`crates/protocol`](../crates/protocol/src); the
machine-readable form is [`schema/auriga.schema.json`](../schema/auriga.schema.json) (`just schema`
regenerates it, `auriga schema` prints it). This page is the contract a UI builds against; when it and
the Rust types disagree, the types win and this page is a bug.

## Transport

`aurigad` speaks **JSON-RPC 2.0**, one JSON object per line (newline-delimited JSON, UTF-8, no
`Content-Length` headers).

| Where | How |
| --- | --- |
| Unix socket | `~/.auriga/aurigad.sock` (or `$AURIGA_SOCKET`; `$AURIGA_HOME` moves the whole dir). File 0600 in a 0700 dir. Many clients at once. |
| stdio | `aurigad --stdio` serves one client on stdin/stdout and exits when stdin closes (for an app that spawns its own daemon). |
| In process | Rust apps link `auriga-core` + drivers and call `SessionManager` directly; same types, same events. |

- Requests carry an `id` (number or string). Each gets exactly one response with that `id`.
  **Responses can arrive out of order**: a slow call (starting a CLI, an interrupt) never blocks the
  connection. Match by `id`.
- Events arrive as notifications: `{"jsonrpc":"2.0","method":"event","params":{"subscription":"sub_1","event":{…}}}`.
- The `auriga` CLI starts `aurigad` in the background when nothing answers on the socket.

## Methods

| Method | Params | Result | What it does |
| --- | --- | --- | --- |
| `providers.list` | – | `{providers: ProviderInfo[]}` | Installed CLIs: `id`, `installed`, `version`, `path`, `supported`. |
| `providers.probe` | `{provider, account?}` | `Probe` | Signed in? `plan`, `email`, `organization`, `api_key_source` (`none` = subscription), `models`, last-known `limits`. **Spends no model tokens** (Claude: the `initialize` handshake only). |
| `accounts.list` | `{provider?}` | `{accounts: Account[]}` | `default` per provider plus added config dirs. |
| `accounts.add` | `{provider, id, dir}` | `Account` | Another sign-in via `CLAUDE_CONFIG_DIR` (Codex: `CODEX_HOME`). |
| `session.create` | `{provider, cwd, account?, model?, effort?, policy?, labels?, env?, input?, resume?}` | `{session: SessionInfo, turn?}` | Creates a session (state `idle`). With `input`, starts the first turn. `cwd` must be an existing absolute directory. `resume` continues an existing native session, see [Continued sessions](#continued-sessions). |
| `session.resume` | `{session}` | `SessionInfo` | Reopens an `ended` session (to `idle`). The CLI process starts lazily on the next turn. Refused for a continued session: continue it again instead. |
| `session.list` | `{provider?, states?, labels?, limit?}` | `{sessions: SessionInfo[]}` | Newest first. Every given label must match. |
| `session.get` | `{session}` | `{session: SessionInfo, pending: Request[]}` | One session and its pending requests. |
| `session.close` | `{session}` | `SessionInfo` | Interrupts, stops the process, state `ended`. A continued session refuses while anything runs, and answers only once the process is gone. |
| `session.configure` | `{session, model \| effort \| claude_permission_mode}` | `SessionInfo` | Changes one setting, now and for later starts. See [Policy](#policy). |
| `session.clear` | `{session, labels?}` | `SessionInfo` | Opens a new conversation in the CLI process of a continued session. Returns the session that has the process now; the given one ends. See [Continued sessions](#continued-sessions). |
| `session.fork` | `{session}` | – | Not implemented yet (`not_implemented`). |
| `turn.start` | `{session, input: {text, images?}}` | `{turn, queued}` | Starts a turn, or queues it behind the running one (`queued: true`). One turn at a time per session. |
| `turn.steer` | `{session, input}` | `{turn, queued}` | Sends input into the running turn (Claude: another user message the CLI folds in; Codex: `turn/steer`). Starts a turn when idle. |
| `turn.interrupt` | `{session}` | `{interrupted}` | Stops the running turn: pending requests are withdrawn, queued turns dropped, the CLI asked to stop; killed after 10 s if it does not. `false` when nothing ran. |
| `request.respond` | `{request_id, decision, by?}` | `{request: Request}` | Answers a pending request. `by` names the answering client in the audit log. |
| `request.get` | `{request_id}` | `{request: Request, session, turn?, opened_at, answered_at?}` | One request in any state (`request.get.v1`): the decision, who gave it and when. For a client that asks again after its answer got no reply. |
| `events.subscribe` | `{filter?: {sessions?, types?}, after_cursor?}` | `{subscription, cursor}` | Streams `event` notifications. With `after_cursor`, first replays every stored event with a larger cursor (`0` = everything), then goes live without gaps or duplicates. Without it, live only. |
| `events.unsubscribe` | `{subscription}` | `{ok}` | |
| `events.read` | `{session, after_seq?, limit?}` | `{events, more}` | Paged replay of one session by `seq` (limit default 500, max 5000). |
| `usage.get` | `{provider, account?}` | `{provider, account, limits?, reported_at?}` | Last-known usage windows (Claude reports them during turns; Codex during turns and in `providers.probe`). |
| `stop_all` | – | `{stopped: SessionId[]}` | Interrupts every running turn and stops every CLI process. Sessions stay resumable. |
| `daemon.status` | – | `DaemonStatus` | `version`, `protocol`, `pid`, `started_at`, `socket`, `data_dir`, `live_sessions`, `clients`, `cursor`. |

### Image input

Claude and non-strict Codex sessions accept optional `input.images` on create,
start and steer. Each entry needs a matching `media_type` and exactly one of
`data` (standard padded base64) or `path` (absolute). For example,
`{"text":"Describe this","images":[{"media_type":"image/png","path":"/project/shot.png"}]}`.
Older v1 daemons may silently ignore images. Upgrade the daemon before using this field.

Use static PNG, JPEG, GIF or WebP, up to four images, 8192 pixels per axis,
5 MiB per image and 10 MiB total before base64, including after conversion.
The daemon reads regular files under the session cwd or absolute `policy.allow_dirs`
roots. Choose these directories carefully. Filesystem root, traversal, symlinks and
hard links are excluded. The daemon converts file pixels to PNG before queueing.
Inline data retains its original metadata.

Strict Codex sessions and ACP reject attachments. Invalid and unsupported inputs
fail before admission. Auriga stores only text in turn input and `turn.started`
replay. Providers receive inline images and may retain them in transcripts.
Provider errors can also appear in recorded events. Use trusted local clients
only. The daemon reads the full JSON line before checking attachment limits.

### Errors

Standard JSON-RPC codes plus auriga's; `error.data.reason` is the stable name to switch on.

| code | reason | When |
| --- | --- | --- |
| -32700 | `parse_error` | The line is not JSON. |
| -32601 | `method_not_found` | Unknown method. |
| -32602 | `invalid_params` | Params do not match, or a decision the request does not accept (e.g. `allow` on a question). |
| -32001 | `not_found` | Unknown session, request, provider or account. |
| -32002 | `stale_request` | The request is not the pending one: already answered, withdrawn, or from a CLI process that is gone. **A late answer never lands on a newer dialog.** |
| -32003 | `invalid_state` | E.g. `turn.start` on an `ended` session. |
| -32004 | `failure` | A provider failure; `error.data.failure` is a `Failure`. |
| -32005 | `not_implemented` | Planned, not built. |

## Sessions

```json
{"id":"ses_01j00000000000000000000001","provider":"claude","account":"default",
 "native_id":"00000000-0000-4000-8000-000000000001","cwd":"/tmp/example-project","model":"haiku",
 "policy":{"mode":"ask"},"labels":{"consumer":"example-ui","run_id":"run-42"},
 "state":"done","title":"list files then create hello.txt",
 "created_at":"2026-01-15T09:00:00Z","updated_at":"2026-01-15T09:00:12Z",
 "turns":1,"pending_requests":0,"live":true,"last_cursor":61}
```

- `labels` are free-form; consumers filter on them (`session.list {labels}`). The `consumer` label
  becomes the CLI's `CLAUDE_CODE_ENTRYPOINT`.
- `env` (optional, `session.create {env}`) adds environment variables to this session's CLI, set
  after auriga's own and kept for resumes; an API-key variable is dropped unless
  `policy.allow_api_keys`. A consumer uses it to tell the agent which of its runs it is in.
- `live` says whether a CLI process runs right now. Processes stop after 5 min idle and the next turn
  resumes them transparently (`--resume <native_id>`).
- `continued` is true for a session made with `resume`. `background_tasks` counts the background work the
  CLI reports as running; a process with background work is not stopped for being idle. Both are left
  out when false or zero.
- Ids: `ses_`, `turn_`, `req_` + 26 lowercase base32 chars, time-ordered. Item ids come from the
  provider (`toolu_…`, `<message id>:<block>`) and are unique within a session; request items use the
  request id.

### Continued sessions

`session.create {resume: "<native id>"}` continues a session that auriga did not create, such as a chat
from the provider's own terminal UI. `daemon.status.capabilities` lists `claude.continue.v1` when the
daemon supports it. **The caller must first stop every other process that has the session open.** Two
writers damage the history. Auriga looks too, before it starts a CLI on the session: while another process
has it open, by its arguments or by Claude's own note of the running process
(`<config dir>/sessions/<pid>.json`), the call fails. It cannot see one that does neither.

- The CLI is opened first. If the resume fails, the call fails and no session is recorded.
- The native id never changes. Where another session would start fresh with a summary (`resume_lost`),
  a continued one fails and keeps the id.
- A message that needs a new process is recorded only once that process is open. When it cannot be opened,
  `turn.start` and `turn.steer` return the failure and there is no turn: the message was not taken.
- One native id can be open in only one session (`invalid_state` otherwise).
- Earlier history is not imported. The event log starts at the point of continuation.
- Its process is never stopped for being idle or to make room, because work the CLI scheduled for later
  lives only there. It starts again on the next turn after a daemon restart.
- `session.configure` changes its model, effort or `claude_permission_mode` while it runs.
- `session.close` gives the native session back. It refuses during a turn, with a pending request or
  with background work, and succeeds only when the process is gone. The auriga session then stays `ended`.
- `session.clear` (`claude.clear.v1` in `daemon.status.capabilities`) does what `/clear` does in the
  provider's own UI: the same process goes on with a new, empty conversation. That process and its
  background work move to a new auriga session, with the same folder, account, model, effort, policy and
  environment, the given labels and the new native id. The old session becomes `ended` in the same step,
  and its conversation can be continued again. It refuses during a turn or with a pending request. A message
  sent to the old session meanwhile is refused and not recorded. If the CLI stays in its conversation, the
  call fails and nothing changed. If it does not answer in 30 seconds, the process is stopped, the call fails
  once it is gone, and the old session resumes on its next turn. A daemon that dies during the call leaves
  the old session. After it, find the new one by its labels if the answer was lost.
- With a `claude_permission_mode`, the new conversation never allows more than the old one did. When the CLI
  reports a mode that does (or none), auriga tells it to go back before any message is written to it, and
  `session.clear` answers once the CLI has confirmed that (notice `mode_set_back`). When it refuses, or does not
  answer in 10 seconds, its process is stopped, with the background work it runs, and the next turn starts it in
  the mode from before (notice `mode_not_set`; the session is returned with `live: false`). A mode the first
  turn begins with is held to the same limit. `session.configure` lifts it. A session that never had
  `bypassPermissions` is brought back from it the same way at any time. In order, from less to more: `dontAsk`,
  `default`, `plan`, `acceptEdits`, `auto`, `bypassPermissions`.

### States

The session state has five possible values.

| state | meaning |
| --- | --- |
| `working` | A turn is running. |
| `needs_you` | A turn waits on a request (approval or question). Requests never time out into a denial. |
| `done` | The last turn completed. |
| `idle` | No turn yet, or the last one was interrupted or failed. With `limited: {reset_at, window}`, the plan's usage window is exhausted (a limit is not a failure state). |
| `ended` | Closed. `session.resume` reopens it. |

### Policy

```json
{"mode":"auto_edits","allow_dirs":["/tmp/example-notes"],"network":true,"always_ask":["deploy"],"allow_api_keys":false}
```

| mode | Claude mapping | auriga answers by itself |
| --- | --- | --- |
| `ask` (default) | `--permission-mode default` | nothing |
| `auto_edits` | `acceptEdits` | file edits inside `cwd` / `allow_dirs` |
| `auto` | `auto` (the CLI's own classifier) | file edits inside `cwd` / `allow_dirs` |
| `full` | `acceptEdits` | every approval except `always_ask` |

- Codex maps the modes onto `approvalPolicy` + `sandboxPolicy` (`untrusted` + workspace-write for
  `ask`/`auto_edits`, `on-request` + a network-less workspace-write sandbox for `auto`, `untrusted` +
  full access for `full`); see [codex.md](codex.md#policy).
- `always_ask`: command prefixes that are always asked, whatever the mode. auriga adds `git push`,
  `gh pr create`, `gh pr merge`, `gh release create`, `gh issue create`, `npm publish`,
  `cargo publish`. Claude gets them as `--settings {"permissions":{"ask":["Bash(git push:*)",…]}}`.
- `claude_permission_mode` (Claude only, `claude.permission_mode.v1` in `daemon.status.capabilities`):
  `default`, `acceptEdits`, `plan`, `auto`, `dontAsk` or `bypassPermissions`. The CLI runs in exactly that
  mode, in place of `mode`. auriga then adds no `always_ask` defaults and answers nothing by itself:
  Claude's rules and hooks decide what is asked, and a person answers it. For a session that comes from
  Claude's own UI and should ask neither more nor less than there. It is kept for resumes, and follows
  Claude: when an answer changes the mode (an approved plan, a rule for the session), the policy holds the new one.
- `session.configure {session, model | effort | claude_permission_mode}` (Claude only, `claude.live_settings.v1`) changes one
  setting, also during a turn. A running CLI confirms the change before it is stored, and the stored mode is
  the one it says is in effect. When it refuses, the call fails and the stored value stays. When it has not answered after
  10 s the call fails too, but a later confirmation still counts: `session.settings` tells. Without a running CLI the value is stored for the next start, and an unknown
  model shows only then. `bypassPermissions` is refused unless the session has it or had it before
  (`claude_bypass_available`, which a client may also give at `session.create`), as in Claude's own UI. Who may ask for a freer mode is the client's rule, not auriga's.
- `allow_dirs` → `--add-dir`. `network: false` → `--disallowedTools WebFetch WebSearch`.
- `claude_shell_env: true` (Claude only, `claude.shell_env.v1`): each start of the CLI also gets what the user's interactive login
  shell exports in the session's `cwd`, as in a terminal. The shell only adds variables; its `PATH` counts, since the start files add to the session's, and folders they drop come last. `ANTHROPIC_*` and `CLAUDE*` stay out, since they
  choose the account or the endpoint. They are read anew for each start and are never stored, logged or sent to a client: in the text of a
  failure, which can quote what the CLI printed, the variable's name stands for its value. When the shell fails or takes longer than 10 s,
  Claude starts without them and a `shell_env_missing` notice says so. What the
  start files leave running stays, one set per start, as with a new terminal.
  - direnv (`claude.direnv.v1`): with an `.envrc` at or above `cwd`, `direnv export json` runs there after the shell, and what it sets or takes
    away counts, `PATH` too, as at a prompt. `ANTHROPIC_*`, `CLAUDE*` and `HOME` stay as the session has them, and so
    does what the client gave in `env`, except `PATH`, `LANG` and `LC_*`. direnv itself decides whether the file
    may run; auriga never allows one. What it prints is thrown away. It has 30 s, in which only this session waits; then it is ended with all it began.
    Without its variables Claude starts all the same, and a notice says why: `direnv_not_allowed` (also after the file changed), `direnv_failed`,
    `direnv_timeout`. The notice comes before the message goes to Claude. The CLI itself is looked for on the session's own `PATH`. The same one is not repeated at the next start. `missing` in the answer to `session.create` holds these codes, so that a
    client can close the session again.
- `allow_api_keys: false` (default) strips `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `GEMINI_API_KEY`,
  `GOOGLE_API_KEY`, `XAI_API_KEY`, … and any `*_API_KEY` from the CLI's environment, so it runs on the
  subscription. With `claude_shell_env` the keys the shell exports come back, except Claude's own. `providers.probe` reports `api_key_source` so a UI can say when a key is in use.
- Requests answered by policy still appear (as `item.completed` with `answered_by: "policy"`) for the audit log.

## Events

Every event:

| field | |
| --- | --- |
| `cursor` | Global, strictly increasing across all sessions. Persist it; pass it back as `after_cursor` on reconnect. |
| `session` | Session id. |
| `seq` | Per session, starts at 1, no gaps. |
| `turn` | Turn id, when the event belongs to a turn. |
| `at` | RFC 3339 UTC with milliseconds. |
| `type` | One of the types below; the remaining fields depend on it. |

Later versions add types: a client passes over one it does not know. An older daemon cannot replay a data directory in
which a newer one stored such an event.

| type | fields | |
| --- | --- | --- |
| `session.created` | `info: SessionInfo` | Always `seq` 1. |
| `session.state` | `state`, `limited?` | |
| `session.native` | `native_id`, `model?` | The provider's session id is known, or changed (lost resume). |
| `session.settings` | `model?`, `effort?`, `claude_permission_mode?` | One of them changed. Holds the current value of each. |
| `session.notice` | `level` (`info`/`warning`/`error`), `code`, `message` | Codes: `resume_lost`, `idle_stopped`, `evicted`, `stopped`, `daemon_restarted`, `steered`, `api_retry`, `compacted`, `mode_set_back`, `mode_not_set`, `shell_env_missing`, `direnv_not_allowed`, `direnv_failed`, `direnv_timeout`. |
| `turn.started` | `input` | |
| `item.started` | `item` | |
| `item.delta` | `item_id`, `field` (`text` / `output`), `delta` | Append `delta` to the item's `text` (message, reasoning) or `output` (command, tool). |
| `item.updated` | `item` | Full current value. |
| `item.completed` | `item` | Final value. `usage` and `rate_limit` items arrive only as `item.completed`. |
| `turn.terminal` | `status` (`completed`/`interrupted`/`failed`), `failure?`, `usage?` | Exactly one per started turn. A queued turn dropped by an interrupt gets one too, without a `turn.started` (`failure.class: cancelled`). |

### Items

Every item has `id`, `status` (`in_progress`, `completed`, `failed`, `declined`, `cancelled`),
`parent?` (the subagent item it belongs to) and `kind`:

| kind | fields | Claude source |
| --- | --- | --- |
| `message` | `text` | text blocks (streamed via `item.delta`) |
| `reasoning` | `text` | thinking blocks; often empty (the model's thinking display is omitted) |
| `command` | `command`, `cwd?`, `description?`, `output`, `exit_code?` | `Bash` |
| `file_change` | `changes: [{path, kind: add/update/delete, diff?}]` | `Edit`, `MultiEdit`, `Write`, `NotebookEdit`; `diff` is unified, from claude's `structuredPatch` |
| `tool` | `name`, `server?`, `input`, `output?` | everything else; MCP tools `mcp__server__tool` → `server`, `name` |
| `web` | `action: search/fetch`, `query?`, `url?`, `output?` | `WebSearch`, `WebFetch` |
| `plan` | `entries: [{text, status: pending/in_progress/completed}]` | `TodoWrite` |
| `subagent` | `description?`, `agent_type?`, `output?` | `Task` / `Agent`; its items carry `parent` |
| `request` | see below | `can_use_tool` control requests |
| `usage` | `model?`, `input_tokens`, `output_tokens`, `cache_read_tokens`, `cache_write_tokens`, `cost_usd?`, `duration_ms?` | `result`; `cost_usd` is the API-equivalent cost of this turn (nothing is billed per token on a subscription) |
| `rate_limit` | `limit_status: allowed/warning/rejected`, `windows: [{window, status, used_percent?, reset_at?}]` | `rate_limit_event` |

A tool the user denied completes with `status: "declined"`.

### Requests

A request is an item of kind `request`. It opens with `item.started` (`state: "pending"`) and closes
with `item.completed` (`state: "answered"` or `"cancelled"`). While any is pending the session is
`needs_you`.

| field | |
| --- | --- |
| `request_id` | What `request.respond` takes. |
| `state` | `pending`, `answered`, `cancelled`. |
| `options` | The decisions it accepts. Approvals: `allow`, `allow_for_session`, `deny`, `deny_and_stop`. Questions: `answer`, `deny`, `deny_and_stop`. |
| `request_kind` | `approval` or `question`. |
| approval fields | `approval_kind` (`command`/`file`/`tool`/`network`), `title`, `detail?`, `tool_name`, `input`, `item_id?` (the tool item it gates), `blocked_path?`, `reason?`, `session_updates?` (exactly what `allow_for_session` without a `rule` adds, as the provider writes it; Claude can propose `setMode`, which changes the permission mode) |
| question fields | `questions: [{question, header?, options: [{label, description?}], multi_select, free_text}]`, `item_id?` |
| `decision`, `answered_by` | Set once answered. `answered_by` is the client's `by`, `policy`, or `auriga` (withdrawn by an interrupt or restart). |

### Decisions

```json
{"kind":"allow"}
{"kind":"allow_for_session"}                      // the provider's suggestion, or the whole tool
{"kind":"allow_for_session","rule":"Bash(npm test:*)"}
{"kind":"deny","message":"Use the test fixtures instead."}
{"kind":"deny_and_stop"}                           // denies and ends the turn (interrupted)
{"kind":"answer","answers":{"Which color?":"Blue"}} // question text → label or free text
```

"For session" rules are always scoped to the running session: auriga rewrites claude's suggestions
to `destination: "session"`, so nothing is written to the user's settings files.

### Failures

`turn.terminal.failure` and `error.data.failure`: `{class, message, retryable, reset_at?}`.

| class | meaning | retryable |
| --- | --- | --- |
| `usage_limit` | The plan's window is exhausted; `reset_at` says when it reopens. The session goes `idle` with `limited`. | yes |
| `auth` | Not signed in, or the sign-in expired. | no |
| `not_installed` | The CLI is not on the login shell's PATH. | no |
| `crashed` | The CLI exited unexpectedly (message carries the stderr tail). | yes |
| `timeout` | The CLI did not answer (e.g. `initialize`). | yes |
| `resume_lost` | The native session could not be resumed. auriga already started fresh with a summary (`session.notice` `resume_lost`); this class appears only if that also failed. | no |
| `provider_error` | The provider reported an error. | yes |
| `cancelled` | Stopped by the user or `stop_all`. | no |

## Examples

### Subscribe (with replay) and start a turn

```json
→ {"jsonrpc":"2.0","id":1,"method":"session.create","params":{"provider":"claude","cwd":"/tmp/example-project","model":"haiku","policy":{"mode":"ask"},"labels":{"consumer":"example-ui"}}}
← {"jsonrpc":"2.0","id":1,"result":{"session":{"id":"ses_01j00000000000000000000001","state":"idle","live":false,"last_cursor":1,…}}}
→ {"jsonrpc":"2.0","id":2,"method":"events.subscribe","params":{"filter":{"sessions":["ses_01j00000000000000000000001"]},"after_cursor":0}}
← {"jsonrpc":"2.0","id":2,"result":{"subscription":"sub_1","cursor":1}}
← {"jsonrpc":"2.0","method":"event","params":{"subscription":"sub_1","event":{"cursor":1,"session":"ses_01j00000000000000000000001","seq":1,"at":"2026-01-15T09:00:00Z","type":"session.created","info":{…}}}}
→ {"jsonrpc":"2.0","id":3,"method":"turn.start","params":{"session":"ses_01j00000000000000000000001","input":{"text":"In five words or fewer: which file did you edit?"}}}
← {"jsonrpc":"2.0","id":3,"result":{"turn":"turn_01j00000000000000000000002","queued":false}}
```

### A streamed turn

This synthetic event sequence omits `session` and `at` for readability.

```json
{"cursor":122,"seq":122,"turn":"turn_01j00000000000000000000002","type":"turn.started","input":{"text":"In five words or fewer: which file did you edit?"}}
{"cursor":123,"seq":123,"type":"session.state","state":"working"}
{"cursor":124,"seq":124,"turn":"turn_01j00000000000000000000002","type":"item.started","item":{"id":"msg_example:0","status":"in_progress","kind":"message","text":""}}
{"cursor":125,"seq":125,"turn":"turn_01j00000000000000000000002","type":"item.delta","item_id":"msg_example:0","field":"text","delta":"h"}
{"cursor":126,"seq":126,"turn":"turn_01j00000000000000000000002","type":"item.delta","item_id":"msg_example:0","field":"text","delta":"ello.txt,"}
{"cursor":127,"seq":127,"turn":"turn_01j00000000000000000000002","type":"item.delta","item_id":"msg_example:0","field":"text","delta":" in /tmp/"}
{"cursor":128,"seq":128,"turn":"turn_01j00000000000000000000002","type":"item.delta","item_id":"msg_example:0","field":"text","delta":"example-project."}
{"cursor":129,"seq":129,"turn":"turn_01j00000000000000000000002","type":"item.completed","item":{"id":"msg_example:0","status":"completed","kind":"message","text":"hello.txt, in /tmp/example-project."}}
{"cursor":130,"seq":130,"turn":"turn_01j00000000000000000000002","type":"item.completed","item":{"id":"rl_example","status":"completed","kind":"rate_limit","limit_status":"allowed","windows":[{"window":"seven_day","status":"allowed","used_percent":25.0,"reset_at":"2026-01-15T13:00:00Z"}]}}
{"cursor":131,"seq":131,"turn":"turn_01j00000000000000000000002","type":"item.completed","item":{"id":"usage_example","status":"completed","kind":"usage","model":"claude-haiku-5-5","input_tokens":6,"output_tokens":24,"cache_read_tokens":…,"cache_write_tokens":…,"cost_usd":0.001,"duration_ms":…}}
{"cursor":132,"seq":132,"turn":"turn_01j00000000000000000000002","type":"turn.terminal","status":"completed","usage":{…}}
{"cursor":133,"seq":133,"type":"session.state","state":"done"}
```

### An approval round trip

```json
← {"cursor":68,"seq":68,"turn":"turn_01j00000000000000000000003","type":"item.started","item":{"id":"toolu_example","status":"in_progress","kind":"file_change","changes":[{"path":"/tmp/example-project/hello.txt","kind":"update","diff":"-hello\n+hello auriga\n"}]}}
← {"cursor":69,"seq":69,"turn":"turn_01j00000000000000000000003","type":"item.started","item":{"id":"req_01j00000000000000000000004","status":"in_progress","kind":"request","request_id":"req_01j00000000000000000000004","state":"pending","options":["allow","allow_for_session","deny","deny_and_stop"],"request_kind":"approval","approval_kind":"file","title":"Edit /tmp/example-project/hello.txt","detail":"hello.txt","tool_name":"Edit","input":{"file_path":"/tmp/example-project/hello.txt","old_string":"hello","new_string":"hello auriga","replace_all":false},"item_id":"toolu_example"}}
← {"cursor":70,"seq":70,"type":"session.state","state":"needs_you"}
→ {"jsonrpc":"2.0","id":7,"method":"request.respond","params":{"request_id":"req_01j00000000000000000000004","decision":{"kind":"allow"},"by":"example-ui"}}
← {"jsonrpc":"2.0","id":7,"result":{"request":{"request_id":"req_01j00000000000000000000004","state":"answered","decision":{"kind":"allow"},"answered_by":"example-ui",…}}}
← {"cursor":71,"seq":71,"turn":"turn_01j00000000000000000000003","type":"item.completed","item":{"id":"req_01j00000000000000000000004","status":"completed","kind":"request","state":"answered","decision":{"kind":"allow"},"answered_by":"example-ui",…}}
← {"cursor":72,"seq":72,"type":"session.state","state":"working"}
← {"cursor":73,"seq":73,"turn":"turn_01j00000000000000000000003","type":"item.completed","item":{"id":"toolu_example","status":"completed","kind":"file_change","changes":[{"path":"/tmp/example-project/hello.txt","kind":"update","diff":"@@ -1,1 +1,1 @@\n-hello\n+hello auriga\n"}]}}
→ {"jsonrpc":"2.0","id":8,"method":"request.respond","params":{"request_id":"req_01j00000000000000000000004","decision":{"kind":"deny"}}}
← {"jsonrpc":"2.0","id":8,"error":{"code":-32002,"message":"stale request: request req_01j00000000000000000000004 is already answered","data":{"reason":"stale_request"}}}
```

### Reconnect

Persist the last `cursor` you processed. On reconnect, `events.subscribe` with `after_cursor` set to
it: stored events after it arrive first, in order, then live ones, with no gap and no duplicate. A
UI that was not attached while a request opened sees it on replay and in `session.get().pending`.

## Lifecycle notes

- **Idle stop.** Except in a continued session, a process idle for 5 min (`aurigad --idle-timeout`) is stopped (`session.notice
  idle_stopped`, `live: false`); the next turn resumes it with `--resume <native_id>`.
- **Background work.** A process that reports running background work is kept past the idle limit. When
  the work ends, the CLI may begin a turn by itself. It is recorded like any other turn, with an empty
  `input` in `turn.started`.
- **Lost resume.** Except in a continued session: if the CLI says "No conversation found", auriga starts a fresh native session,
  prepends a summary of the recorded turns to the next input, and emits `session.notice resume_lost`
  (`warning`) plus `session.native` with the new id. Never silent.
- **Daemon restart.** Children die with the daemon. On start, sessions that were `working` or
  `needs_you` get their open turn ended (`interrupted`, `failure.class: crashed`), their pending
  requests withdrawn, a `daemon_restarted` notice and state `idle`. Every session resumes on its next turn.
- **Usage limit.** `turn.terminal` `failed` with `usage_limit` and `reset_at`; the session becomes
  `idle` with `limited`.
