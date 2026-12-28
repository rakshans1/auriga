# The claude driver

How auriga drives `claude`, verified against 2.1.322. The Claude Agent SDK
(`@anthropic-ai/claude-agent-sdk` 0.3.337) uses the same control protocol. The protocol is
undocumented, so the synthetic fixtures are pinned to a CLI version.
[`fixtures/claude/2.1.322`](../fixtures/claude/2.1.322)

## Process

```
claude -p [--add-dir D…] [--disallowedTools WebFetch WebSearch]
  --input-format stream-json --output-format stream-json --verbose --include-partial-messages
  --permission-prompt-tool stdio --permission-mode <default|acceptEdits|auto, or the policy's claude_permission_mode>
  [--settings '{"permissions":{"ask":["Bash(git push:*)",…]}}'] [--model M] [--effort E] [--resume ID]
  [--allow-dangerously-skip-permissions]   # only for a session that has left bypassPermissions
```

One process per session, stdin kept open, cwd = the session's cwd. Environment: login-shell `PATH`,
API-key variables removed, `CLAUDE_CODE_ENTRYPOINT=<consumer>`, `CLAUDE_CONFIG_DIR` for non-default
accounts. Closing stdin makes claude exit after the current turn.

## Messages auriga writes (stdin)

```json
{"type":"control_request","request_id":"auriga_1","request":{"subtype":"initialize","hooks":null}}
{"type":"user","session_id":"","message":{"role":"user","content":[{"type":"text","text":"…"}]},"parent_tool_use_id":null,"uuid":"<v4>"}
{"type":"control_request","request_id":"auriga_2","request":{"subtype":"interrupt"}}
{"type":"control_request","request_id":"auriga_3","request":{"subtype":"set_permission_mode","mode":"acceptEdits"}}
{"type":"control_request","request_id":"auriga_4","request":{"subtype":"set_model","model":"claude-haiku-5-5"}}
{"type":"control_request","request_id":"auriga_5","request":{"subtype":"apply_flag_settings","settings":{"effortLevel":"high"}}}
{"type":"control_response","response":{"subtype":"success","request_id":"<claude's id>","response":<PermissionResult>}}
```

The last three take effect during a turn too, from its next request on (checked with 2.1.358). They last as long as the
process: auriga passes the current values again at every start. An unknown model answers `not_found` and the old one stays.
`bypassPermissions` answers `bypass_not_launched` unless the process was started in that mode or with
`--allow-dangerously-skip-permissions`.

`CLAUDE_CODE_EFFORT_LEVEL` in a session's environment wins over `--effort` and over a live change, and Claude still confirms
the change. The `effort` of an assistant row in the transcript is what was used; a model without effort levels writes none.

`PermissionResult` (the answer to `can_use_tool`):

| decision | response |
| --- | --- |
| allow | `{"behavior":"allow","updatedInput":<input>,"toolUseID":"toolu_…"}` |
| allow_for_session | same + `"updatedPermissions":[…]`: claude's `permission_suggestions` with `destination` forced to `"session"`, or `{"type":"addRules","rules":[{"toolName":"Bash","ruleContent":"npm test:*"}],"behavior":"allow","destination":"session"}` |
| deny | `{"behavior":"deny","message":"…","toolUseID":"toolu_…"}` |
| deny_and_stop | same + `"interrupt":true` |
| answer (AskUserQuestion) | allow with `updatedInput` = input + `"answers":{"<question>":"<label>"}` |

## Messages claude writes (stdout)

| message | auriga |
| --- | --- |
| `control_response` `{subtype:"success"\|"error", request_id, response\|error}` | resolves auriga's control request. `initialize`'s response carries `account {email, organization, subscriptionType, apiProvider}`, `models[].value`, `claude_code_version` → `providers.probe`. `interrupt` answers `{still_queued:[]}`. A bad `set_permission_mode` answers `{subtype:"error", error, error_code:"invalid_mode"}`. |
| `control_request` `{request_id, request:{subtype:"can_use_tool", tool_name, input, tool_use_id, permission_suggestions, description, display_name, blocked_path?, decision_reason?}}` | a `request` item (approval, or question for `AskUserQuestion`) |
| `control_cancel_request` `{request_id}` | the request is withdrawn (`cancelled`) |
| `system/init` `{session_id, model, permissionMode, apiKeySource, claude_code_version, tools…}` | `session.native`. Sent at the start of **every** turn, not once. Without a user message in flight it opens a turn claude began by itself. |
| `system/background_tasks_changed {tasks:[…]}` | the full list of running background work: `background_tasks` |
| `stream_event` `{event:{type: message_start / content_block_start / content_block_delta / content_block_stop / message_delta / message_stop}, api_message_id, parent_tool_use_id}` | `message` / `reasoning` items and their `text` deltas (`text_delta`, `thinking_delta`). Tool-input JSON deltas are ignored. |
| `assistant` `{message:{id, content:[one block]}}` | one message per content block. `tool_use` blocks start tool items with their full input; text/thinking already streamed are not repeated. |
| `user` `{message:{content:[{type:"tool_result", tool_use_id, content, is_error}]}, tool_use_result}` | completes the tool item. `tool_use_result` holds `stdout`/`stderr` (Bash), `type: create\|update` + `structuredPatch` (Write/Edit). |
| `rate_limit_event` `{rate_limit_info:{status, resetsAt, rateLimitType, unifiedWindows:{seven_day:{utilization, resetsAt, status}}}}` | `rate_limit` item (`utilization` 0–1 → `used_percent`) |
| `result` `{subtype, is_error, terminal_reason, errors?, result?, usage, total_cost_usd, user_message_uuid(s)?}` | `usage` item + `turn.terminal` |
| `system/init`, `system/status` with `permissionMode` | the policy's `claude_permission_mode` follows it (`session.settings`) |
| other `system/status`, `system/thinking_tokens`, `system/hook_*`, `keep_alive` | ignored |

`result` → turn status: `terminal_reason` `aborted_tools` (deny with `interrupt:true`) or
`aborted_streaming` (interrupt control request) → `interrupted`; `success` without `is_error` →
`completed`; otherwise `failed`, classified from `errors`/`result`/`api_error_status`
("No conversation found" → `resume_lost`, 429 / rejected rate limit / blocking_limit → `usage_limit`,
401/403 / login wording → `auth`, else `provider_error`).

## Surprises found in the spike

- `total_cost_usd` is **cumulative per process**, while `usage` is per turn; auriga reports the
  per-turn difference.
- `system/init` repeats every turn; the session id stays the same across `--resume` (no fork unless
  `--fork-session`).
- `/clear` as a user message keeps the process, the model, the permission mode and background tasks, and opens
  a new session (verified with 2.1.358): `conversation_reset` (its `new_conversation_id` is **not** the new
  session id), `background_tasks_changed`, the `SessionStart:clear` hooks, `system/init` with the new
  `session_id`, then an empty `result`. The process arguments keep the old id; Claude's note
  `<config dir>/sessions/<pid>.json` has the new one. `session.clear` relies on this; an id that changes
  without being asked for is still a lost session. Should a later version report a freer mode there, auriga
  sets the one from before (`manager/mode.rs`); only the fake CLI does that so far.
- `--resume <unknown id>` prints a `result` (`error_during_execution`, `errors: ["No conversation
  found with session ID: …"]`) **before** answering `initialize`, then exits 1.
- Read-only commands (`ls`, `find` without side effects, `pwd`) and Read are allowed without a
  `can_use_tool`; `touch`, `mkdir`, writes and edits ask.
- Permission suggestions for Bash target `localSettings` (the project's `.claude/settings.local.json`);
  auriga rewrites them to `session` so "allow for session" never edits the user's files.
- On interrupt claude still closes its open content blocks before the `result`.
- The user's own hooks (e.g. `SessionStart`) run in headless sessions and in the probe.
- Thinking blocks arrive with empty text (display omitted) plus a signature; reasoning items are
  usually empty.
