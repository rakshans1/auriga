# Adopting an existing Codex thread

Require `codex.strict_resume.v1` in `daemon.status.capabilities` before using
either strict operation. Older daemons may silently ignore new create options.
Use the same upgraded daemon and data directory for the lifetime of the binding.

## Import without a turn

First prevent the old client from restarting and confirm its writer has exited.
Keep this exclusion in place until the handoff or rollback is confirmed. Obtain
the expected identity independently from the source session. Send one request
per line. This example is formatted for readability.

```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "session.import",
  "params": {
    "provider": "codex",
    "account": "default",
    "home": "/example/.codex",
    "cwd": "/example/project",
    "native_id": "00000000-0000-7000-8000-000000000001",
    "path": "/example/.codex/sessions/rollout-example.jsonl",
    "model": "example-model",
    "effort": "high",
    "expected_turn_count": 2,
    "expected_last_turn_id": "turn-2",
    "labels": { "operation": "example-handoff" }
  }
}
```

Only `effort`, `labels` and `policy` are optional. Import rejects `input` and
environment overrides. Account identity here means the registered Auriga
account and its canonical Codex configuration directory. For `default`, strict
opens use the daemon's `CODEX_HOME` or `$HOME/.codex`. A named account uses its
registered directory. Auriga checks the app-server's reported home. It cannot
detect a different subscription signed into the same directory.

Auriga checks the existing rollout under that home's `sessions/`, canonical
working directory, thread ID and complete source history before resuming by ID.
Every source turn must be completed and include both user and assistant items.
Auriga checks the ordered turn IDs again after resume and requires an idle
thread, the requested model and any requested effort. Missing metadata,
unavailable history, stale identity and active threads fail closed.

Success returns `result.session` with `strict_resume: true`, the verified
binding, `live: true`, state `idle` and zero Auriga turns. No prompt is sent.
History remains in the referenced Codex rollout. Send new input once with
`turn.start`. On a lost acknowledgement, look up the unique operation label
using `session.list` and check the full binding. An empty result cannot rule out
an in-flight import. Keep the original writer stopped while the result is
uncertain. Labels provide lookup only, without request deduplication.

## Lifetime and release

SQLite excludes other active owners of the native ID in the same store. An
advisory file lock in the Codex home excludes other running strict owners
across stores while held, including during idle eviction. Other applications
and standalone Codex processes can ignore this lock. The caller owns exclusion
of those writers, including during daemon downtime.

After idle eviction or daemon restart the next turn rechecks the binding and
the original count and last ID as a history prefix. A failed reopen produces
a failed `turn.terminal` event and preserves the binding. Auriga never starts
a replacement thread, builds a summary or retries the prompt in this mode.
A successful `turn.start` response alone only confirms admission.

Close a quiescent session with `session.close`. A live session must confirm
unsubscribe and process exit. A failed detach leaves the session claimed.
Wait for `ended` and `live: false` before returning ownership. Released strict
sessions reject `session.resume`. A subsequent import needs current evidence.

For a deliberately new Codex thread use `session.create` with
`strict_resume: true` and optionally `home`. This eagerly creates one thread,
then applies the same strict reopen rules. Only this operation accepts initial
`input`. Ordinary sessions retain their existing lazy open and fallback behavior.
