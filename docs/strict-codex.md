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
    "migration_id": "example-handoff"
  }
}
```

The optional fields are `source_policy`, `migration_id`, `effort`, `labels` and `policy`. Import rejects `input` and
environment overrides. Account identity here means the registered Auriga
account and its canonical Codex configuration directory. For `default`, strict
opens use the daemon's `CODEX_HOME` or `$HOME/.codex`. A named account uses its
registered directory. Auriga checks the app-server's reported home. It cannot
detect a different subscription signed into the same directory.

Auriga checks the existing rollout under that home's `sessions/`, canonical
working directory, thread ID and complete source history before resuming by ID.
Every source turn must be completed and include both user and assistant items.
Auriga checks ordered turn IDs and messages again after resume and requires an idle
thread, the requested model and any requested effort. Missing metadata,
unavailable history, stale identity and active threads fail closed.

Success returns `result.session` with `strict_resume: true`, the verified
binding, `live: true`, state `idle` and zero Auriga turns. No prompt is sent.
History remains in the referenced Codex rollout. Send new input once with
`turn.start`.

## Preserve read-only permissions

Require `codex.read_only_adoption.v1` before importing a read-only thread or
creating a fresh strict session with these additional parameters.

```json
{
  "source_policy": "read_only_on_request",
  "policy": {"mode": "ask", "network": false}
}
```

Check both fields on the returned session. Omitting `source_policy` retains
the ordinary Codex Ask mapping, which allows workspace writes. Additional
directories and API keys are incompatible with this read-only profile.

Codex omits permissions from `thread/read`. Before resuming a thread with
history, Auriga checks the rollout header and latest completed turn's
`turn_context` against the verified thread, turn and working directory.
The saved context must specify read-only and on-request. The source format
defaults omitted network access to false and an omitted reviewer to the user.
Unverifiable records, including individual lines over 64 MiB, block resume.

Every start and resume must explicitly confirm a read-only sandbox, disabled
sandbox network access, on-request approvals and user review before Auriga
accepts the session. Auriga persists the profile and sends it with every turn.
Codex does not echo effective permissions on turn start. User approval can
still authorize an escalation. Keep other writers fenced on any failed check.

## Recovering an uncertain import

Before migrating, require `codex.import_barrier.v1` in addition to
`codex.strict_resume.v1`. Pin the daemon's data directory and preserve the
database and its `imports/` directory together. Give each handoff a new
`migration_id` and persist it before dispatch. Use 1–128 ASCII letters, digits,
dots, underscores or hyphens. A UUID works. The alias `labels.migration` must
match when both are supplied. The session carries this label.

Retry only with the same ID and equivalent typed parameters, including policy,
paths and labels. A committed retry returns the original session in its current
state, even after close or restart. A changed request, concurrent duplicate or
terminal rejection returns an error. Read the decision after any uncertain
response. Unkeyed imports retain their old behavior without recovery guarantees.

Both methods take the same parameters and return a decision for that ID.

```json
{"jsonrpc":"2.0","id":2,"method":"session.import.status","params":{"migration_id":"example-handoff"}}
{"jsonrpc":"2.0","id":3,"method":"session.import.cancel","params":{"migration_id":"example-handoff"}}
```

| Result status | What to do |
| --- | --- |
| `missing` | The request may still arrive. Cancel before rollback. |
| `pending` | Keep other writers stopped. Retry status or cancel after the worker finishes. |
| `cancelled` or `failed` | This ID cannot publish a session. Late deliveries are permanently rejected. |
| `committed` | Verify the returned `session`. To roll back, close that session and confirm `ended` and `live: false`. |

Cancellation of a missing ID permanently reserves it. During verification a
cancel request and publication compete in SQLite. If cancellation wins, the
worker cannot publish. The result stays pending through teardown. If publication
wins, cancellation returns the committed binding. Closing it is idempotent.
A label search, timeout or RPC error cannot establish safe rollback.

After a crash the next status or cancellation check can settle an abandoned
operation once its lock is free and the recorded private server PID has exited.
PID reuse or an unverifiable process can delay recovery. Keep the fence on any
uncertain result. Decisions cover only the specified ID in this store. They
cannot account for other migrations, older daemons or standalone writers.

## History and recovery

Require `codex.history_commitment.v1` for continuity across opens. New strict
sessions persist `session.history_commitment` together with the binding.
Read the evidence through `session.get` or a committed `session.import.status`.
These lookups report stored evidence. For a new proof send a separate request.

```json
{"jsonrpc":"2.0","id":4,"method":"session.verify","params":{"session":"ses_example"}}
```

The result has the same shape as `session.get`. This call requires idle or done,
detaches any current idle writer, verifies the cold read and resume, and
leaves the same thread attached without starting a turn. A fresh thread
whose rollout has yet to materialize cannot provide cold proof. Verification
leaves its original live writer alone. Legacy bindings without evidence
can be inspected and closed, but cannot send or acquire a new baseline.

| Field | Meaning |
| --- | --- |
| `turn_count` | Number of retained verified native turns, including the imported prefix and any verified interruptions. Auriga's `turns` also counts unsuccessful local attempts. |
| `sha256` | Lowercase SHA-256 of the ordered native conversation. Each turn contributes one compact JSON array of ID, status and ordered message pairs followed by LF. Pairs contain `userMessage` and its content array, or `agentMessage` and its text. Item IDs and timestamps are excluded. |
| `rollout_bytes`, `rollout_sha256` | Size and SHA-256 of the committed file prefix. Only matching thread settings records may trail it between turns. |
| `interrupted_turn_ids` | Ordered native IDs for retained interrupted turns. Omitted when empty. |
| `pending` | The writer may have sent input. The digests still describe the last verified prefix. |

Every strict send rechecks provider history and the rollout and durably sets
`pending` before contacting Codex. A matching terminal notification, exactly
one new retained native turn, the observed inputs and answers, and matching
rollout lifecycle records must agree before the checkpoint advances. Only
then can a subsequent send proceed. Keep the binding fenced after a crash,
an uncertain outcome, missing evidence or a mismatch. Never retry the prompt
automatically. A successful close only proves writer release.

This protects continuity from the first verified import or creation onward.
It assumes a trusted local store and an independently fenced source. A
coherent substitution before the initial observation or rollback of the
store together with both native artifacts is outside this guarantee.

## Steering and interruption

Require `codex.verified_interrupt.v1`. Use the Auriga turn ID from
`turn.start` or `session.get`'s `session.active_turn_id` for controls.

```json
{"jsonrpc":"2.0","id":5,"method":"turn.steer","params":{"session":"ses_example","expected_turn_id":"turn_example","input":{"text":"Check both variants."}}}
{"jsonrpc":"2.0","id":6,"method":"turn.interrupt","params":{"session":"ses_example","expected_turn_id":"turn_example"}}
```

Strict steering requires a target and only reaches the active working writer.
It never starts or queues a turn. While waiting for an approval, use the
existing request on its original writer. Ordinary starts remain blocked while
busy. An interrupt acknowledgment alone cannot clear `pending`. Wait for
terminal status and read the commitment again. A retained interruption needs
an exact native ID, interrupted status, matching `task_started` and
`turn_aborted` with reason `interrupted`, and verified source policy when
selected. Missing context or an inferred interruption remains fenced.
Initial imports still require completed turns.

On macOS run `python3 -I -B scripts/test-history-offline.py target/debug/aurigad`
with Codex on PATH to exercise synthetic history under network denial.

## Lifetime and release

SQLite excludes other active owners of the native ID in the same store. An
advisory file lock in the Codex home excludes other running strict owners
across stores while held, including during idle eviction. Other applications
and standalone Codex processes can ignore this lock. The caller owns exclusion
of those writers, including during daemon downtime.

After idle eviction or daemon restart the next turn rechecks the binding,
the original import anchor and the complete committed message history. A failed reopen produces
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
