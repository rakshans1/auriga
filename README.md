# auriga

auriga drives your own coding-agent CLIs as long-lived headless sessions, on your own sign-ins, and
gives every UI one protocol to build on: start a session, stream its turn as typed items, answer its
approvals and questions, interrupt, resume, read plan limits, and reconnect without losing anything.

It starts the official CLI unmodified, never reads its credential files and never calls a model API
itself. Claude (`claude -p`), Codex (`codex app-server`) and ACP agents (agy, grok; opencode and
Gemini CLI untested) are supported today. The first consumer is Worklog (a macOS app talking to `aurigad` over JSON-RPC); frnk follows.

Abridged from a real run (claude 2.1.322, haiku):

```
$ auriga run claude "list files then create hello.txt" --cwd /tmp/auriga-e2e --policy ask
session ses_01m9360rstezja9ay0zty5ntcn · claude · /private/tmp/auriga-e2e · policy ask
> list files then create hello.txt
  $ ls -la /private/tmp/auriga-e2e
  done (exit 0)
  $ printf 'hello\n' > hello.txt && ls -la && cat hello.txt
  ? needs you: Run `printf 'hello\n' > hello.txt && ls -la && cat hello.txt` [req_01m93611sce3et8tspjwdfjyzh]
    [a] allow  [s] allow for session  [d] deny  [x] deny and stop
  > a
    allowed (by auriga-cli)
  │ hello
  done (exit 0)
  I listed the files in `/private/tmp/auriga-e2e`, which was empty before I started. Then I created `hello.txt` there containing `hello`.
= completed · 132996 in / 860 out · $0.0034 equivalent
```

## Shape

```
crates/protocol       wire types only (serde + JSON Schema): methods, events, items, states, decisions, failures
crates/core           SessionManager, Driver/Live traits, policy, child environment
crates/driver-claude  claude -p, two-way stream-json + the SDK control protocol
crates/driver-codex   codex app-server, JSON-RPC; one server per account shared by its sessions
crates/store          SQLite (WAL): sessions, turns, append-only events, requests, accounts
crates/daemon         aurigad: JSON-RPC 2.0 over ~/.auriga/aurigad.sock and stdio, many clients
crates/cli            auriga: run, send, attach, ls, approve/deny/answer, stop, stop-all, probe, serve
fixtures/claude/      recorded claude streams per CLI version; a fake-claude binary for tests
fixtures/codex/       recorded codex app-server sessions per CLI version; a fake-codex binary for tests
docs/protocol.md      the contract UIs build against
docs/claude.md        how the claude driver talks to the CLI, with the verified message shapes
docs/codex.md         how the codex driver talks to app-server, with the verified message shapes
schema/               auriga.schema.json, generated from the protocol crate
```

Three ways in, one set of types: link `auriga-core` (Rust), talk JSON-RPC to `aurigad` (any app), or
use the `auriga` CLI.

## Protocol in one screen

- **Sessions** have one of five states: `working`, `needs_you`, `done`, `idle` (optionally `limited`
  until a reset time), `ended`. A session keeps its CLI process alive between turns, stops it after
  5 minutes idle and resumes it on the next turn.
- **Turns** are lists of **items** that start, stream deltas and complete: `message`, `reasoning`,
  `command`, `file_change`, `tool`, `web`, `plan`, `subagent`, `request`, `usage`, `rate_limit`.
  Every turn ends with exactly one `turn.terminal` (`completed`, `interrupted`, `failed` + a failure
  class: `usage_limit`, `auth`, `not_installed`, `crashed`, `timeout`, `resume_lost`,
  `provider_error`, `cancelled`).
- **Requests** (approvals and questions) are items with an id. Answer with `request.respond`:
  `allow`, `allow_for_session`, `deny {message}`, `deny_and_stop`, or `answer {answers}`. Answers to an
  id that is no longer pending are rejected; requests never time out into a denial.
- **Policy** per session: `ask`, `auto_edits`, `auto`, `full`, plus `allow_dirs`, `network` and an
  `always_ask` list (push, PR, publish by default) that no mode removes.
- **Events** carry a per-session `seq` (gap-free) and a global `cursor`. `events.subscribe` with
  `after_cursor` replays what you missed, then streams live.

Methods: `providers.list`, `providers.probe`, `accounts.list`, `accounts.add`, `session.create`,
`session.resume`, `session.list`, `session.get`, `session.close`, `session.fork` (planned),
`turn.start`, `turn.steer`, `turn.interrupt`, `request.respond`, `events.subscribe`,
`events.unsubscribe`, `events.read`, `usage.get`, `stop_all`, `daemon.status`.
Details and example JSON: [docs/protocol.md](docs/protocol.md).

## Use it

```sh
just build                                   # target/release/{auriga,aurigad}
auriga providers                             # installed CLIs
auriga probe claude                          # signed in? plan? (no tokens spent)
auriga run grok "create hello.txt" --cwd /tmp/x   # agy, grok, opencode, gemini = acp:<name>
auriga run claude "fix the failing test" --cwd ~/code/app --policy auto_edits
auriga ls                                    # sessions and their states
auriga attach ses_01m93…                     # replay + follow from another terminal; answer requests
auriga approve req_01m93… [--session] | auriga deny req_01m93… [--message "…"] [--stop]
auriga send ses_01m93… "now add a test"      # next turn (resumes the CLI if it was stopped)
auriga stop ses_01m93… | auriga stop-all
```

Every command takes `--json`. `auriga` starts `aurigad` in the background when nothing answers on
`~/.auriga/aurigad.sock`; `just serve` runs it in the foreground. `$AURIGA_HOME` moves the data dir
and socket; `$AURIGA_CLAUDE_BIN` / `$AURIGA_CODEX_BIN` (and `$AURIGA_AGY_BIN`, `$AURIGA_GROK_BIN`,
…) point at a specific binary. In `run`/`send`, Ctrl-C
interrupts the turn and a second Ctrl-C detaches (the session keeps running in the daemon).

## Develop

```sh
just check     # cargo fmt --check, clippy -D warnings, tests
just schema    # regenerate schema/auriga.schema.json (a test fails when it is stale)
```

Parsers are pure and tested against recordings in `fixtures/<cli>/<version>/`; the session runtime
is tested against `fake-claude`, `fake-codex` and `fake-acp`, binaries that speak claude's
stream-json and control protocol, codex's app-server JSON-RPC and ACP. ACP details and per-agent
quirks: [docs/acp.md](docs/acp.md).
See [AGENTS.md](AGENTS.md) for conventions and the plan in `thoughts/plans/`.
