# auriga

Auriga runs coding-agent CLIs as headless sessions using your existing sign-ins. Clients can stream
typed turn events, answer approvals and questions, interrupt work, and replay stored events on
reconnect. Auriga starts the provider CLI and uses its protocol without reading its credential files
or calling a model API directly. It removes API-key environment variables by default.

The first integration is a macOS app that embeds `auriga-core` and its drivers in its Rust engine.
Further app integrations are planned. Other clients can use newline-delimited JSON-RPC over a local
Unix socket or stdio, or use the `auriga` CLI. See [the protocol reference](docs/protocol.md).

## Providers and platforms

| Provider | Transport and validation |
| --- | --- |
| Claude Code | `claude -p` with bidirectional stream JSON. Verified against 2.1.322. [Driver notes](docs/claude.md) |
| Codex | `codex app-server` over JSON-RPC. Verified against 0.167.0. [Driver notes](docs/codex.md) |
| Grok Build | ACP over stdio. Verified against 1.0.70. [Driver notes](docs/acp.md) |
| Antigravity | ACP over stdio. Verified through session creation with 1.4.12. Live turns remain unverified. [Driver notes](docs/acp.md) |
| opencode | ACP handshake and session creation verified with 1.17.11. Live turns remain unverified. [Driver notes](docs/acp.md) |
| Gemini CLI | Experimental ACP adapter. Live use remains unverified. [Driver notes](docs/acp.md) |

Claude Code and non-strict Codex sessions accept [image attachments](docs/protocol.md#image-input)
through `input.images`. Strict Codex sessions and ACP drivers reject images.

Use Auriga only with trusted local clients. The daemon reads each full JSON line before checking
attachment limits. Providers may retain images in transcripts, and Auriga may record provider
errors in [session events](docs/protocol.md#events).

The workspace uses Unix APIs. macOS is the validation platform. Linux and other Unix platforms
have no CI coverage yet, and Windows is unsupported. Live runs also require a supported provider
CLI installed and signed in on the same machine.

## Build and run

Install current stable Rust, `just`, and a C toolchain to build bundled SQLite. On macOS, the Xcode
Command Line Tools provide the C compiler.

```sh
git clone https://github.com/rakshans1/auriga.git
cd auriga
just build
./target/release/auriga providers
./target/release/auriga probe claude
./target/release/auriga run claude 'Show the files in this directory' --cwd "$PWD" --policy ask
```

The CLI starts the sibling `aurigad` when needed. Run `just serve` to start it in the foreground.
`AURIGA_HOME` sets the data directory (default `~/.auriga`), and `AURIGA_SOCKET` overrides the
default socket in that directory. `AURIGA_CLAUDE_BIN`, `AURIGA_CODEX_BIN`, and the corresponding ACP
provider variables override executable discovery.

Use `auriga ls` to find session IDs, `auriga attach SESSION_ID` to replay and follow events, and
`auriga send SESSION_ID 'Next prompt'` to continue. Approvals can be answered in the attached CLI
or by request ID. `auriga stop SESSION_ID` interrupts the active turn. Use `--json` for machine-readable
output where applicable.

## Session lifecycle

Auriga writes session events and request decisions to SQLite. Each event has a per-session sequence
number and a global cursor. A client that reconnects can subscribe with its last processed cursor to
replay missed events and then receive live updates. `session.get` includes current pending requests.

Idle provider processes stop after five minutes by default and resume on the next turn. A daemon
restart interrupts active turns and withdraws pending requests while preserving recorded events.

In ordinary sessions, if the driver reports `resume_lost`, Auriga emits a notice and tries to start
a fresh conversation with a summary of earlier turns when available.
[Strict Codex sessions](docs/strict-codex.md) refuse to resume if Auriga cannot verify the original
thread and its history. They never fall back to a fresh conversation.

## Local checks

Install the `rustfmt` and `clippy` components for the current stable Rust toolchain. From a clean
checkout, run the same checks as CI.

```sh
cargo fetch --locked
just check
```

`just check` runs the formatting check, Clippy with warnings treated as errors, and all workspace
tests. They need no installed provider CLIs or credentials. The release fixtures are synthetic
protocol examples, and integration tests use the `fake-claude`, `fake-codex`, and `fake-acp` binaries.
Run `just schema` after changing protocol types to regenerate the
[committed JSON Schema](schema/auriga.schema.json).

## License

[MIT](LICENSE).
