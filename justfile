# auriga task runner

set shell := ["bash", "-Eeuo", "pipefail", "-c"]

default:
    @just --list --unsorted

alias c := check
alias b := build

# fmt --check, clippy -D warnings, tests
check:
    cargo fmt --all -- --check
    cargo clippy --workspace --all-targets -- -D warnings
    cargo test --workspace

# Release build of auriga and aurigad
build:
    cargo build --release -p auriga-cli -p auriga-daemon

# Format the workspace
fmt:
    cargo fmt --all

# Run aurigad in the foreground (socket at ~/.auriga/aurigad.sock)
serve *args:
    cargo run -q -p auriga-daemon --bin aurigad -- {{ args }}

# Write the protocol JSON Schema to schema/auriga.schema.json
schema:
    mkdir -p schema
    cargo run -q -p auriga-cli --bin auriga -- schema > schema/auriga.schema.json

# Run auriga with arguments
run *args:
    cargo run -q -p auriga-cli --bin auriga -- {{ args }}
