"""macOS integration test. Run with python3 -I -B and the path to aurigad.

Only synthetic sessions. The daemon and Codex run with an empty environment
apart from isolated paths, with network access denied. No turns are sent.
"""
import contextlib
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import uuid


@contextlib.contextmanager
def daemon(root):
    home = root / ".codex"
    env = dict(HOME=root, TMPDIR=root, CODEX_HOME=home, CODEX_SQLITE_HOME=home,
               AURIGA_HOME=root / "data", PATH="/usr/bin:/bin",
               AURIGA_CODEX_BIN=shutil.which("codex"))
    cmd = ["/usr/bin/sandbox-exec", "-p", "(version 1)(allow default)(deny network*)",
           str(Path(sys.argv[1]).resolve(strict=True)), "--stdio", "--no-socket"]
    with subprocess.Popen(cmd, env=env, cwd=root, stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True, start_new_session=True) as p:
        def call(method, params, reject=False):
            assert method in {"daemon.status", "session.import", "session.import.status",
                              "session.verify", "session.get", "session.close", "session.create"}
            key = str(uuid.uuid4())
            msg = dict(jsonrpc="2.0", id=key, method=method, params=params)
            print(json.dumps(msg), file=p.stdin, flush=True)
            for line in p.stdout:
                reply = json.loads(line)
                if reply.get("id") == key:
                    assert ("error" in reply) == reject, (method, reply)
                    return reply.get("result")
            raise AssertionError("daemon disconnected")

        try:
            yield call
        finally:
            p.stdin.close()
            try:
                p.wait(5)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid, signal.SIGKILL)
                p.wait()
                raise


def seed(root):
    thread = str(uuid.uuid4())
    home = root / ".codex"
    model = "gpt-5.4"
    stamp = "2026-01-01T00:00:00.000Z"
    path = home / "sessions/2026/01/01" / f"rollout-2026-01-01T00-00-00-{thread}.jsonl"
    path.parent.mkdir(parents=True)
    (home / "config.toml").write_text(f'model = "{model}"\n')
    with path.open("w") as f:
        def record(kind, **payload):
            print(json.dumps(dict(timestamp=stamp, type=kind, payload=payload)), file=f)

        record("session_meta", id=thread, cwd=str(root), source="cli", timestamp=stamp,
               originator="codex_cli_rs", cli_version="0.177.3", model_provider="openai")
        for i in range(2):
            turn = str(uuid.uuid4())
            record("event_msg", type="task_started", turn_id=turn)
            record("turn_context", turn_id=turn, model=model, cwd=str(root), effort="high",
                   approval_policy="on-request", sandbox_policy={"type": "read-only"}, summary="auto")
            record("event_msg", type="user_message", message=f"prompt-{i}", images=[], local_images=[])
            for role, kind, text in [("user", "input_text", f"prompt-{i}"),
                                     ("assistant", "output_text", f"answer-{i}")]:
                record("response_item", type="message", role=role, content=[dict(type=kind, text=text)])
            record("event_msg", type="agent_message", message=f"answer-{i}")
            record("event_msg", type="task_complete", turn_id=turn, last_agent_message=f"answer-{i}")
    return dict(migration_id=str(uuid.uuid4()), provider="codex", account="default", home=str(home),
                cwd=str(root), native_id=thread, path=str(path), model=model, effort="high",
                expected_turn_count=2, expected_last_turn_id=turn, source_policy="read_only_on_request",
                policy=dict(mode="ask", network=False))


def fresh(root):
    (root / ".codex").mkdir()
    with daemon(root) as rpc:
        session = rpc("session.create", dict(provider="codex", strict_resume=True, cwd=str(root),
                      policy=dict(mode="ask", network=False), source_policy="read_only_on_request"))["session"]
        assert session["live"] and session["turns"] == 0
        assert session["history_commitment"]["turn_count"] == 0
        ref = {"session": session["id"]}
        if not Path(session["path"]).exists():
            rpc("session.verify", ref, reject=True)
            current = rpc("session.get", ref)["session"]
            assert current["live"] and current["native_id"] == session["native_id"]
        assert rpc("session.close", ref)["state"] == "ended"


def exercise(root):
    source = seed(root)
    path = Path(source["path"])
    original = path.read_bytes()
    with daemon(root) as rpc:
        assert "codex.history_commitment.v1" in rpc("daemon.status", {})["capabilities"]
        info = rpc("session.import", source)["session"]
        ref = {"session": info["id"]}
        proof = info["history_commitment"]
        assert proof["turn_count"] == 2 and not proof["pending"]
        assert proof["rollout_bytes"] == len(original)
        assert proof["rollout_sha256"] == hashlib.sha256(original).hexdigest()
        assert rpc("session.verify", ref)["session"]["history_commitment"] == proof
    with daemon(root) as rpc:
        op = {"migration_id": source["migration_id"]}
        assert rpc("session.import.status", op)["session"]["history_commitment"] == proof
        assert rpc("session.verify", ref)["session"]["history_commitment"] == proof
    snapshot = path.read_bytes()
    for old in [b"prompt-0", b"answer-1"]:
        assert old in snapshot
        path.write_bytes(snapshot.replace(old, b"modified"))
        with daemon(root) as rpc:
            rpc("session.verify", ref, reject=True)
            assert rpc("session.get", ref)["session"]["history_commitment"] == proof
    path.write_bytes(snapshot)
    with daemon(root) as rpc:
        assert rpc("session.verify", ref)["session"]["turns"] == 0
        assert rpc("session.close", ref)["state"] == "ended"


if __name__ == "__main__":
    def timeout(*_):
        raise TimeoutError("offline test timed out")

    if not __debug__:
        raise RuntimeError("the proof requires assertions")
    signal.signal(signal.SIGALRM, timeout)
    signal.alarm(60)
    with tempfile.TemporaryDirectory() as tmp:
        fresh(Path(tmp).resolve())
    print("PASS offline fresh strict create and release without a prompt")
    with tempfile.TemporaryDirectory() as tmp:
        exercise(Path(tmp).resolve())
    print("PASS offline strict import, live and cold verification, substitutions and release")
