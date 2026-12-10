import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

for backend, artifact in [
    ("sqlite", "phase16-iteration9-release"),
    ("native", "phase16-iteration9-native"),
]:
    binary = Path("target", artifact, "release", "relaydb").resolve(strict=True)
    with binary.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    with tempfile.TemporaryDirectory(prefix="relaydb-i9-checkpoint-cli-") as root:
        cli = [str(binary), "--data-dir", root]
        if backend == "native":
            cli += ["--global-wal"]
        def run(*args, request=None, key=None, expected_exit=0):
            options = {"RELAYDB_API_KEY": key} if key else {}
            completed = subprocess.run(
                cli + list(args),
                env={**os.environ, **options},
                input=json.dumps(request) if request is not None else "",
                text=True, capture_output=True, timeout=10,
            )
            assert (completed.returncode == 0) == (expected_exit == 0), (
                backend, args[0], completed.returncode, completed.stderr
            )
            return json.loads(completed.stdout or completed.stderr)
        capability = run("jobs-capabilities")
        assert capability["agent_task_checkpoints"]
        run("init")
        key = run("tenant-create", "checkpoint-cli")["api_key"]
        reader_key = run("credential-issue", "checkpoint-cli", "default",
                         "--role", "reader", "--collection", "project")["api_key"]
        start = {"op": "task_checkpoint", "request": {
            "op": "start", "idempotency_key": "draft", "context": {"stage": "init"}
        }}
        started = run("jobs", "project", request=start, key=key)["checkpoint"]
        denied = run("jobs", "project", request=start, key=reader_key, expected_exit=1)
        inspect = {"op": "task_checkpoint", "request": {"op": "inspect", "id": started["id"]}}
        reopened = run("jobs", "project", request=inspect, key=key)["checkpoint"]
        assert reopened == started
        assert denied.get("code", denied.get("error", {}).get("code")) == "FORBIDDEN"
        print(json.dumps({"backend": backend, "sha256": digest, "feature_discovered": True,
                          "reopened_checkpoint_matches": True, "role_denial": "FORBIDDEN"}))
