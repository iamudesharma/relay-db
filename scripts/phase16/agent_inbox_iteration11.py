"""Exercise an authorized two-process agent exchange across a server restart."""

import argparse
from contextlib import contextmanager
from hashlib import file_digest
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time


COLLECTION = "app"
TENANT = "inbox-fixture"


def json_request(peer, request=None, error=None):
    connection = HTTPConnection("127.0.0.1", peer["port"], timeout=5)
    try:
        headers = {"Authorization": f"Bearer {peer['credential']}"}
        if request is None:
            connection.request("GET", "/v1/agent/capabilities", headers=headers)
        else:
            headers["Content-Type"] = "application/json"
            envelope = {"version": 1, "request_id": "process-inbox", "command": request}
            connection.request("POST", "/v1/command", json.dumps(envelope), headers)
        response = connection.getresponse()
        body = response.read(256 * 1024 + 1)
        assert len(body) <= 256 * 1024
        result = json.loads(body)
        if error:
            assert result.get("error", {}).get("code") == error, response.status
            return None
        if response.status != 200:
            raise RuntimeError(f"agent request failed: HTTP {response.status} "
                               f"{result.get('error', {}).get('code')}")
        return result["result"] if request is not None else result
    finally:
        connection.close()


def job(peer, feature, request, error=None):
    return json_request(peer, {"op": "durable_workflow", "collection": COLLECTION,
                               "request": {"op": feature, "request": request}}, error)


def checkpoint(peer, op, **fields):
    return job(peer, "task_checkpoint", {"op": op, **fields})["checkpoint"]


def inbox(peer, op, *, error=None, **fields):
    answer = job(peer, "agent_inbox", {"op": op, **fields}, error)
    return None if error else answer["result"]


def transition(peer, task, key, action):
    return checkpoint(peer, "transition", id=task["id"], expected_version=task["version"],
                      operation_key=key, action=action)


def save(peer, task, key, context, tools):
    return transition(peer, task, key, {"action": "save", "context": context, "tools": tools})


def watch(peer, task_id, unread):
    response = inbox(peer, "watch", task_id=task_id, limit=8)
    assert response["kind"] == "notification" and response["unread_in_page"] == unread
    (delivery,) = response["deliveries"]
    return delivery


def acknowledge(peer, delivery):
    message_id = delivery["message"]["id"]
    revision = delivery["revision"]
    inbox(peer, "acknowledge_fenced", id=message_id, revision=revision + 1, error="VERSION_CONFLICT")
    committed = inbox(peer, "acknowledge_fenced", id=message_id, revision=revision)["message"]
    assert (committed["id"], committed["state"]) == (message_id, "acknowledged")
    inbox(peer, "acknowledge_fenced", id=message_id, revision=revision, error="VERSION_CONFLICT")


def create_owner_task(peer, data):
    task = checkpoint(peer, "start", idempotency_key="process-owner-task",
                      context={"step": "await-square"})
    offered = transition(peer, task, "offer-to-compute-peer", {"action": "offer", "agent_id": data["other_id"]})
    assert offered["version"] == task["version"] + 1
    return {"task": offered["id"], "version": offered["version"]}


def send_owner_request(peer, data):
    fields = {"task_id": data["task"], "recipient_agent_id": data["other_id"],
              "expires_at_ms": data["expires_at_ms"], "idempotency_key": "square-request",
              "payload": {"tool": "square", "value": 19}}
    message = inbox(peer, "send", **fields)["message"]
    assert inbox(peer, "send", **fields)["message"] == message
    return {"request": message["id"], "cursor": message["cursor"]}


def run_peer_tool(peer, data):
    print(json.dumps({"phase": "watch-armed", "pid": os.getpid()}), flush=True)
    delivery = watch(peer, data["task"], 1)
    request = delivery["message"]
    assert request["sender_agent_id"] == data["other_id"]
    tool = request["payload"]
    assert tool == {"tool": "square", "value": 19}
    value = tool["value"]
    result = {"for_request": request["id"], "tool": "square", "result": value * value}
    envelope = {"task_id": data["task"], "recipient_agent_id": data["other_id"],
                "expires_at_ms": data["expires_at_ms"], "idempotency_key": "square-result",
                "payload": result}
    task = checkpoint(peer, "start", idempotency_key="process-peer-tool-state",
                      context={"step": "ready"})
    task = save(peer, task, "remember-square-outcome", {"delivery": envelope}, [
        {"key": "square", "outcome_id": request["id"], "outcome": "completed"},
    ])
    delivered = inbox(peer, "send", **task["context"]["delivery"])["message"]
    acknowledge(peer, delivery)
    return {"peer_checkpoint": task["id"], "request": request["id"], "result": delivered["id"],
            "computed": True}


def restart_peer(peer, data):
    task = checkpoint(peer, "inspect", id=data["peer_checkpoint"])
    assert task["context"]["delivery"]["payload"]["result"] == 361
    returned = inbox(peer, "send", **task["context"]["delivery"])["message"]
    assert returned["id"] == data["result"]
    delivery = watch(peer, data["task"], 0)
    message = delivery["message"]
    assert message["id"] == data["request"] and message["state"] == "acknowledged"
    assert inbox(peer, "list", task_id=data["task"], limit=8,
                 after=message["cursor"])["messages"] == []
    return {"request": message["id"], "result": returned["id"], "computed": False}


def check_unrelated(peer, data):
    response = inbox(peer, "watch", task_id=data["task"], limit=8)
    assert response["deliveries"] == [] and response["unread_in_page"] == 0
    inbox(peer, "acknowledge_fenced", id=data["result"], revision=1, error="NOT_FOUND")
    job(peer, "task_checkpoint", {"op": "inspect", "id": data["task"]}, error="NOT_FOUND")
    return {"isolated": True}


def restart_owner(peer, data):
    task = checkpoint(peer, "inspect", id=data["task"])
    assert task["version"] == data["version"] and task["context"] == {"step": "await-square"}
    delivery = watch(peer, data["task"], 1)
    result = delivery["message"]
    assert result["id"] == data["result"]
    assert result["payload"] == {"for_request": data["request"], "tool": "square", "result": 361}
    assert inbox(peer, "list", task_id=data["task"], limit=8,
                 after=result["cursor"])["messages"] == []
    acknowledge(peer, delivery)
    context = {"step": "verified", "square": result["payload"]["result"]}
    tools = [{"key": "square", "outcome_id": result["id"], "outcome": "completed"}]
    advanced = save(peer, task, "record-peer-outcome", context, tools)
    assert advanced == save(peer, task, "record-peer-outcome", context, tools)
    assert advanced["id"] == data["task"] and advanced["version"] == task["version"] + 1
    assert advanced["tools"]["square"]["outcome_id"] == result["id"]
    return {"task": advanced["id"], "version": advanced["version"], "verified_value": 361}


STAGES = {stage.__name__: stage for stage in (
    create_owner_task, send_owner_request, run_peer_tool, restart_peer, check_unrelated, restart_owner,
)}


def run_worker(stage):
    peer, data = json.load(sys.stdin)
    scope = json_request(peer)
    assert (scope["tenant"], scope["project"], scope["agent_id"]) == (TENANT, "default", peer["id"])
    assert scope["agent_inbox"]
    result = STAGES[stage](peer, data)
    print(json.dumps({"stage": stage, "pid": os.getpid(), **result}))


@contextmanager
def worker(stage, peer, data):
    with subprocess.Popen([sys.executable, __file__, "--worker", stage], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
        try:
            child.stdin.write(json.dumps([peer, data]))
            child.stdin.close()
            child.stdin = None
            yield child
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()


def finish_worker(child, capture):
    out, err = child.communicate(timeout=20)
    if child.returncode:
        print(json.dumps({"pid": child.pid, "exit": child.returncode, "error": err}), file=capture)
        raise RuntimeError("agent client failed")
    result = json.loads(out)
    print(json.dumps({"exit": child.returncode, **result}), file=capture, flush=True)
    return result


def stage_run(stage, peer, data, capture):
    with worker(stage, peer, data) as child:
        return finish_worker(child, capture)


def cli_json(cli, *args):
    process = subprocess.run([*cli, *args], capture_output=True, text=True, check=True, timeout=20)
    return json.loads(process.stdout) if process.stdout else None


def provision(cli):
    cli_json(cli, "init", "--shards", "1")
    cli_json(cli, "tenant-create", TENANT)
    peers = []
    for _ in range(3):
        identity = cli_json(cli, "agent-identity", "create", TENANT, "default")["id"]
        role = cli_json(cli, "agent-identity", "issue", TENANT, "default", identity,
                        "--role", "writer", "--collection", COLLECTION)
        peers.append({"id": identity, "credential": role["api_key"]})
    assert len({peer["credential"] for peer in peers}) == 3
    return peers


@contextmanager
def server(cli, name, output):
    path = output / f"{name}.log"
    with path.open("x") as log:
        daemon = subprocess.Popen([*cli, "serve", "--listen", "127.0.0.1:0"], stdout=log, stderr=log)
    try:
        until = time.monotonic() + 10
        while time.monotonic() < until and daemon.poll() is None:
            ready = re.search(r"^RelayDB listening on 127\.0\.0\.1:(\d+)$", path.read_text(), re.M)
            if ready:
                yield int(ready[1])
                return
            time.sleep(.025)
        raise RuntimeError("agent fixture server did not listen")
    finally:
        if daemon.poll() is None:
            daemon.send_signal(signal.SIGINT)
            try:
                daemon.wait(timeout=10)
            except subprocess.TimeoutExpired:
                daemon.kill()
                daemon.wait()
        (output / f"{name}.status").write_text(f"{daemon.returncode}\n")
        assert daemon.returncode == 0


def screen(binary, backend, output):
    with binary.open("rb") as file:
        digest = file_digest(file, "sha256").hexdigest()
    output.mkdir(parents=True)
    with tempfile.TemporaryDirectory(prefix="relaydb-inbox-process-") as root:
        with (output / "processes.jsonl").open("x") as capture:
            exchange(binary, backend, output, root, capture, digest)


def exchange(binary, backend, output, root, capture, digest):
    cli = [str(binary), "--data-dir", root]
    if backend == "native":
        cli += ["--native-storage", "--global-wal"]
    owner, peer, unrelated = provision(cli)
    data = {"expires_at_ms": int(time.time() * 1000) + 300_000}
    with server(cli, "before-restart", output) as port:
        before_owner = {**owner, "port": port}
        before_peer = {**peer, "port": port}
        created = stage_run("create_owner_task", before_owner, {"other_id": peer["id"]}, capture)
        data.update(task=created["task"], version=created["version"])
        with worker("run_peer_tool", before_peer, {**data, "other_id": owner["id"]}) as child:
            started = json.loads(child.stdout.readline())
            assert started["phase"] == "watch-armed"
            print(json.dumps(started), file=capture, flush=True)
            sent = stage_run("send_owner_request", before_owner, {**data, "other_id": peer["id"]}, capture)
            durable = finish_worker(child, capture)
        assert sent["request"] == durable["request"]
        data.update(request=sent["request"], result=durable["result"],
                    peer_checkpoint=durable["peer_checkpoint"])
    with server(cli, "after-restart", output) as port:
        stage_run("check_unrelated", {**unrelated, "port": port}, data, capture)
        stage_run("restart_peer", {**peer, "port": port}, data, capture)
        result = stage_run("restart_owner", {**owner, "port": port}, data, capture)
    print(json.dumps({"backend": backend, "binary_sha256": digest, "servers_reopened": True,
                      "checkpoint_advanced": result["version"], "value": result["verified_value"]}))


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--worker":
        run_worker(sys.argv[2])
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("binary", type=Path)
        parser.add_argument("backend", choices=("sqlite", "native"))
        parser.add_argument("output", type=Path)
        args = parser.parse_args()
        screen(args.binary, args.backend, args.output)
