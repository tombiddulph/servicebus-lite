#!/usr/bin/env python3
"""Exercise a pre-built bundled image. Run from the repository root."""
import http.client
import json
import subprocess
import sys
import time
import uuid

image = sys.argv[1] if len(sys.argv) > 1 else "servicebus-lite-explorer-local"
name = "sbl-explorer-" + uuid.uuid4().hex[:12]


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def request(port, path, host=None, origin=None, method="GET"):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    headers = {"Host": host or f"127.0.0.1:{port}"}
    if origin:
        headers["Origin"] = origin
    connection.request(method, path, headers=headers)
    response = connection.getresponse()
    body = response.read()
    connection.close()
    return response.status, body


try:
    docker("run", "-d", "--name", name, "-p", "127.0.0.1::5301",
           "-p", "127.0.0.1::5300", image)
    port = int(docker("port", name, "5301/tcp").rsplit(":", 1)[1])
    admin = int(docker("port", name, "5300/tcp").rsplit(":", 1)[1])
    for _ in range(90):
        try:
            if request(port, "/health")[0] == 200:
                break
        except OSError:
            pass
        time.sleep(1)
    else:
        raise AssertionError("Explorer failed to become ready: " + docker("logs", name))
    assert request(port, "/$explorer/")[0] == 200
    assert request(port, "/$explorer/", host=f"evil.example:{port}")[0] == 400
    assert request(port, "/$explorer/", origin="http://evil.example")[0] == 403
    assert request(port, "/$explorer/_blazor", method="POST")[0] == 403
    assert request(admin, "/$explorer/")[0] == 404
    process = subprocess.Popen(
        ["docker", "exec", "-i", name, "dotnet", "/app/mcp/ServiceBusLite.Mcp.dll"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        initialize = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
                      "params": {"protocolVersion": "2025-03-26",
                                 "capabilities": {}, "clientInfo": {"name": "smoke", "version": "1"}}}
        process.stdin.write(json.dumps(initialize) + "\n")
        process.stdin.flush()
        reply = json.loads(process.stdout.readline())
        assert reply["id"] == 1 and "result" in reply, reply
        process.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
        process.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                                        "params": {"name": "get_namespace", "arguments": {}}}) + "\n")
        process.stdin.flush()
        reply = json.loads(process.stdout.readline())
        assert reply["id"] == 2 and not reply.get("error") and not reply.get("result", {}).get("isError"), reply
    finally:
        process.stdin.close()
        process.wait(timeout=15)
    docker("stop", "-t", "15", name)
    assert docker("inspect", "-f", "{{.State.ExitCode}}", name) == "0"
    docker("rm", name)
    docker("run", "-d", "--name", name, "-p", "127.0.0.1::5301", image)
    port = int(docker("port", name, "5301/tcp").rsplit(":", 1)[1])
    for _ in range(90):
        try:
            if request(port, "/health")[0] == 200:
                break
        except OSError:
            pass
        time.sleep(1)
    else:
        raise AssertionError("Second Explorer failed to become ready")
    docker("exec", name, "sh", "-c",
           'for p in /proc/[0-9]*; do [ "$(cat "$p/comm" 2>/dev/null)" = dotnet ] && kill -9 "${p##*/}"; done; true')
    assert subprocess.check_output(["docker", "wait", name], text=True, timeout=20).strip() != "0"
    failed = subprocess.run(
        ["docker", "run", "--rm", "-e", "SERVICEBUSLITE_EXPLORER_PORT=invalid", image],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=30)
    assert failed.returncode != 0, "Invalid Explorer configuration must stop the container"
    print("Bundled Explorer smoke passed")
finally:
    subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
