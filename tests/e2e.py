"""Exercise real RPCs through two server processes and recovery after SIGKILL."""
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid

build = Path(sys.argv[1]).resolve()
environment = dict(os.environ, DATABASE_URL=os.environ["DDTQ_TEST_DATABASE_URL"])
logs = Path(tempfile.mkdtemp(prefix="ddtq-e2e-"))
processes = []
handles = []


def start(name, *arguments):
    handle = (logs / f"{name}-{len(processes)}.log").open("w")
    handles.append(handle)
    process = subprocess.Popen([str(build / f"queue_{name.split('-')[0]}"), *arguments],
                               env=environment, stdout=handle, stderr=handle)
    processes.append(process)
    return process


def port():
    with socket.socket() as connection:
        connection.bind(("127.0.0.1", 0))
        return connection.getsockname()[1]


def cli(address, *arguments, check=True):
    return subprocess.run([str(build / "queue_cli"), "--server", address, *arguments],
                          env=environment, text=True, capture_output=True, timeout=12, check=check)


def wait_for(check, description, timeout=25):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if check():
            return
        time.sleep(0.1)
    raise AssertionError(f"timeout: {description}; logs: {logs}")


def sql(statement):
    return subprocess.check_output(["psql", environment["DATABASE_URL"], "-XAt", "-v", "ON_ERROR_STOP=1", "-c", statement],
                                   text=True, env=environment, timeout=12).strip()


try:
    a, b = f"127.0.0.1:{port()}", f"127.0.0.1:{port()}"
    server_a = start("server-a", "--listen", a, "--lease-seconds", "2", "--runtime-seconds", "60")
    server_b = start("server-b", "--listen", b, "--lease-seconds", "2", "--runtime-seconds", "60")
    queue, key = f"e2e-{uuid.uuid4()}", str(uuid.uuid4())
    def ready(address):
        response = cli(address, "--action", "get", "--job", str(uuid.uuid4()), check=False)
        return response.returncode == 1 and response.stderr.startswith("5:")
    wait_for(lambda: ready(a) and ready(b), "both servers ready")
    args = ("--action", "enqueue", "--queue", queue, "--key", key, "--payload", "recovery-demo", "--id-only", "true")
    job = cli(a, *args).stdout.strip()
    assert cli(b, *args).stdout.strip() == job, "cross-server enqueue replay"
    conflict = cli(b, "--action", "enqueue", "--queue", queue, "--key", key, "--payload", "conflict", check=False)
    assert conflict.returncode != 0 and conflict.stderr.startswith("6:"), conflict
    worker = start("worker-slow", "--server", a, "--queue", queue, "--segment-ms", "1000", "--heartbeat-ms", "250")
    wait_for(lambda: sql(f"SELECT state FROM jobs WHERE job_id='{job}'") == "running", "worker claim")
    first_attempt = sql(f"SELECT attempt_id FROM attempts WHERE job_id='{job}'")
    # Let the worker renew a lease at least once, then kill it without a graceful failure RPC.
    wait_for(lambda: int(sql(f"SELECT progress FROM attempts WHERE attempt_id='{first_attempt}'")) >= 1, "worker progress")
    worker.kill()
    worker.wait(timeout=5)
    server_a.kill()
    server_b.kill()
    server_a.wait(timeout=5)
    server_b.wait(timeout=5)
    server_a = start("server-a", "--listen", a, "--lease-seconds", "2")
    server_b = start("server-b", "--listen", b, "--lease-seconds", "2")
    wait_for(lambda: ready(a) and ready(b), "server restart")
    start("worker-fast", "--server", b, "--queue", queue, "--segment-ms", "25", "--heartbeat-ms", "250")
    wait_for(lambda: sql(f"SELECT state FROM jobs WHERE job_id='{job}'") == "succeeded", "lease recovery and completion")
    saved = cli(a, "--action", "get", "--job", job).stdout
    assert "round: 2" in saved and 'state: "succeeded"' in saved, saved
    assert sql(f"SELECT status FROM attempts WHERE attempt_id='{first_attempt}'") == "expired"
    assert sql(f"SELECT count(*) FROM attempts WHERE job_id='{job}'") == "2"
    violations = sql("SELECT count(*) FROM jobs j WHERE state IN ('succeeded','dead','ready') AND EXISTS "
                     "(SELECT 1 FROM attempts a WHERE a.job_id=j.job_id AND a.status='active')")
    assert violations == "0", violations
    print(json.dumps({"test": "two_server_crash_recovery", "job_id": job,
                      "expired_attempt": first_attempt, "status": "passed", "logs": str(logs)}))
finally:
    for process in reversed(processes):
        if process.poll() is None:
            process.send_signal(signal.SIGTERM)
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
    for handle in handles:
        handle.close()
