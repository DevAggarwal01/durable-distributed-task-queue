"""Real PostgreSQL + MinIO + gRPC acceptance scenarios; also shared by the benchmark."""
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait(check, description, timeout=35):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        if check():
            return
        time.sleep(.025)
    raise AssertionError(f"timeout: {description}")


def sql(statement):
    env = dict(os.environ, DATABASE_URL=os.environ["DDTQ_TEST_DATABASE_URL"])
    result = subprocess.check_output(["psql", env["DATABASE_URL"], "-XAt", "-v", "ON_ERROR_STOP=1", "-c", statement], env=env, text=True)
    return result.strip()


class Cluster:
    def __init__(self, build, policy="fixed", stall_ms=250, minimum_ms=100, minimum_samples=30):
        self.build = Path(build).resolve()
        self.queue = f"scenario-{uuid.uuid4()}"
        self.logs = Path(tempfile.mkdtemp(prefix="ddtq-scenario-"))
        self.env = dict(os.environ, DATABASE_URL=os.environ["DDTQ_TEST_DATABASE_URL"])
        self.processes, self.handles = [], []
        self.addresses = [f"127.0.0.1:{free_port()}" for _ in range(2)]
        self.metrics = f"127.0.0.1:{free_port()}"
        for index, address in enumerate(self.addresses):
            flags = ["--listen", address, "--lease-seconds", "2", "--policy", policy,
                     "--stall-ms", str(stall_ms), "--minimum-runtime-ms", str(minimum_ms),
                     "--minimum-samples", str(minimum_samples)]
            if index == 0:
                flags += ["--metrics", self.metrics]
            self.start("server", *flags)
        wait(lambda: all(self.ready(a) for a in self.addresses), "servers ready")

    def start(self, app, *args):
        output = (self.logs / f"{app}-{len(self.processes)}.log").open("w")
        self.handles.append(output)
        proc = subprocess.Popen([str(self.build / f"queue_{app}"), *args], env=self.env, stdout=output, stderr=output)
        self.processes.append(proc)
        return proc

    def cli(self, *args, server=0, check=True):
        return subprocess.run([str(self.build / "queue_cli"), "--server", self.addresses[server], *args],
                              env=self.env, capture_output=True, text=True, check=check, timeout=15)

    def ready(self, address):
        index = self.addresses.index(address)
        response = self.cli("--action", "get", "--job", str(uuid.uuid4()), server=index, check=False)
        return response.returncode == 1 and response.stderr.startswith("5:")

    def enqueue(self, segments=12, segment_ms=40, interval=2, handler="synthetic", input_file=None):
        args = ["--action", "enqueue", "--queue", self.queue, "--key", str(uuid.uuid4()), "--handler", handler,
                "--segments", str(segments), "--segment-ms", str(segment_ms), "--checkpoint-interval", str(interval),
                "--payload", "repeatable", "--id-only", "true"]
        if input_file:
            args += ["--input", str(input_file)]
        return self.cli(*args).stdout.strip()

    def worker(self, *args, server=0):
        worker_id=str(uuid.uuid4())
        proc=self.start("worker", "--server", self.addresses[server], "--queue", self.queue,
                          "--worker-id", worker_id, "--heartbeat-ms", "100", *args)
        proc.worker_id=worker_id
        return proc

    def job(self, job):
        return json.loads(self.cli("--action", "get", "--job", job, "--json", "true").stdout)

    def finish(self, job):
        wait(lambda: self.job(job)["state"] in ["succeeded", "dead"], f"job {job}; logs {self.logs}")
        result = self.job(job)
        assert result["state"] == "succeeded", result
        return result

    def artifact(self, *args):
        return subprocess.check_output([str(self.build / "queue_artifacts"), *args], env=self.env, text=True, timeout=60)

    def manifest(self, job):
        return json.loads(self.artifact("--action", "manifest", "--ref", self.job(job)["result"]))

    def close(self):
        for proc in reversed(self.processes):
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=6)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
        # Expire abandoned test attempts and release their slots without waiting for a lease.
        sql(f"UPDATE attempts SET lease_deadline=clock_timestamp()-interval '1 second' WHERE job_id IN "
            f"(SELECT job_id FROM jobs WHERE queue_name='{self.queue}') AND status='active'")
        # Future server reapers safely reconcile them; no mutation of successful results.
        for handle in self.handles:
            handle.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def checkpoint_recovery(build, after, prefix):
    with Cluster(build, policy="off") as c:
        job = c.enqueue(segments=8)
        worker = c.worker(f"--crash-after-{after}", str(prefix))
        wait(lambda: worker.poll() is not None, "fault injection")
        assert worker.returncode in [77, 78,79]
        durable = c.job(job)["checkpointPrefix"]
        assert durable == (prefix-1 if after == "upload" else prefix)
        c.worker(server=1)
        saved = c.finish(job)
        assert saved["round"] == 2
        resumed = sql(f"SELECT starting_prefix FROM attempts WHERE attempt_id='{saved['winningAttemptId']}'")
        assert int(resumed) == durable
        manifest = c.manifest(job)
        assert len(manifest["segments"]) == 8
        expected = [hashlib.sha256(f"repeatable:{i}".encode()).hexdigest() for i in range(8)]
        # Synthetic segment contents are the hex hash; manifest digests hash those bytes again.
        assert [s["sha256"] for s in manifest["segments"]] == [hashlib.sha256(s.encode()).hexdigest() for s in expected]
        print(json.dumps({"scenario": f"crash_after_{after}", "job": job, "resume_prefix": durable, "status": "passed"}), flush=True)


def speculation(build, policy):
    with Cluster(build, policy=policy, minimum_samples=1) as c:
        # A clean primary establishes an adaptive reference sample in the same size bucket.
        training = c.enqueue(segments=12)
        trainer = c.worker()
        c.finish(training)
        trainer.terminate()
        trainer.wait(timeout=5)
        job = c.enqueue(segments=12, segment_ms=50)
        c.worker("--slowdown", "20", "--slow-after", "4")
        wait(lambda: c.job(job).get("checkpointPrefix", 0) >= 4, "checkpoint before slowdown")
        c.worker(server=1)
        saved = c.finish(job)
        attempts = sql(f"SELECT kind||':'||starting_prefix||':'||status FROM attempts WHERE job_id='{job}' ORDER BY kind")
        assert "speculative:4:succeeded" in attempts, attempts
        assert "primary:0:superseded" in attempts, attempts
        wait(lambda: "worker_stopped" in "".join(p.read_text() for p in c.logs.glob("worker-*.log")), "loser cancellation")
        with urllib.request.urlopen(f"http://{c.metrics}/metrics") as response:
            metrics = response.read().decode()
        assert "ddtq_rpc_seconds_bucket" in metrics and "ddtq_speculation_slots_used 0" in metrics
        print(json.dumps({"scenario": f"{policy}_speculation", "job": job, "attempts": attempts, "status": "passed"}), flush=True)


def media_and_gc(build):
    with Cluster(build, policy="off") as c:
        video = c.logs / "input.mp4"
        bad=c.logs / "bad.mp4";bad.write_bytes(b"not a video")
        rejected=c.cli("--action","enqueue","--handler","ffmpeg","--input",str(bad),"--segments","1","--queue",c.queue,"--key",str(uuid.uuid4()),check=False)
        assert rejected.returncode!=0 and rejected.stderr.startswith("3:"),rejected
        subprocess.run(["ffmpeg", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc2=size=96x64:rate=8", "-t", "4", "-c:v", "libx264", "-threads", "1", str(video)], check=True)
        job = c.enqueue(segments=4, handler="ffmpeg", input_file=video)
        worker = c.worker("--crash-after-checkpoint", "2")
        wait(lambda: worker.poll() is not None, "FFmpeg checkpoint")
        c.worker(server=1)
        c.finish(job)
        m = c.manifest(job)
        assert len(m["segments"]) == 4
        for i, ref in enumerate(m["segments"]):
            segment = c.logs / f"segment-{i}.ts"
            c.artifact("--action", "get", "--ref", json.dumps(ref), "--file", str(segment))
            subprocess.run(["ffmpeg", "-v", "error", "-i", str(segment), "-f", "null", "-"], check=True)
        # A clean encode of the same pinned input must produce identical segment bytes.
        clean = c.enqueue(segments=4, handler="ffmpeg", input_file=video)
        c.finish(clean)
        assert [s["sha256"] for s in c.manifest(clean)["segments"]] == [s["sha256"] for s in m["segments"]]
        winner = c.job(job)["winningAttemptId"]
        orphan = c.logs / "orphan"
        orphan.write_bytes(b"unreferenced upload")
        c.artifact("--action", "put", "--file", str(orphan), "--key", f"jobs/{job}/attempts/{winner}/orphan")
        sql(f"UPDATE attempts SET ended_at=clock_timestamp()-interval '25 hours' WHERE attempt_id='{winner}'")
        preview = c.artifact("--action", "gc")
        assert "would-delete" in preview
        deleted = c.artifact("--action", "gc", "--delete", "true")
        assert "deleted=1" in deleted, deleted
        assert c.manifest(job) == m
        # Replay committed operations through a server that cannot reach object storage.
        endpoint=c.env["S3_ENDPOINT"];c.env["S3_ENDPOINT"]=f"http://127.0.0.1:{free_port()}"
        address=f"127.0.0.1:{free_port()}";c.addresses.append(address);c.start("server","--listen",address)
        c.env["S3_ENDPOINT"]=endpoint;wait(lambda:c.ready(address),"replay server ready")
        accepted=c.job(job)
        original_key=sql(f"SELECT idempotency_key FROM jobs WHERE job_id='{job}'")
        assert c.cli("--action","enqueue","--queue",c.queue,"--key",original_key,"--payload",accepted['payload'],"--id-only","true",server=2).stdout.strip()==job
        assert "applied: true" in c.cli("--action","complete","--attempt",winner,"--result",c.job(job)["result"],server=2).stdout
        cp=json.loads(sql(f"SELECT json_build_object('id',checkpoint_id,'attempt',attempt_id,'ref',manifest_ref) FROM checkpoints WHERE job_id='{job}' ORDER BY created_at LIMIT 1"))
        assert "applied: true" in c.cli("--action","checkpoint","--attempt",cp['attempt'],"--request-id",cp['id'],"--ref",cp['ref'],server=2).stdout
        print(json.dumps({"scenario": "ffmpeg_resume_validation_and_gc", "job": job, "status": "passed"}), flush=True)


def run(build):
    checkpoint_recovery(build, "checkpoint", 4)
    checkpoint_recovery(build, "upload", 3)
    checkpoint_recovery(build,"segment",4)
    speculation(build, "fixed")
    speculation(build, "adaptive")
    media_and_gc(build)
    storage_outage(build)


def storage_outage(build):
    with Cluster(build,policy="off") as c:
        job=c.enqueue(segments=8)
        endpoint=c.env["S3_ENDPOINT"]
        c.env["S3_ENDPOINT"]=f"http://127.0.0.1:{free_port()}"
        failing=c.worker()
        wait(lambda: c.job(job).get("round",1)>=2,"storage outage causes retry")
        failing.terminate();failing.wait(timeout=5)
        assert not c.job(job).get("checkpoint"),"uncommitted upload became visible"
        c.env["S3_ENDPOINT"]=endpoint;c.worker(server=1);c.finish(job)
        print(json.dumps({"scenario":"worker_storage_partition","job":job,"status":"passed"}),flush=True)


if __name__ == "__main__":
    run(sys.argv[1])
