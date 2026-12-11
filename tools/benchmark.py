"""Controlled 2x2 experiment. Run against a disposable PostgreSQL and MinIO."""
import argparse
import json
from pathlib import Path
import sys
import time
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"tests"))
from scenarios import Cluster, sql, wait


def percentile(values, fraction):
    values=sorted(values)
    return values[min(len(values)-1,int((len(values)-1)*fraction+.5))] if values else None


def experiment(build, jobs, interval, policy, workload):
    with Cluster(build,policy=policy) as c:
        begin=time.monotonic()
        fault=["--crash-after-segment","4"] if workload in ["kill","mixed"] else []
        victim=c.worker("--slowdown", "15" if workload in ["slow", "mixed"] else "1", "--slow-after", "4",*fault)
        identifiers=[]
        if workload=="clean_low":
            c.worker(server=1);c.worker()
            for _ in range(jobs):
                job=c.enqueue(segments=12,segment_ms=40,interval=interval);identifiers.append(job);c.finish(job)
        else:
            identifiers=[c.enqueue(segments=12,segment_ms=40,interval=interval) for _ in range(jobs)]
            if workload in ["kill","mixed"]:
                wait(lambda: victim.poll() is not None,"fault boundary")
                assert victim.returncode==79,"fault worker did not stop at the configured boundary"
            c.worker(server=1);c.worker()
            if workload=="mixed":c.worker("--slowdown","15","--slow-after","4")
            for job in identifiers:c.finish(job)
        elapsed=time.monotonic()-begin
        time.sleep(.2) # allow the heartbeat-controlled loser to emit its terminal event
        rows=json.loads(sql(f"SELECT coalesce(json_agg(t),'[]') FROM (SELECT job_id,"
             "extract(epoch FROM updated_at-created_at) latency,"
             "(SELECT extract(epoch FROM min(a.created_at)-j.created_at) FROM attempts a WHERE a.job_id=j.job_id) queue_wait "
             f"FROM jobs j WHERE queue_name='{c.queue}') t"))
        costs=json.loads(sql(f"SELECT row_to_json(t) FROM (SELECT count(*) attempts,"
            "coalesce(sum(GREATEST(0,progress-starting_prefix)),0) segments_computed,"
            "count(*) FILTER(WHERE kind='speculative') speculative_attempts,"
            "count(*) FILTER(WHERE kind='speculative' AND status='succeeded') speculative_wins "
            f"FROM attempts WHERE job_id IN (SELECT job_id FROM jobs WHERE queue_name='{c.queue}')) t"))
        cp=json.loads(sql(f"SELECT row_to_json(t) FROM (SELECT count(*) count,coalesce(sum((manifest_ref::jsonb->>'size')::bigint),0) bytes "
            f"FROM checkpoints WHERE job_id IN (SELECT job_id FROM jobs WHERE queue_name='{c.queue}')) t"))
        events=[]
        for path in c.logs.glob("worker-*.log"):
            for line in path.read_text().splitlines():
                try:events.append(json.loads(line))
                except json.JSONDecodeError:pass
        starts={};ends={};segment_times={};checkpoint_times={}
        for event in events:
            detail=event["detail"];timestamp=event["time_unix_ms"]/1000
            if event["event"]=="worker_start":starts[detail.split("attempt=")[1].split()[0]]=timestamp
            if event["event"] in ["worker_complete","worker_stopped"]:ends[detail.split()[0]]=timestamp
            if event["event"]=="segment":segment_times[detail.split()[0]]=timestamp
            if event["event"]=="worker_checkpoint":checkpoint_times.setdefault(detail.split()[0],[]).append(timestamp-segment_times[detail.split()[0]])
        worker_seconds=sum(ends.get(a,segment_times.get(a,t))-t for a,t in starts.items())
        losers=json.loads(sql("SELECT coalesce(json_agg(t),'[]') FROM (SELECT a.attempt_id,"
            "extract(epoch FROM j.updated_at) winner_at FROM attempts a JOIN jobs j USING(job_id) "
            f"WHERE a.status='superseded' AND j.queue_name='{c.queue}') t"))
        cancellation=[max(0,ends[r['attempt_id']]-float(r['winner_at'])) for r in losers if r['attempt_id'] in ends]
        membership=json.loads(sql(f"SELECT coalesce(json_agg(t),'[]') FROM (SELECT attempt_id,job_id FROM attempts WHERE job_id IN (SELECT job_id FROM jobs WHERE queue_name='{c.queue}')) t"))
        by_job={}
        for item in membership:by_job.setdefault(item['job_id'],[]).append(item['attempt_id'])
        overlap=0
        for members in by_job.values():
            for i,a in enumerate(members):
                for b in members[i+1:]:
                    if a in starts and b in starts:overlap+=max(0,min(ends.get(a,segment_times.get(a,starts[a])),ends.get(b,segment_times.get(b,starts[b])))-max(starts[a],starts[b]))
        reclaim=json.loads(sql(f"SELECT coalesce(json_agg(t),'[]') FROM (SELECT GREATEST(0,extract(epoch FROM n.created_at-a.lease_deadline)) delay "
            "FROM attempts a JOIN attempts n ON a.job_id=n.job_id AND n.round=a.round+1 AND n.kind='primary' "
            f"WHERE a.status='expired' AND a.job_id IN (SELECT job_id FROM jobs WHERE queue_name='{c.queue}')) t"))
        latencies=[float(r["latency"]) for r in rows];waits=[float(r["queue_wait"]) for r in rows]
        return {"workload":workload,"checkpoint_interval":interval,"policy":policy,"sample_count":len(rows),
            "p50_seconds":percentile(latencies,.5),"p95_seconds":percentile(latencies,.95),"p99_seconds":percentile(latencies,.99),
            "p99_is_exploratory":len(rows)<1000,"throughput_per_second":len(rows)/elapsed,"queue_wait_seconds":waits,
            "worker_seconds_per_job":worker_seconds/len(rows),"segments_recomputed":max(0,int(costs["segments_computed"])-jobs*12),
            "checkpoint_bytes":cp["bytes"],"checkpoint_publish_seconds":[t for samples in checkpoint_times.values() for t in samples],
            "loser_cancellation_seconds":cancellation,
            "overlapping_worker_seconds":overlap,
            "expiry_to_reclaim_seconds":[float(r["delay"]) for r in reclaim],"costs":costs,"raw_samples":rows,"logs":str(c.logs)}


def main():
    parser=argparse.ArgumentParser();parser.add_argument("build");parser.add_argument("--jobs",type=int,default=30)
    parser.add_argument("--repeats",type=int,default=3);parser.add_argument("--intervals",default="1,2,5")
    parser.add_argument("--output",default="results/benchmark.json");parser.add_argument("--adaptive",action="store_true")
    parser.add_argument("--workloads",default="clean_low,clean_saturated,kill,slow,mixed")
    options=parser.parse_args()
    if options.jobs<1 or options.repeats<1:parser.error("jobs and repeats must be positive")
    output=Path(options.output);output.parent.mkdir(parents=True,exist_ok=True);results=[]
    for repeat in range(options.repeats):
        for interval in map(int,options.intervals.split(',')):
            for enabled in [False,True]:
                for policy in (["off","fixed","adaptive"] if options.adaptive else ["off","fixed"]):
                    for workload in options.workloads.split(','):
                        if workload not in ["clean_low","clean_saturated","kill","slow","mixed"]:parser.error("unknown workload")
                        row=experiment(options.build,options.jobs,interval if enabled else 0,policy,workload)
                        row["repeat"]=repeat;results.append(row)
                        output.write_text(json.dumps({"description":"Controlled synthetic workload; worker time is wall time, not CPU cycles", "runs":results},indent=2))
                        print(json.dumps({k:row[k] for k in ["workload","policy","checkpoint_interval","sample_count","p95_seconds","worker_seconds_per_job"]}),flush=True)
    print(f"Saved {len(results)} measured runs to {output}")

if __name__=="__main__":main()
