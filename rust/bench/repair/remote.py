#!/usr/bin/env python3
"""Remote 3-host MonsterFt DB2 repair benchmark orchestrator.

Supports seeding an identical multi-GiB DB2 across three hosts in parallel,
then running idle partial, idle full blank-disk, and active-load partial repair
trials while collecting phase-level wire telemetry and donor WAL peaks.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import shlex
import subprocess
import sys
import time


class Host:
    def __init__(self, node_id, public_ip, private_ip, user, identity, binary):
        self.id = node_id
        self.public = public_ip
        self.private = private_ip
        self.user = user
        self.identity = str(identity)
        self.binary = binary

    def ssh_cmd(self, remote_cmd):
        return [
            "ssh",
            "-i", self.identity,
            "-o", "BatchMode=yes",
            "-o", "ConnectTimeout=10",
            "-o", "ServerAliveInterval=20",
            "-o", "ServerAliveCountMax=6",
            "-o", "StrictHostKeyChecking=accept-new",
            f"{self.user}@{self.public}",
            remote_cmd,
        ]

    def run(self, remote_cmd, timeout=3600):
        res = subprocess.run(
            self.ssh_cmd(remote_cmd),
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        if res.returncode != 0:
            raise RuntimeError(
                f"node {self.id} ({self.public}) failed ({res.returncode}):\n"
                f"STDOUT: {res.stdout}\nSTDERR: {res.stderr}"
            )
        return res.stdout

    def read_json_optional(self, path):
        out = self.run(f"if [ -f {shlex.quote(path)} ]; then cat {shlex.quote(path)}; fi", timeout=30)
        return json.loads(out) if out.strip() else None

    def write_json(self, path, data):
        payload = json.dumps(data, indent=2)
        self.run(
            f"mkdir -p {shlex.quote(str(Path(path).parent))} && "
            f"cat > {shlex.quote(path)} <<'EOF'\n{payload}\nEOF",
            timeout=30,
        )

    def touch(self, path):
        self.run(f"touch {shlex.quote(path)}", timeout=30)


def parallel(fn, items):
    with ThreadPoolExecutor(max_workers=len(items)) as pool:
        return list(pool.map(fn, items))


def start_node(h, run_dir, config_template, env_extra=None):
    env_prefix = f"FT_IPC_POLL_US={config_template['ipc_poll_us']} "
    if env_extra:
        env_prefix += " ".join(f"{k}={shlex.quote(str(v))}" for k, v in env_extra.items()) + " "
    cmd = f"{env_prefix}{shlex.quote(h.binary)} node {h.id} {shlex.quote(f'{run_dir}/config.json')}"
    return subprocess.Popen(
        h.ssh_cmd(cmd),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )


def start_nodes(hosts, run_dir, config_template, env_extra=None):
    def prep(h):
        h.run(f"rm -rf {shlex.quote(run_dir)} && mkdir -p {shlex.quote(run_dir)}")
        h.write_json(f"{run_dir}/config.json", config_template)

    parallel(prep, hosts)
    return {h.id: start_node(h, run_dir, config_template, env_extra) for h in hosts}


def ensure_clean_cluster(hosts, data_dir, clean_wal=False):
    """Pre-trial hygiene gate: kill stray bench processes, enforce 0 B WALs,
    and verify identical raft_log max seq & DB2 receipt_seq across all 3 hosts."""
    def check_host(h):
        h.run("pkill -TERM -f 'monsterft-repair-bench (node|procA|procB|procC|apply|inspect)' || true", timeout=30)
        script = r"""
import glob, json, os, sqlite3, sys
data_dir, node_id, clean_wal = sys.argv[1], sys.argv[2], sys.argv[3] == "1"
bases = [f"{data_dir}/{node_id}{s}" for s in ("1a", "1b", "1c", "2")]
stale_wals = []
for b in bases:
    w = b + "-wal"
    if os.path.exists(w) and os.path.getsize(w) > 0:
        stale_wals.append((os.path.basename(w), os.path.getsize(w)))
if stale_wals and not clean_wal:
    print(json.dumps({"ok": False, "stale_wals": stale_wals}))
    sys.exit(0)
if stale_wals and clean_wal:
    for b in bases:
        w = b + "-wal"
        if os.path.exists(w) and os.path.getsize(w) > 0:
            c = sqlite3.connect(b)
            c.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
            c.close()
    remaining = [(os.path.basename(b + "-wal"), os.path.getsize(b + "-wal"))
                 for b in bases if os.path.exists(b + "-wal") and os.path.getsize(b + "-wal") > 0]
    if remaining:
        print(json.dumps({"ok": False, "stale_wals": remaining, "cleaned": False}))
        sys.exit(0)
c1 = sqlite3.connect(f"file:{data_dir}/{node_id}1a?mode=ro", uri=True)
raft_max = c1.execute("SELECT MAX(seq) FROM raft_log").fetchone()[0]
c1.close()
c2 = sqlite3.connect(f"file:{data_dir}/{node_id}2?mode=ro", uri=True)
apply_seq = c2.execute("SELECT seq FROM monsterft_meta_apply WHERE id=1").fetchone()[0]
rows = c2.execute("SELECT MAX(id) FROM kv").fetchone()[0] or 0
pages = c2.execute("PRAGMA page_count").fetchone()[0]
c2.close()
print(json.dumps({
    "ok": True, "cleaned_wals": stale_wals, "raft_max": raft_max,
    "apply_seq": apply_seq, "rows": rows, "page_count": pages,
}))
"""
        out = h.run(
            f"python3 -c {shlex.quote(script)} {shlex.quote(data_dir)} {shlex.quote(h.id)} {'1' if clean_wal else '0'}",
            timeout=1800,
        )
        return json.loads(out)

    results = parallel(check_host, hosts)
    by_id = {h.id: r for h, r in zip(hosts, results)}
    for nid, r in by_id.items():
        if not r["ok"]:
            raise RuntimeError(
                f"Pre-trial hygiene failed on node {nid}: non-empty leftover WAL(s) {r['stale_wals']}. "
                f"Re-run with --clean-wal (or --restore-golden) to avoid running atop a stale crash WAL."
            )
        if r.get("cleaned_wals"):
            print(f"  [hygiene] node {nid}: checkpointed & truncated stale WAL(s) {r['cleaned_wals']}", flush=True)
    sigs = {(r["raft_max"], r["apply_seq"], r["rows"]) for r in results}
    if len(sigs) != 1:
        summary = {nid: (r["raft_max"], r["apply_seq"], r["rows"]) for nid, r in by_id.items()}
        raise RuntimeError(
            f"Pre-trial hygiene failed: cluster nodes disagree before trial start (raft_max, apply_seq, rows): {summary}. "
            f"Use --restore-golden or re-seed for a clean baseline."
        )
    ref = results[0]
    print(f"  [hygiene] clean 3/3 baseline verified: 0 B WALs, raft_max={ref['raft_max']}, apply_seq={ref['apply_seq']}, rows={ref['rows']}", flush=True)
    return ref


def save_golden(hosts, remote_root):
    t0 = time.monotonic()
    print(f"=== Saving golden snapshot {remote_root}/data -> {remote_root}/golden ===", flush=True)
    parallel(
        lambda h: h.run(
            f"rm -rf {shlex.quote(f'{remote_root}/golden')} && cp -a {shlex.quote(f'{remote_root}/data')} {shlex.quote(f'{remote_root}/golden')}",
            timeout=1800,
        ),
        hosts,
    )
    print(f"  Saved golden snapshot across 3 hosts in {time.monotonic() - t0:.1f}s", flush=True)


def restore_golden(hosts, remote_root):
    t0 = time.monotonic()
    print(f"  [hygiene] restoring pristine golden snapshot {remote_root}/golden -> {remote_root}/data...", flush=True)
    parallel(
        lambda h: h.run(
            f"test -d {shlex.quote(f'{remote_root}/golden')} && "
            f"rm -rf {shlex.quote(f'{remote_root}/data')} && "
            f"cp -a {shlex.quote(f'{remote_root}/golden')} {shlex.quote(f'{remote_root}/data')}",
            timeout=1800,
        ),
        hosts,
    )
    print(f"  [hygiene] restored golden snapshot in {time.monotonic() - t0:.1f}s", flush=True)


def stop_nodes(hosts, run_dir, procs):
    parallel(lambda h: h.touch(f"{run_dir}/stop"), hosts)
    outputs = {}
    for h in hosts:
        p = procs[h.id]
        try:
            out, _ = p.communicate(timeout=600)
        except subprocess.TimeoutExpired:
            try:
                h.run(f"pkill -TERM -f {shlex.quote(f'monsterft-repair-bench node {h.id} {run_dir}')} || true", timeout=15)
            except Exception:
                pass
            try:
                out, _ = p.communicate(timeout=15)
            except subprocess.TimeoutExpired:
                p.terminate()
                out, _ = p.communicate(timeout=10)
        outputs[h.id] = out
    return outputs


def wait_for_ready(hosts, run_dir, target_ids, timeout_s, label="ready"):
    deadline = time.monotonic() + timeout_s
    last_log = time.monotonic()
    while time.monotonic() < deadline:
        results = {}
        for h in hosts:
            if h.id not in target_ids:
                continue
            failed = h.read_json_optional(f"{run_dir}/failed-{h.id}.json")
            if failed:
                raise RuntimeError(f"node {h.id} failed during {label}: {json.dumps(failed, indent=2)}")
            ready = h.read_json_optional(f"{run_dir}/ready-{h.id}.json")
            if ready:
                results[h.id] = ready
        if len(results) == len(target_ids):
            return results
        if time.monotonic() - last_log >= 15:
            print(f"  ... waiting for {label}: ready={sorted(results.keys())}/{sorted(target_ids)}", flush=True)
            last_log = time.monotonic()
        time.sleep(1)
    raise TimeoutError(f"timed out after {timeout_s}s waiting for {label}")


def wait_for_repaired(hosts, run_dir, target_host, timeout_s):
    deadline = time.monotonic() + timeout_s
    last_log = time.monotonic()
    while time.monotonic() < deadline:
        for h in hosts:
            failed = h.read_json_optional(f"{run_dir}/failed-{h.id}.json")
            if failed:
                raise RuntimeError(f"node {h.id} failed during live repair: {json.dumps(failed, indent=2)}")
        rep = target_host.read_json_optional(f"{run_dir}/repaired-{target_host.id}.json")
        if rep:
            return rep
        if time.monotonic() - last_log >= 15:
            print(f"  ... waiting for live repair on node {target_host.id} ({int(deadline - time.monotonic())}s left)", flush=True)
            last_log = time.monotonic()
        time.sleep(1)
    raise TimeoutError(f"timed out after {timeout_s}s waiting for live repair on node {target_host.id}")


def wait_for_ping(hosts, run_dir, timeout_s=300):
    parallel(lambda h: h.touch(f"{run_dir}/ping"), hosts)
    deadline = time.monotonic() + timeout_s
    done = None
    while time.monotonic() < deadline:
        for h in hosts:
            d = h.read_json_optional(f"{run_dir}/ping-done.json")
            if d:
                done = d
                break
        if done:
            break
        time.sleep(0.5)
    if not done:
        raise TimeoutError("timed out waiting for post-repair PING")
    target_seq = done["cmd_seq"]
    parallel(lambda h: h.write_json(f"{run_dir}/wait-sync.json", {"cmd_seq": target_seq}), hosts)
    last_log = time.monotonic()
    synced = {}
    while time.monotonic() < deadline:
        for h in hosts:
            if h.id in synced:
                continue
            s = h.read_json_optional(f"{run_dir}/synced-{h.id}.json")
            if s:
                synced[h.id] = s
        if len(synced) == len(hosts):
            done["synced"] = synced
            return done
        if time.monotonic() - last_log >= 15:
            print(f"  ... waiting for all nodes to apply seq {target_seq}: synced={sorted(synced.keys())}/3", flush=True)
            last_log = time.monotonic()
        time.sleep(0.5)
    raise TimeoutError(f"timed out waiting for all nodes to apply seq {target_seq} (synced={sorted(synced.keys())})")


def collect_telemetry(hosts, run_dir):
    out = {}
    for h in hosts:
        out[h.id] = {
            "telemetry": h.read_json_optional(f"{run_dir}/telemetry-{h.id}.json"),
            "workload": h.read_json_optional(f"{run_dir}/workload-{h.id}.json"),
        }
    return out


def verify_cluster_agreement(hosts, data_dir):
    inspections = parallel(
        lambda h: json.loads(h.run(f"{shlex.quote(h.binary)} inspect {shlex.quote(f'{data_dir}/{h.id}')}")),
        hosts,
    )
    by_id = {h.id: ins for h, ins in zip(hosts, inspections)}
    ref = inspections[0]
    for h, ins in zip(hosts[1:], inspections[1:]):
        for k in ("rows", "tag_sum", "counter"):
            if ins[k] != ref[k]:
                raise RuntimeError(f"DB2 mismatch on node {h.id} ({k}): {ins[k]} != {ref[k]}")
    return by_id


def summarize_repair(name, target_id, collected, inspect_by_id):
    t = collected[target_id]["telemetry"]
    donor_wals = [
        collected[nid]["telemetry"]["donor_wal_peak_bytes"]
        for nid in collected
        if nid != target_id and collected[nid]["telemetry"]
    ]
    peak_wal_mib = max(donor_wals, default=0) / (1024 * 1024)
    total_s = (t["total_repair_ms"] or 0.0) / 1000.0
    inv_s = (t["inventory_and_pin_ms"] or 0.0) / 1000.0
    db1_s = (t["db1_dur_ms"] or 0.0) / 1000.0
    db2_s = (t["db2_dur_ms"] or 0.0) / 1000.0
    fin_s = (t["finalize_and_reopen_ms"] or 0.0) / 1000.0
    db2_mib = t["db2_bytes"] / (1024 * 1024)
    rate_mbs = db2_mib / db2_s if db2_s > 0 else 0.0
    print(f"\n=== SUMMARY: {name} (target=node {target_id}) ===", flush=True)
    print(f"  Total repair wall time : {total_s:8.2f} s ({total_s/60.0:.2f} min; default repair.timeout=60.00 min)", flush=True)
    print(f"  Inventory + repair_begin: {inv_s:8.2f} s", flush=True)
    print(f"  DB1 transfer           : {db1_s:8.2f} s ({t['db1_bytes']/1024/1024:.2f} MiB, rpcs={t['db1_rpc']['count']})", flush=True)
    print(f"  DB2 transfer           : {db2_s:8.2f} s ({db2_mib:.1f} MiB, {t['db2_distinct_groups']} distinct / {t['db2_groups_requested']} reqs, {rate_mbs:.1f} MiB/s)", flush=True)
    if t["db2_rpc"]["count"] > 0:
        r = t["db2_rpc"]
        w = t["db2_write"]
        print(f"    DB2 RPC RTT (ms)     : mean={r['mean_ms']:.2f} p50={r['p50_ms']:.2f} p95={r['p95_ms']:.2f} p99={r['p99_ms']:.2f} max={r['max_ms']:.2f}", flush=True)
        if w["count"] > 0:
            print(f"    DB2 target write (ms): mean={w['mean_ms']:.2f} p50={w['p50_ms']:.2f} p95={w['p95_ms']:.2f} p99={w['p99_ms']:.2f} max={w['max_ms']:.2f}", flush=True)
    print(f"  Finalize + reopen      : {fin_s:8.2f} s (2nd inventory + db1_digest + open)", flush=True)
    print(f"  Peak donor db2-wal     : {peak_wal_mib:8.1f} MiB", flush=True)
    print(f"  Cancels / Warnings / Errs: cancels={t['repair_cancel_count']}, warns={len(t['warnings'])}, errs={len(t['errors'])}", flush=True)
    for nid, bundle in collected.items():
        if bundle["workload"]:
            w = bundle["workload"]
            lat = w["batch_latency"]
            print(f"  Live workload (node {nid}): {w['commands_per_sec']:,.0f} CMD/s, batches={w['completed_batches']}, failed={w['failed_batches']}, p50={lat['p50_ms']:.2f}ms p95={lat['p95_ms']:.2f}ms p99={lat['p99_ms']:.2f}ms max={lat['max_ms']:.2f}ms", flush=True)
    ref = inspect_by_id[target_id]
    print(f"  Post-repair verified   : rows={ref['rows']} tag_sum={ref['tag_sum']} counter={ref['counter']} db2={ref['db2_bytes']/1024/1024/1024:.2f} GiB", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--hosts", required=True, help="comma-separated public IPs (3)")
    p.add_argument("--private-hosts", required=True, help="comma-separated private IPs (3)")
    p.add_argument("--user", default="ec2-user")
    p.add_argument("--identity", required=True, type=Path)
    p.add_argument("--binary", required=True)
    p.add_argument("--remote-root", required=True, help="e.g. /mnt/monsterft/repair-bench/10g")
    p.add_argument("--artifacts", required=True, type=Path)
    p.add_argument("--size-mib", type=int, required=True, help="target DB2 size in MiB (e.g. 10240 or 102400)")
    p.add_argument("--trials", nargs="+", default=["idle-partial", "idle-full"],
                   choices=["idle-partial", "idle-full", "active-localized", "active-uniform",
                            "active-localized-full", "active-uniform-full"])
    p.add_argument("--base-port", type=int, default=44000)
    p.add_argument("--repair-timeout-ms", type=int, default=7_200_000,
                   help="generous bench ceiling (ms, default 2h) so overruns vs 30m library default still finish and report")
    p.add_argument("--append-timeout-ms", type=int, default=None)
    p.add_argument("--skip-seed", action="store_true", help="reuse existing seeded data_dir")
    p.add_argument("--clean-wal", action="store_true",
                   help="checkpoint and truncate any leftover non-empty WALs before starting a trial instead of aborting")
    p.add_argument("--save-golden", action="store_true",
                   help="save a pristine copy of data/ to golden/ after seeding (or after hygiene check with --skip-seed)")
    p.add_argument("--restore-golden", action="store_true",
                   help="restore pristine golden/ -> data/ before each trial so DB1 log & DB2 start identical every run")
    p.add_argument("--target-batches-per-sec", type=int, default=100)
    p.add_argument("--batch-size", type=int, default=100)
    args = p.parse_args()

    pub = args.hosts.split(",")
    priv = args.private_hosts.split(",")
    assert len(pub) == 3 and len(priv) == 3
    hosts = [Host(str(i + 1), pub[i], priv[i], args.user, args.identity, args.binary) for i in range(3)]
    data_dir = f"{args.remote_root}/data"
    args.artifacts.mkdir(parents=True, exist_ok=True)
    all_results = {"size_mib": args.size_mib, "trials": {}}

    def save_all():
        (args.artifacts / "summary.json").write_text(json.dumps(all_results, indent=2) + "\n")

    if not args.skip_seed:
        print(f"=== Step 0: Clean cluster init (first_ever=true) in {data_dir} ===", flush=True)
        parallel(lambda h: h.run(f"rm -rf {shlex.quote(args.remote_root)} && mkdir -p {shlex.quote(data_dir)}"), hosts)
        init_run = f"{args.remote_root}/run-init"
        cfg = dict(
            data_dir=data_dir, run_dir=init_run, base_port=args.base_port,
            hosts=priv, first_ever=True, workload="none", ipc_poll_us=60,
        )
        procs = start_nodes(hosts, init_run, cfg)
        try:
            wait_for_ready(hosts, init_run, {"1", "2", "3"}, 60, "initial boot")
            wait_for_ping(hosts, init_run, 30)
        finally:
            stop_nodes(hosts, init_run, procs)

        print(f"=== Step 1: Parallel seed DB2 to {args.size_mib} MiB across all 3 hosts ===", flush=True)
        t_seed = time.monotonic()
        seed_outs = parallel(
            lambda h: json.loads(h.run(
                f"{shlex.quote(h.binary)} seed {shlex.quote(f'{data_dir}/{h.id}2')} {args.size_mib}",
                timeout=1800,
            )),
            hosts,
        )
        print(f"  Seeded in {time.monotonic() - t_seed:.1f}s: rows={seed_outs[0]['rows']}, pages={seed_outs[0]['page_count']}, groups={seed_outs[0]['groups_1024']}", flush=True)
        assert len({(s["rows"], s["page_count"], s["bytes"]) for s in seed_outs}) == 1, seed_outs
        all_results["seed"] = seed_outs[0]
        save_all()
        if args.save_golden:
            save_golden(hosts, args.remote_root)
        num_rows = seed_outs[0]["rows"]
        num_groups = seed_outs[0]["groups_1024"]
    else:
        if args.restore_golden:
            restore_golden(hosts, args.remote_root)
        ref = ensure_clean_cluster(hosts, data_dir, clean_wal=args.clean_wal)
        if args.save_golden:
            save_golden(hosts, args.remote_root)
        num_rows = ref["rows"]
        num_groups = (ref["page_count"] + 1023) // 1024
        print(f"=== Reusing existing seeded DB2: rows={num_rows}, groups={num_groups} ===", flush=True)

    for idx, trial_name in enumerate(args.trials):
        print(f"\n================ TRIAL: {trial_name} ({args.size_mib} MiB) ================", flush=True)
        if args.restore_golden and (idx > 0 or not args.skip_seed):
            restore_golden(hosts, args.remote_root)
        ref = ensure_clean_cluster(hosts, data_dir, clean_wal=args.clean_wal)
        num_rows = ref["rows"]
        num_groups = (ref["page_count"] + 1023) // 1024
        run_dir = f"{args.remote_root}/run-{trial_name}"
        port = args.base_port + 20 * (idx + 1)
        repair_timeout = args.repair_timeout_ms
        wait_limit_s = (repair_timeout // 1000 if repair_timeout else 1800) + 300

        if trial_name in ("idle-partial", "idle-full"):
            target_host = hosts[2]  # node 3
            if trial_name == "idle-partial":
                corrupt_group = max(1, num_groups // 2)
                c_out = json.loads(target_host.run(
                    f"{shlex.quote(target_host.binary)} corrupt {shlex.quote(f'{data_dir}/{target_host.id}')} {corrupt_group}"
                ))
                print(f"  Corrupted node 3 group {corrupt_group}: {c_out}", flush=True)
            else:
                w_out = json.loads(target_host.run(
                    f"{shlex.quote(target_host.binary)} wipe {shlex.quote(f'{data_dir}/{target_host.id}')}"
                ))
                print(f"  Wiped node 3 (blank disk): {w_out}", flush=True)

            cfg = dict(
                data_dir=data_dir, run_dir=run_dir, base_port=port,
                hosts=priv, first_ever=False, workload="none",
                repair_timeout_ms=repair_timeout, append_timeout_ms=args.append_timeout_ms,
                ipc_poll_us=60, expect_repair=False,
            )
            procs = start_nodes(hosts, run_dir, cfg)
            try:
                wait_for_ready(hosts, run_dir, {"1", "2"}, 600, "healthy donors")
                print("  Donors 1 & 2 ready; waiting for node 3 online repair...", flush=True)
                wait_for_ready(hosts, run_dir, {"3"}, wait_limit_s, f"node 3 {trial_name}")
                wait_for_ping(hosts, run_dir, 1200)
            finally:
                logs = stop_nodes(hosts, run_dir, procs)
            for nid, txt in logs.items():
                (args.artifacts / f"{trial_name}-node{nid}.log").write_text(txt)
            collected = collect_telemetry(hosts, run_dir)
            inspected = verify_cluster_agreement(hosts, data_dir)
            summarize_repair(trial_name, "3", collected, inspected)
            all_results["trials"][trial_name] = {
                "target": "3", "collected": collected, "inspected": inspected,
            }
            save_all()
        elif trial_name in ("active-localized-full", "active-uniform-full"):
            mode = "localized" if trial_name == "active-localized-full" else "uniform"
            target_host = hosts[2]  # node 3 blank-disk replacement under live load
            w_out = json.loads(target_host.run(
                f"{shlex.quote(target_host.binary)} wipe {shlex.quote(f'{data_dir}/{target_host.id}')}"
            ))
            print(f"  Wiped node 3 (blank disk): {w_out}", flush=True)
            cfg = dict(
                data_dir=data_dir, run_dir=run_dir, base_port=port,
                hosts=priv, first_ever=False, workload=mode,
                target_batches_per_sec=args.target_batches_per_sec,
                batch_size=args.batch_size, window=4, num_rows=num_rows,
                repair_timeout_ms=repair_timeout,
                append_timeout_ms=args.append_timeout_ms or 10_000,
                ipc_poll_us=60, expect_repair=False,
            )
            def prep(h):
                h.run(f"rm -rf {shlex.quote(run_dir)} && mkdir -p {shlex.quote(run_dir)}")
                h.write_json(f"{run_dir}/config.json", cfg)
            parallel(prep, hosts)
            procs = {h.id: start_node(h, run_dir, cfg) for h in hosts[:2]}
            try:
                ready = wait_for_ready(hosts[:2], run_dir, {"1", "2"}, 600, "healthy donors")
                leader_id = ready["1"]["leader"]
                print(f"  Donors 1 & 2 ready (leader={leader_id}); starting {mode} load ({args.target_batches_per_sec}x{args.batch_size} CMD/s), will boot blank-disk node 3 after 5s...", flush=True)
                parallel(lambda h: h.write_json(f"{run_dir}/go.json", {"leader": leader_id}), hosts[:2])
                time.sleep(5)
                print("  Booting blank-disk node 3 for full online rebuild under live load...", flush=True)
                procs["3"] = start_node(target_host, run_dir, cfg)
                wait_for_ready(hosts, run_dir, {"3"}, wait_limit_s, f"node 3 {trial_name}")
                print("  Node 3 finished full blank-disk online repair under live load! Stopping load and waiting for catch-up...", flush=True)
                parallel(lambda h: h.touch(f"{run_dir}/stop-load"), hosts)
                time.sleep(3)
                ping_info = wait_for_ping(hosts, run_dir, 1200)
                print(f"  All 3 nodes caught up and synced through seq {ping_info['cmd_seq']}!", flush=True)
            finally:
                logs = stop_nodes([h for h in hosts if h.id in procs], run_dir, procs)
            for nid, txt in logs.items():
                (args.artifacts / f"{trial_name}-node{nid}.log").write_text(txt)
            collected = collect_telemetry(hosts, run_dir)
            inspected = verify_cluster_agreement(hosts, data_dir)
            summarize_repair(trial_name, "3", collected, inspected)
            all_results["trials"][trial_name] = {
                "target": "3", "leader": leader_id,
                "collected": collected, "inspected": inspected,
            }
            save_all()
        else:
            mode = "localized" if trial_name == "active-localized" else "uniform"
            cfg = dict(
                data_dir=data_dir, run_dir=run_dir, base_port=port,
                hosts=priv, first_ever=False, workload=mode,
                target_batches_per_sec=args.target_batches_per_sec,
                batch_size=args.batch_size, window=4, num_rows=num_rows,
                repair_timeout_ms=repair_timeout,
                append_timeout_ms=args.append_timeout_ms or 10_000,
                ipc_poll_us=60, expect_repair=True,
            )
            procs = start_nodes(hosts, run_dir, cfg)
            try:
                ready = wait_for_ready(hosts, run_dir, {"1", "2", "3"}, 600, "healthy cluster")
                leader_id = ready["1"]["leader"]
                target_id = "3" if leader_id != "3" else "2"
                target_host = hosts[int(target_id) - 1]
                print(f"  Cluster healthy (leader={leader_id}); starting {mode} load ({args.target_batches_per_sec}x{args.batch_size} CMD/s), will fence follower node {target_id} after 5s...", flush=True)
                parallel(lambda h: h.write_json(f"{run_dir}/go.json", {"leader": leader_id}), hosts)
                time.sleep(5)
                print(f"  Injecting live apply fault on follower node {target_id}!", flush=True)
                target_host.touch(f"{run_dir}/fence-{target_id}")
                wait_for_repaired(hosts, run_dir, target_host, wait_limit_s)
                print(f"  Node {target_id} finished online repair under live load! Stopping load and waiting for catch-up...", flush=True)
                parallel(lambda h: h.touch(f"{run_dir}/stop-load"), hosts)
                time.sleep(3)
                ping_info = wait_for_ping(hosts, run_dir, 1200)
                print(f"  All 3 nodes caught up and synced through seq {ping_info['cmd_seq']}!", flush=True)
            finally:
                logs = stop_nodes(hosts, run_dir, procs)
            for nid, txt in logs.items():
                (args.artifacts / f"{trial_name}-node{nid}.log").write_text(txt)
            collected = collect_telemetry(hosts, run_dir)
            inspected = verify_cluster_agreement(hosts, data_dir)
            summarize_repair(trial_name, target_id, collected, inspected)
            all_results["trials"][trial_name] = {
                "target": target_id, "leader": leader_id,
                "collected": collected, "inspected": inspected,
            }
            save_all()

    print(f"\nALL TRIALS COMPLETE! Results written to {args.artifacts / 'summary.json'}", flush=True)


if __name__ == "__main__":
    main()
