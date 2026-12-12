#!/usr/bin/env python3
"""Runs the same db_bench-style workloads on LSMDB and RocksDB and prints a
markdown comparison.

Both engines get the same shape: 16-byte keys, 100-byte values, no
compression, 4 MB write buffer, 2 MB target files, 10 MB L1, x10 level
multiplier, L0 triggers 4/8/12, 10-bit bloom filters, 8 MB block cache.
RocksDB runs with level_compaction_dynamic_level_bytes=false to match
classic leveled compaction, and max_background_jobs=2 (one flush + one
compaction; LSMDB uses one thread for both).

Write amplification = (WAL + flush + compaction bytes written) / (key+value
bytes written by the benchmark), measured after flushing the memtable and
waiting for compactions.

Usage: scripts/bench_compare.py --num 1000000 [--rocksdb /usr/bin/db_bench]
       [--dir /tmp/bench] [--out results.md]
Run from the repository root after `cargo build --release`.
"""
import argparse, json, os, re, shutil, subprocess, sys, platform

p = argparse.ArgumentParser()
p.add_argument("--num", type=int, default=1_000_000)
p.add_argument("--rocksdb", default=shutil.which("db_bench") or "db_bench")
p.add_argument("--lsmdb", default="target/release/db_bench")
p.add_argument("--dir", default="/tmp/lsmdb-bench")
p.add_argument("--out", default=None)
p.add_argument("--skip-rocksdb", action="store_true")
args = p.parse_args()

KEY, VAL = 16, 100
BENCHES = ["fillseq", "fillrandom", "overwrite", "readrandom", "readseq", "fillsync"]

def machine():
    cpu = "unknown cpu"
    try:
        for l in open("/proc/cpuinfo"):
            if l.startswith("model name"):
                cpu = l.split(":", 1)[1].strip(); break
    except OSError:
        pass
    mem = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30
    return f"{os.cpu_count()} vCPU {cpu}, {mem:.0f} GB RAM, {platform.system()} {platform.release()}"

# ---------------------------------------------------------------- LSMDB
def run_lsmdb():
    out = {}
    path = os.path.join(args.dir, "lsmdb")
    js = os.path.join(args.dir, "lsmdb.json")
    seq = ["fillseq", "fillrandom", "overwrite", "readrandom", "readseq"]
    cmd = [args.lsmdb, f"--db={path}", f"--num={args.num}", f"--benchmarks={','.join(seq)}", f"--json={js}"]
    print("+", " ".join(cmd), file=sys.stderr)
    subprocess.run(cmd, check=True)
    for r in json.load(open(js)):
        out[r["name"]] = r
    cmd = [args.lsmdb, f"--db={path}", f"--num={args.num}", "--benchmarks=fillsync", f"--json={js}"]
    subprocess.run(cmd, check=True)
    for r in json.load(open(js)):
        out["fillsync"] = r
    return out

# ---------------------------------------------------------------- RocksDB
COMMON = [
    f"--key_size={KEY}", f"--value_size={VAL}", "--compression_type=none",
    "--write_buffer_size=4194304", "--target_file_size_base=2097152",
    "--max_bytes_for_level_base=10485760", "--max_bytes_for_level_multiplier=10",
    "--level0_file_num_compaction_trigger=4", "--level0_slowdown_writes_trigger=8",
    "--level0_stop_writes_trigger=12", "--num_levels=7", "--bloom_bits=10",
    "--cache_size=8388608", "--block_size=4096", "--max_background_jobs=2",
    "--level_compaction_dynamic_level_bytes=false", "--statistics", "--histogram",
    "--threads=1", "--seed=1",
]

def stat(text, name):
    m = re.search(rf"^{re.escape(name)} COUNT : (\d+)", text, re.M)
    return int(m.group(1)) if m else 0

def run_rocks_one(bench, fresh, num, extra=()):
    path = os.path.join(args.dir, "rocksdb")
    if fresh:
        shutil.rmtree(path, ignore_errors=True)
    benches = bench + (",flush,waitforcompaction" if bench.startswith(("fill", "overwrite")) else "")
    cmd = [args.rocksdb, f"--db={path}", f"--num={num}", f"--benchmarks={benches}",
           f"--use_existing_db={0 if fresh else 1}", *COMMON, *extra]
    print("+", " ".join(cmd), file=sys.stderr)
    text = subprocess.run(cmd, check=True, capture_output=True, text=True).stdout
    m = re.search(rf"^{bench}\s*:\s*([\d.]+) micros/op (\d+) ops/sec", text, re.M)
    pct = re.search(r"Percentiles: P50: ([\d.]+) P75: [\d.]+ P99: ([\d.]+) P99.9: ([\d.]+)", text)
    mx = re.search(r"Min: [\d.]+\s+Median: [\d.]+\s+Max: ([\d.]+)", text)
    ops = num
    r = {"name": bench, "ops_per_sec": float(m.group(2)), "p50_us": float(pct.group(1)),
         "p99_us": float(pct.group(2)), "p999_us": float(pct.group(3)),
         "max_us": float(mx.group(1)) if mx else 0.0}
    user = ops * (KEY + VAL)
    wal = stat(text, "rocksdb.wal.bytes")
    flush = stat(text, "rocksdb.flush.write.bytes")
    comp = stat(text, "rocksdb.compact.write.bytes")
    if bench.startswith(("fill", "overwrite")):
        r["write_amp"] = (wal + flush + comp) / user
        r["write_amp_excl_wal"] = (flush + comp) / user
    else:
        reads = max(stat(text, "rocksdb.number.keys.read"), 1)
        r["blocks_read_per_get"] = stat(text, "rocksdb.block.cache.data.miss") / reads
        r["bloom_useful_per_get"] = stat(text, "rocksdb.bloom.filter.useful") / reads
    return r

def run_rocksdb():
    out = {}
    out["fillseq"] = run_rocks_one("fillseq", True, args.num)
    out["fillrandom"] = run_rocks_one("fillrandom", True, args.num)
    out["overwrite"] = run_rocks_one("overwrite", False, args.num)
    out["readrandom"] = run_rocks_one("readrandom", False, args.num)
    out["readseq"] = run_rocks_one("readseq", False, args.num)
    n = max(args.num // 100, 1000)
    r = run_rocks_one("fillrandom", True, n, ["--sync=1"])
    r["name"] = "fillsync"
    out["fillsync"] = r
    return out

os.makedirs(args.dir, exist_ok=True)
lsm = run_lsmdb()
rocks = {} if args.skip_rocksdb else run_rocksdb()

def f(x, fmt="{:,.0f}"):
    return "–" if x is None else fmt.format(x)

lines = [f"Machine: {machine()}. Entries: {args.num:,} ({KEY} B keys, {VAL} B values, no compression).", "",
         "| workload | engine | ops/s | p50 µs | p99 µs | p99.9 µs | write amp (incl. WAL) | write amp (excl. WAL) |",
         "|---|---|---:|---:|---:|---:|---:|---:|"]
for b in BENCHES:
    for eng, res in (("LSMDB", lsm), ("RocksDB 8.9.1", rocks)):
        r = res.get(b) or next((v for k, v in res.items() if k.startswith(b)), None)
        if r is None:
            continue
        wa = r.get("write_amp") if b.startswith(("fill", "over")) else None
        wx = r.get("write_amp_excl_wal") if b.startswith(("fill", "over")) else None
        lines.append(f"| {b} | {eng} | {f(r['ops_per_sec'])} | {f(r['p50_us'], '{:.2f}')} | {f(r['p99_us'], '{:.2f}')} | "
                     f"{f(r['p999_us'], '{:.2f}')} | {f(wa, '{:.2f}')} | {f(wx, '{:.2f}')} |")
text = "\n".join(lines) + "\n"
print(text)
if args.out:
    open(args.out, "w").write(text)
    json.dump({"lsmdb": lsm, "rocksdb": rocks}, open(args.out.replace(".md", ".json"), "w"), indent=1)
