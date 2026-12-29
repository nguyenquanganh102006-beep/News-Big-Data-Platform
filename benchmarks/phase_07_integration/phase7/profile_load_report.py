"""Export audited RF2 trials, accepting separate retry roots without merging failed runs."""
import argparse
import gzip
from hashlib import sha256
import json
from pathlib import Path

MODES = ("control", "B3", "B5-1", "B5-4", "B5-8")


def pick(data, fields):
    return {key: data[key] for key in fields.split()}


def read(path):
    return json.loads(path.read_bytes())


def trial(path, context):
    mode = path.name
    s, raw = read(path / "summary.json"), read(path / "raw.json")
    stream = raw["stream"]
    paired = mode != "control"
    if ((path / "failure.json").exists() or raw["status"] != "passed"
            or raw["profile"] != ("C" if paired else "B")
            or raw["fixture_sha256"] != context["fresh_sha256"]
            or raw["before_revision"] != 34 or s["mode"] != mode
            or not (stream["analytics_visible"] == stream["committed"] == raw["fixture_rows"] == 130)
            or s["run_id"] != raw["run_id"] or s["layout"]["replication"] != 2
            or not s["membership_check"]["equal"] or s["oracle"]["outbox_replay"] != "verified"
            or s["oracle"]["revision"] != 164 + paired):
        raise ValueError(f"Invalid or incomplete trial {path}")
    result = pick(s, "run_id initial_sha256 rate latency_ms freshness_ms checkpoint stream_commit_retry_log_count")
    result.update(commit=context["commit"], layout=pick(s["layout"], "replication orc_files"),
                  counts=s["oracle"]["counts"], revision=s["oracle"]["revision"],
                  consistency=pick(s["membership_check"], "affected_event_count equal"),
                  outbox_replay=s["oracle"]["outbox_replay"],
                  resources=pick(raw["resources"], "memory_bytes cpu_cores backlog_messages"),
                  **pick(raw, "started_at finished_at fixture_rows"))
    samples = {"submission": pick(raw["submission"], "started published"),
               "commits": [dict(pick(row, "revision committed_at"),
                                visible=stream["first_observed_analytics"][mid])
                           for mid, row in stream["commits"].items()],
               "stats": [{"at": item["sampled_at"], "queue": pick(item["queue"], "ready unacked"),
                          "containers": None if "containers_error" in item else
                          [pick(c, "Name CPUPerc MemUsage BlockIO NetIO")
                           for c in item["containers"]]} for item in raw["containers_and_queue"]]}
    result["missing_container_samples"] = sum(row["containers"] is None for row in samples["stats"])
    if len(samples["commits"]) != 130:
        raise ValueError("Missing commit timestamps")
    if paired:
        o = s["overlap"]
        result["overlap"] = pick(o, "started finished commits stream_commits_per_second batch_retries "
                                    "batch_delta_sha256 stream_delta_sha256 gold_to_analytics_ms")
        result["overlap"]["batch"] = pick(o["batch"], "started finished attempts conflicts seconds revision")
        for side in ("batch", "stream"):
            if not o[side + "_membership"]:
                raise ValueError("Missing event changes during overlap")
            result["overlap"][side + "_changes"] = len(o[side + "_membership"])
    if mode.startswith("B5"):
        d = s["dashboard"]
        result["dashboard"] = pick(d, "clients seconds completed qps errors error_rate latency_ms gap "
                                      "stale_reads stale_rate queries")
        requests = []
        for line in (path / "queries.jsonl").read_bytes().splitlines():
            r = json.loads(line)
            if r["start"] >= o["started"] and r["end"] <= o["finished"]:
                requests.append(dict(pick(r, "client query head_before start end"),
                                     **({"failed": True} if "error" in r else pick(r, "ms revision gap"))))
        if (d["clients"] != int(mode.split("-")[1]) or len(requests) != d["completed"] + d["errors"]
                or sum("failed" in r for r in requests) != d["errors"]):
            raise ValueError("Dashboard sample mismatch")
        samples["queries"] = requests
    return result, samples


def export(roots, output, partial=False):
    runs, evidence, reference = {}, {}, None
    for root in roots:
        context = read(root / "context.json")
        common = pick(context, "image jar_sha256 cutoff base_sha256 fresh_sha256 seed_real fresh_real controlled_per_partition")
        common["config"] = pick(context["config"], "PHASE77_BATCH_SIZE PHASE77_FLUSH_MS PHASE77_WORKERS PHASE7_STREAM_PARALLELISM")
        for mode in MODES:
            path = root / mode
            if not (path / "summary.json").exists():
                continue
            if mode in runs:
                raise ValueError(f"Multiple successful runs for {mode}")
            runs[mode], evidence[mode] = trial(path, context)
            common["initial_sha256"] = runs[mode]["initial_sha256"]
            if reference is not None and reference != common:
                raise ValueError("Cannot compare different configurations or initial states")
            reference = common
    missing = [m for m in MODES if m not in runs]
    if not runs or (missing and not partial):
        raise ValueError(f"Missing successful trials: {missing}")
    report = dict(context=reference, runs=runs, missing=missing)
    if "B3" in runs and "control" in runs:
        report["throughput_drop_pct"] = 100 * (1 - runs["B3"]["rate"] / runs["control"]["rate"])
    output.mkdir(parents=True, exist_ok=True)
    for mode, samples in evidence.items():
        data = gzip.compress(json.dumps(samples, separators=(",", ":")).encode(), mtime=0)
        runs[mode]["samples_sha256"] = sha256(data).hexdigest()
        (output / f"{mode}.json.gz").write_bytes(data)
    (output / "summary.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf8")
    (output / "README.md").write_text(markdown(report), encoding="utf8")
    return report


def markdown(report):
    lines = ["# B3 và B5 trên HDFS RF2", "",
             "Mỗi lượt khởi tạo 32 bài thật và 2 bài kiểm soát, rồi nhận dồn 128 bài thật và 2 bài kiểm soát. "
             "Batch chỉ đối soát 34 bài khởi tạo. Mỗi chế độ có một lượt đạt, chưa đủ để ước lượng biến động giữa các lần chạy.",
             "", "Tốc độ tính từ lúc gửi đến commit Gold cuối. P95 tính từ Bronze đến khi Analytics thấy bài. "
             "CPU và RAM là đỉnh quan sát qua Docker trong lượt đo, có thể bỏ lỡ đỉnh giữa các mẫu.",
             "", "| Chế độ | Bài/s | P95 (s) | CPU (lõi) | RAM (GiB) | Batch (s) | Commit stream khi chạy chung | Mẫu gốc |",
             "|---|---:|---:|---:|---:|---:|---:|---|"]
    for mode in MODES:
        r = report["runs"].get(mode)
        if not r:
            continue
        o, stats = r.get("overlap"), r["resources"]
        batch = f"{o['batch']['seconds']:.2f} | {o['commits']}" if o else "— | —"
        lines.append(f"| {mode} | {r['rate']:.2f} | {r['latency_ms']['p95']/1000:.2f} | "
                     f"{stats['cpu_cores']['max']:.2f} | {stats['memory_bytes']['max']/2**30:.2f} | "
                     f"{batch} | [JSON]({mode}.json.gz) |")
    if "throughput_drop_pct" in report:
        lines += ["", f"So với streaming riêng, tốc độ ghi khi chạy thêm batch thay đổi "
                      f"{-report['throughput_drop_pct']:+.2f}% trên toàn đợt."]
    dashboards = [report["runs"][m]["dashboard"] for m in MODES if m.startswith("B5") and m in report["runs"]]
    if dashboards:
        lines += ["", "Chỉ tính truy vấn Q1, Q2, Q3, Q8 bắt đầu và kết thúc trong khoảng batch và stream cùng hoạt động. "
                  "Một lượt đọc bị trễ nếu revision trả về thấp hơn revision Gold ngay trước truy vấn.", "",
                  "| Máy khách | Giây đo | Thành công | Lỗi | QPS | P95 (ms) | Đọc trễ |",
                  "|---:|---:|---:|---:|---:|---:|---:|"]
        for d in dashboards:
            lines.append(f"| {d['clients']} | {d['seconds']:.2f} | {d['completed']} | {d['errors']} | "
                         f"{d['qps']:.2f} | {d['latency_ms']['p95']:.2f} | {d['stale_rate']:.1%} |")
    for mode, run in report["runs"].items():
        if run["missing_container_samples"]:
            lines += ["", f"{mode} thiếu {run['missing_container_samples']} mẫu Docker. "
                      "Mẫu thiếu được lưu là null và không dùng để tính đỉnh CPU/RAM."]
    if report["missing"]:
        lines += ["", "Chưa có kết quả đạt cho " + ", ".join(report["missing"]) + "."]
    lines += ["", "Xem [số liệu và checksum](summary.json). Các tệp nén lưu mốc commit, thời điểm quan sát, "
              "mẫu tài nguyên và truy vấn trong khoảng đo. Đã loại nội dung và mã bài báo."]
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("roots", type=Path, nargs="+")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--partial", action="store_true")
    args = parser.parse_args()
    export(args.roots, args.output, args.partial)
