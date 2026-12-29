"""Replay real extracted Silver into an isolated in-memory snapshot, with external pair labels.

Labels are supplied by an annotator, never derived from matcher predictions.
Abstentions on positive pairs count as misses so recall cannot be inflated by
sending difficult reports to review.
"""

import argparse
import hashlib
import json
from dataclasses import asdict
from pathlib import Path

from news_platform.common.local_files import table_paths
from news_platform.config import MatchConfig

from .adapter import json_text
from .cli import add_matching_arguments, matching_config
from .run import load_silver_articles, run_events
from .snapshot import SnapshotRepository


def evaluate(input_dir, output_dir, labels_path=None, config=None):
    input_dir, output_dir = Path(input_dir), Path(output_dir)
    paths = {p.stem: p for p in sorted(table_paths(input_dir, "*"))}
    if not paths:
        paths = {p.parent.name: p for p in sorted(table_paths(input_dir, "*/extracted"))}
    if not paths:
        raise ValueError("No extracted Silver ORC inputs found")
    articles = load_silver_articles(paths)
    keys = {a["article_key"] for a in articles}
    labels = json.loads(Path(labels_path).read_text(encoding="utf-8")) if labels_path else None
    if labels is not None:
        if not isinstance(labels.get("provenance"), str) or not labels["provenance"].strip():
            raise ValueError("Pair labels must identify their annotation provenance")
        seen = set()
        for pair in labels["pairs"]:
            if type(pair["same_event"]) is not bool:
                raise ValueError("same_event must be a boolean")
            if pair["left"] == pair["right"] or not {pair["left"], pair["right"]} <= keys:
                raise ValueError("Pair must reference two different input article keys")
            key = tuple(sorted((pair["left"], pair["right"])))
            if key in seen:
                raise ValueError("Duplicate pair annotation")
            seen.add(key)
    checks = {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in paths.values()}
    # Never overwrite a previously evaluated directory.
    output_dir.mkdir(parents=True, exist_ok=False)
    config = config or MatchConfig()
    repo = SnapshotRepository({})
    first = run_events(paths, repository=repo, export_dir=output_dir / "exports", config=config)
    assignments = {key: row["event_id"] for key, row in repo.links.items()}
    replay = run_events(paths, repository=repo, export_dir=output_dir / "exports", config=config)
    if first["database"] != replay["database"] or assignments != {
        k: row["event_id"] for k, row in repo.links.items()
    }:
        raise AssertionError("Replay changed event assignments or review counts")
    groups = [
        (event_id, sorted(repo.articles[k]["title"] for k in keys), len(keys))
        for event_id, keys in sorted(repo.by_event.items())
        if len(keys) > 1
    ]
    metrics, pairs = None, []
    if labels:
        tp = fp = fn = tn = abstained = 0
        for pair in labels["pairs"]:
            left, right = assignments.get(pair["left"]), assignments.get(pair["right"])
            predicted = left is not None and left == right
            review = left is None or right is None
            actual = pair["same_event"]
            tp += predicted and actual
            fp += predicted and not actual
            fn += not predicted and actual
            tn += not predicted and not actual and not review
            abstained += review
            pairs.append(
                {
                    **pair,
                    "predicted_same_event": predicted,
                    "abstained": review,
                    "left_event": left,
                    "right_event": right,
                }
            )
        metrics = {
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "tn": tn,
            "abstained_pairs": abstained,
            "precision": tp / (tp + fp) if tp + fp else None,
            "recall_including_abstentions": tp / (tp + fn) if tp + fn else None,
            "annotation_provenance": labels["provenance"],
        }
    for path, checksum in checks.items():
        if hashlib.sha256(Path(path).read_bytes()).hexdigest() != checksum:
            raise AssertionError("Input data changed")
    result = {
        "config": asdict(config),
        "input_sha256": checks,
        "first": first,
        "replay": replay,
        "groups": groups,
        "metrics": metrics,
        "pairs": pairs,
    }
    (output_dir / "results.json").write_text(json_text(result) + "\n", encoding="utf-8")
    lines = [
        "# Đánh giá gom sự kiện trên Silver thật",
        "",
        f"Kết quả: `{json_text(first)}`",
        "",
        "Đầu vào giữ nguyên SHA-256; chạy lại giữ nguyên số sự kiện/liên kết/hàng chờ.",
        "",
    ]
    if metrics:
        lines += [
            f"Nguồn nhãn: {labels['provenance']}",
            "",
            f"Đối chiếu cặp: `{json_text(metrics)}`",
            "",
            "Nhãn tạm dùng để phân tích lỗi không thay thế tập kiểm định độc lập đã được người duyệt xác nhận.",
            "",
        ]
    for event, titles, count in groups:
        lines += [f"## {event} — {count} bài", ""] + [f"- {title}" for title in titles] + [""]
    (output_dir / "report.md").write_text("\n".join(lines), encoding="utf-8")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, required=True)
    parser.add_argument(
        "--output-dir", type=Path, required=True, help="New, non-existing evaluation directory"
    )
    parser.add_argument("--labels", type=Path)
    add_matching_arguments(parser)
    args = parser.parse_args()
    result = evaluate(args.input_dir, args.output_dir, args.labels, matching_config(args))
    print(json_text({"first": result["first"], "metrics": result["metrics"]}))


if __name__ == "__main__":
    main()
