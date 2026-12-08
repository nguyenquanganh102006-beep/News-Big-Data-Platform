"""Summarize accepted repetitions without silently granting missing gates."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import random
import statistics
import sys
import polars as pl

sys.path.insert(0, str(Path(__file__).parent))
from experiment import current
from a2.config import atomic_json


def median_interval(values, seed=20261201):
    if len(values) < 5:
        return None
    rng = random.Random(seed)
    boot = sorted(statistics.median(rng.choices(values, k=len(values))) for _ in range(10000))
    return [boot[249], boot[9749]]


def summarize(experiment):
    directory = current(experiment)
    groups = {}
    for profile in ('cold', 'warm'):
        suite_path = directory/f'suite-W1-{profile}.json'
        if not suite_path.exists():
            continue
        suite = json.loads(suite_path.read_text(encoding='utf-8'))
        trials = []
        for index, job in sorted(suite['jobs'].items(), key=lambda pair: int(pair[0])):
            if not job.get('accepted'):
                continue
            trial = directory/'runs'/job['trial']
            result = json.loads((trial/'result.json').read_text(encoding='utf-8'))
            eligibility = json.loads((trial/'eligibility.json').read_text(encoding='utf-8'))
            assert eligibility['accepted_for_baseline']
            assert result['comparison_protocol_sha256'] == suite['spec']['protocol_sha256']
            visibility = json.loads((trial/'message_visibility.json').read_text(encoding='utf-8'))
            latencies = sorted(row['latency'] for row in visibility)
            latency_by_key = {row['article_key']: row['latency'] for row in visibility}
            classified = pl.read_parquet(trial/'silver/catalog.parquet', columns=['article_key', 'accident_label', 'is_duplicate'])
            label_latencies = {}
            for label in sorted(classified['accident_label'].unique()):
                samples = sorted(latency_by_key[key] for key in classified.filter(
                    (pl.col('accident_label') == label) & ~pl.col('is_duplicate'))['article_key'])
                if samples:
                    label_latencies[label] = {'samples': len(samples), 'p50_s': samples[int((len(samples)-1)*.5)],
                                              'p95_s': samples[int((len(samples)-1)*.95)],
                                              'p99_s': samples[int((len(samples)-1)*.99)]}
            resources = json.loads((trial/'resources.json').read_text(encoding='utf-8'))
            gold_file = trial/'gold_reference_validation.json'
            gold = json.loads(gold_file.read_text(encoding='utf-8')) if gold_file.exists() else None
            parent_cpu_seconds = sum(max(0, b['at']-a['at'])*b['cpu_pct']/100
                                     for a, b in zip(resources, resources[1:]))
            trials.append({'repetition': int(index), 'trial_id': job['trial'],
                           'input_rows': result['input_rows'], 'samples': len(latencies),
                           'p50_s': result['live_latency_p50_s'], 'p95_s': result['live_latency_p95_s'],
                           'p99_s': latencies[int((len(latencies)-1)*.99)],
                           'duration_s': result['duration_s'], 'publications': result['publication_count'],
                           'final_label_retained_article_latencies': label_latencies,
                           'freshness_gate_met': eligibility['freshness_gate_met'],
                           'parent_cpu_seconds_estimate': parent_cpu_seconds,
                           'parent_rss_peak_bytes': max(row['rss_bytes'] for row in resources),
                           'container_memory_observed_peak_bytes': max((row.get('cgroup_memory_current', 0) for row in resources), default=0),
                           'gold_reference_gate': ('passed' if gold['passed'] else 'failed') if gold else 'pending'})
        values = [trial['p95_s'] for trial in trials]
        groups[profile] = {'suite_phase': suite['phase'], 'spec': suite['spec'], 'trials': trials,
                           'valid_repetitions': len(trials),
                           'p95_median_s': statistics.median(values) if values else None,
                           'p95_min_max_s': [min(values), max(values)] if values else None,
                           'p95_median_bootstrap_95pct_interval_s': median_interval(values),
                           'main_repetition_gate_met': len(trials) >= 5,
                           'gold_gate_complete': bool(trials) and all(t['gold_reference_gate']=='passed' for t in trials)}
    report = {'generated_at': datetime.now(timezone.utc).isoformat(), 'groups': groups,
              'winner': None, 'selection_status': 'not_evaluated',
              'limitations': ['W1 historical replay; rate-limited throughput is not maximum processor capacity.',
                             'Cold means first model initialization; OS filesystem/page caches were not forcibly dropped.',
                             'CPU estimate covers parent Python only, not JVM, broker or whole combo.',
                             'Container sampled memory includes children but broker memory is separate and not aggregated here.',
                             'Gold gate is reported independently of earlier Silver/UI eligibility.',
                             'Per-label latency uses final Silver labels and first classified publication; it is not independent NLP ground truth or measured browser refresh.',
                             'No candidate comparison, W2/W3/W5/W6 or recovery result is implied by this report.',
                             'Bootstrap interval from few runs is descriptive; host background contention remains recorded separately.']}
    output = directory/'summaries'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    output.mkdir(parents=True)
    atomic_json(output/'baseline_summary.json', report)
    lines = ['# Baseline A2 — tiến trình đo W1', '',
             'Đây là báo cáo baseline, chưa có quyết định chọn kiến trúc.', '',
             '| Profile | Lượt hợp lệ | Median p95 (s) | Khoảng p95 (s) | Gold reference |',
             '|---|---:|---:|---|---|']
    for profile, group in groups.items():
        median = group['p95_median_s']
        interval = group['p95_min_max_s']
        lines.append(f"| {profile} | {group['valid_repetitions']} | {median:.3f} | {interval} | {'đủ' if group['gold_gate_complete'] else 'chưa đủ'} |" if median is not None else f'| {profile} | 0 | — | — | chưa đủ |')
    lines += ['', 'Chỉ số p95 là thời gian phát bản tin → lần đầu publish kết quả phân loại có thể phục vụ. Không phải thời gian crawl Internet hoặc tải trình duyệt.', '',
              'Mỗi lượt vẫn phải qua đủ gate; số lượt ở bảng chưa chứng minh toàn bộ P0 hoàn thành.', '',
              'Chi tiết cấu hình, từng lượt, khoảng bootstrap và giới hạn đo nằm trong `baseline_summary.json` cùng thư mục.']
    (output/'baseline_summary.md').write_text('\n'.join(lines)+'\n', encoding='utf-8')
    print(json.dumps({'report': str(output), 'groups': {key: value['valid_repetitions'] for key, value in groups.items()}}))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment')
    summarize(parser.parse_args().experiment)
