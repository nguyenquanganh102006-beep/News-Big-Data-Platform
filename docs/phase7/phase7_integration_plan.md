# K? ho?ch t?ch h?p Phase 7.1?7.6

??c l??ng theo ng?y c?ng m?t ng??i, s? c?p nh?t sau smoke test tr?n m?y ??ch. Paths d? ki?n th? hi?n ph?m vi thay ??i. M?i phase c?n b?ng ch?ng l?u c?ng commit v? review tr??c khi chuy?n ti?p.

| Phase | M?c ??ch v? c?ng vi?c | V? tr? d? ki?n | ?i?u ki?n nghi?m thu v? b?i ki?m th? | R?i ro | ??c l??ng |
|---|---|---|---|---|---:|
| 7.1 | Compose th?ng nh?t, network ri?ng, config, secret, volume, init v? profile A/B/C | Compose hi?n t?i, c?u h?nh h? t?ng, tests/integration | HDFS ?? 3 DataNode v? block RF3, RabbitMQ durable, MongoDB transaction, Flink job m?u, DuckDB writer v? API health. Smoke tr?n volume ri?ng v? restart gi? state | RAM, pin version, init race | 2?3 |
| 7.2 | Relay Bronze sang RabbitMQ, checkpoint/ACK Flink, ghi Silver, matching nh? V2 v? sink MongoDB | Adapter trong src, Flink job t? benchmark Phase 3, tests/integration | So output v?i V2 tr?n golden fixtures, ki?m tra duplicate, late, DLQ, retry, crash tr??c v? sau commit, checkpoint restore | Connector, skew, cross-sink replay | 4?6 |
| 7.3 | Batch incremental, L1, L2 chuy?n s?u, fence, merge/split v? backfill | Entry point batch A2, c?c module nghi?p v? v? writer chung | Ch?y c? hai lu?ng tr?n c?ng b?i, gi? stream m?i khi batch rebase, merge/split c? lineage, retry partition kh?ng publish d? | Transaction l?n, matching scope | 4?6 |
| 7.4 | Snapshot v? ChangeSet MongoDB sang DuckDB, API, freshness, UI mapping | Adapter AN2 v? synchronization Phase 6, API v? dashboard | AQ8 v? 12 lo?i thay ??i ??t, checksum snapshot, restart v? rebuild, 28 ch?c n?ng gi? nh?n ch?t l??ng | Lag, writer concurrency, schema | 3?5 |
| 7.5 | Golden dataset, E2E, reconciliation, fault injection, recovery, h?i quy | tests/integration, fixtures c? ??nh, b?o c?o nghi?m thu | So k?t qu? v?i A2, ki?m tra manifest v? checkpoint, ch?y to?n b? failure matrix v? l?u RPO/RTO ?o th?t | Drift golden, fault c? host | 3?5 |
| 7.6 | ?o to?n h? th?ng v?i t?i th??ng, backlog v? batch ch?y c?ng stream | B? ?o t?ch h?p v? th? m?c b?o c?o Phase 7 | ?o throughput, latency, CPU/RAM/disk, backlog, dashboard, freshness, consistency v? recovery. C?ng b? config, d? li?u, s? l?p v? c?c l?n l?i | T?i m?y n?n, thi?u disk | 2?4 |

## Integration dependency matrix

| Phase | Ph? thu?c | C? th? chu?n b? song song | ?i?u ki?n chuy?n |
|---|---|---|---|
| 7.1 | Duy?t 7.0 | Golden fixture v? test plan | Smoke to?n stack ??t, c? profile ch?y ???c |
| 7.2 | 7.1 v? thi?t k? message | API read contract | Stream parity, crash v? ACK test ??t |
| 7.3 | 7.1 v? h?p ??ng MongoDB/Gold c?a 7.2 | Audit batch v? test local | Reconciliation stream?batch ??t |
| 7.4 | 7.1 v? outbox contract c?a 7.2?7.3 | Mapping AN2, API fixtures | Projection correctness v? freshness c? b?ng ch?ng |
| 7.5 | 7.2?7.4 | Chu?n b? fault harness | Pass E2E, d? li?u nh?t qu?n sau recovery |
| 7.6 | 7.5 v? ch?t workload | Chu?n b? b?ng v? chart | K?t qu? c? th? t?i l?p, h? th?ng ?? t?i nguy?n ho?c gi?i h?n ???c ghi nh?n |

## Chu?n ?o 7.6

?o t? th?i ?i?m raw publish ??n khi serving v? analytics nh?n th?y revision, ?o tu?i backlog v? th?i gian x? backlog sau l?i. T?ch latency query dashboard v? ?? tr? projection. ?o RSS v? I/O t?ng service c?ng peak to?n stack. So profile B v? C theo c?ng d? li?u v? t?i, ghi ri?ng startup, warm-up, recovery v? th?i gian steady state. SLO ch?nh th?c OPEN DECISION sau smoke v? workload pilot.
