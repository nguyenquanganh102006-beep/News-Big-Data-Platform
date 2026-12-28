# Reliability v? consistency

| L?i | H?nh vi d? ki?n | Kh?i ph?c | R?i ro m?t d? li?u | X?c minh ? Phase 7 |
|---|---|---|---|---|
| RabbitMQ redelivery | L?p delivery ID | ??i chi?u kh?a x? l? v? ACK l?i | C? n?u ACK qu? s?m | Ng?t k?t n?i sau commit |
| RabbitMQ restart | Message ?? confirm c?n trong queue durable | Relay ??i chi?u manifest, g?i l?i ph?n ch?a confirm | M?t volume ho?c broker ch?a confirm | D?ng broker tr??c v? sau confirm |
| Flink restart | Kh?i ph?c state t? checkpoint ho?n t?t | Replay ngu?n v? ??i chi?u sink | C? n?u ngu?n h?t retention | Kill TaskManager gi?a b??c ghi |
| Checkpoint th?t b?i | Gi? checkpoint tr??c v? kh?ng ACK tr??c commit | Retry checkpoint v? reload state | Backlog t?ng | L?m HDFS checkpoint t?m m?t quy?n ghi |
| HDFS unavailable | Ng?ng publish v? t?o backpressure | Ph?c h?i NameNode ho?c DataNode, ki?m tra manifest | M?t m?y ho?c volume chung | T?t DataNode v? NameNode ri?ng |
| MongoDB unavailable | Gi? pending ho?c retry h?u h?n | Ki?m tra commit ID sau k?t n?i l?i | ACK s?m n?u connector sai | Ng?t k?t n?i tr??c v? sau transaction |
| Batch crash | Run ch?a publish gi? tr?ng th?i pending | Replay theo partition v? revision | File m? c?i | Kill trong staging v? sau commit |
| DuckDB sync crash | Transaction rollback ho?c checkpoint ?? ti?n | ??c checkpoint trong DB v? replay ChangeSet | Ch?m d? li?u | Kill tr??c v? sau commit |
| Disk full | D?ng ghi v? c?nh b?o, gi? checkpoint tr??c | Gi?i ph?ng dung l??ng c? ki?m so?t v? retry | C? n?u retention x?a ngu?n c?n replay | Ti?m ENOSPC tr?n volume th? |
| OOM | Worker fail, transaction d? rollback | Gi?m parallelism ho?c d?i batch r?i resume | Backlog, commit kh?ng r? | ?p tr?n RAM sandbox |
| Malformed article | Quarantine k?m provenance | S?a parser r?i replay | B? d? li?u n?u thi?u raw | Fixture n?i dung h?ng |
| Schema mismatch | T? ch?i payload v? l?u l? do | Adapter migration r?i replay | Delay ho?c thi?u tr??ng n?u ?p ki?u | Test version c?, m?i v? kh?ng t??ng th?ch |
| Concurrent update | Revision fence t? ch?i snapshot c? | ??c l?i v?ng ?nh h??ng | Lost update n?u b? fence | Ch?n stream trong l?c batch commit |
| Partial commit | Manifest ho?c transaction ch?a publish b? b? qua | D?n staging, ??i so?t outbox | Cross-store c? th? t?m l?ch | Crash ? t?ng ranh gi?i |
| Duplicate message | Kh?a idempotent gi? m?t k?t qu? logic | ACK l?i sau ki?m tra commit | Tr?ng h?ng n?u kh?a thi?u revision | G?i l?p payload |
| Late arrival | G?n nh?n late v? ??a v?o batch ph? h?p | Replay partition li?n quan | Ngo?i retention c?n backfill | Fixture tr? qua watermark |
| Replay | Ghi nh?n revision ?? ?p d?ng ho?c ?p ph?n thi?u | ??i chi?u checksum v? lineage | Tr?ng ho?c m?t n?u replay sai epoch | Replay c?ng epoch nhi?u l?n |
| Event merge/split | Associations, alias, tombstone v? revision c?ng commit | Replay ChangeSet nguy?n kh?i | Projection c? th? ch?m | AQ8 c?ng b?i ki?m th? split v? merge |

M?c ti?u at-least-once ?p d?ng cho broker sau publisher confirm, khi queue/volume t?n t?i v? d? li?u c?n trong retention. Effectively-once l? k?t qu? nghi?p v? quan s?t ???c khi replay ?i qua kh?a idempotent v? revision fence. Ki?m ch?ng xuy?n sink ? 7.2 v? 7.5. At-most-once x?y ra n?u ACK tr??c commit, l? h?nh vi c?n lo?i b?ng fault test. MongoDB v? DuckDB c? transaction c?c b?. HDFS publish theo manifest. Dashboard ??c revision DuckDB ?? commit v? c? eventual consistency v?i MongoDB. Kho?ng tr? ?o b?ng revision gap v? tu?i commit. T?nh nh?t qu?n end-to-end v? c?c gi?i h?n ph?c h?i tr?n m?y ??ch hi?n UNVERIFIED.

## Risk register

| R?i ro | M?c | Bi?n ph?p | M?c |
|---|---|---|---|
| Connector ACK tr??c khi nhi?u sink s?n s?ng | Cao | Crash test v?i redelivery v? d?u commit | 7.2 |
| Batch ghi ?? stream m?i ho?c merge/split l?m m?t association | Cao | Revision fence, rebase ph?m vi b? s?a, ki?m tra lineage | 7.3 |
| Thi?u RAM khi batch v? stream ch?y ??ng th?i | Cao | Gi?i h?n worker, ?o peak chung, batch admission v? l?ch b? | 7.1, 7.6 |
| RF3 c?ng m?y kh?ng b?o v? l?i host | Cao | Backup ngo?i failure domain, th? kh?i ph?c | 7.5 |
| Projection lag ho?c m?t ChangeSet | Cao | Checkpoint, c?nh b?o gap, rebuild snapshot | 7.4 |
| Sai kh?c version schema ho?c event ID | Cao | Golden fixture v? schema compatibility test | 7.2?7.5 |
| Thi?u n?ng l?c ph?n t?ch do ch?t l??ng ngu?n | V?a | Gi? nh?n PARTIAL v? c?ng b? coverage | 7.4 |
| Th?a file nh? ho?c t?ng disk do RF3 | V?a | Theo d?i compaction, retention v? disk watermark | 7.1, 7.6 |
