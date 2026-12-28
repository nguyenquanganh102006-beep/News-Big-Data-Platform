# Phase 7.0 ? Architecture Contract

Tr?ng th?i thi?t k? ? Ch? ch? d? ?n duy?t. S?u c?ng ngh? do ch? d? ?n ch?t g?m HDFS v?i 1 NameNode, 3 DataNode v? RF3, Python + Polars, Apache Flink, MongoDB, RabbitMQ v? DuckDB. RF2 l? c?u h?nh x?c nh?n cu?i Phase 1. RF3 l? m?c ti?u t?ch h?p theo y?u c?u hi?n t?i, hi?u n?ng to?n stack c?n ?o ? 7.6. Xem [Phase 1](../benchmark/phase_1_final/report.md), [A2 hi?n h?nh](../a2_baseline_final.md) v? [k? ho?ch t?ch h?p](phase7_integration_plan.md).

## 1. Ki?n tr?c logic

```mermaid
flowchart LR
  WEB[RSS v? HTML] --> Crawler
  Crawler --> B[HDFS Bronze]
  B --> Relay --> Q[RabbitMQ]
  Q --> F[Flink]
  F --> S[HDFS Silver]
  B --> P[Python v? Polars]
  S --> P
  F --> G[MongoDB Gold]
  P --> G
  G --> Pub[HDFS Gold snapshot v? manifest]
  G --> C[ChangeSet]
  C --> D[DuckDB]
  G --> SA[Serving API]
  D --> AA[Analytics API]
  SA --> UI[Dashboard]
  AA --> UI
  F -. metrics .-> O[Logging v? monitoring]
  P -. metrics .-> O
  Q -. backlog .-> O
  C -. lag .-> O
```

## 2. Tri?n khai v?t l? ?? xu?t

```mermaid
flowchart TB
  subgraph Host[M?y c? nh?n 16 logical CPU v? 16 GB RAM]
    subgraph Network[Docker network ri?ng]
      N[NameNode] --- D1[DataNode 1 v? volume]
      N --- D2[DataNode 2 v? volume]
      N --- D3[DataNode 3 v? volume]
      R[RabbitMQ v? volume] --> T[TaskManager]
      J[JobManager] -. ?i?u ph?i .-> T
      T --> H[HDFS checkpoints]
      H --> N
      M[MongoDB replica set m?t node v? volume] --> K[DuckDB writer v? volume]
      K --> A[API]
      C[Crawler] --> N
      P[Batch worker theo l?ch] --> N
      P --> M
      T --> M
    end
    A --> U[Dashboard]
    Network -. logs v? metrics .-> O[Thu th?p c?c b?]
  end
```

Replica set m?t node ph?c v? transaction v? thay ??i c? revision. M?t c? m?y l? failure domain chung. Ch? m? c?ng c?n thi?t cho dashboard v? ph?t tri?n. Ch?t lo?i queue v? connector ? 7.1?7.2. Xem [k? ho?ch t?i nguy?n](phase7_0_resource_plan.md).

## 3. Streaming

```mermaid
flowchart LR
  B[Manifest Bronze ?? commit] --> R[Relay c? publisher confirm]
  R --> Q[RabbitMQ]
  Q --> F[Flink v? checkpoint]
  F --> N[Chu?n h?a v? x? l? b?i theo V2]
  N --> S[Silver v? d?u v?t ngu?n]
  N --> L[Matching nh? 4h ho?c review]
  L --> M[MongoDB commit idempotent]
  M -. x?c nh?n v?i checkpoint ?? ho?n t?t .-> Q
  F -. l?i v?nh vi?n .-> DLQ[DLQ]
```

## 4. Batch

```mermaid
flowchart LR
  T[L?ch 24h ho?c backfill ?? y?u c?u] -. k?ch ho?t .-> Cut[Ch?t manifest v? revision R]
  B[Bronze ?? publish] --> Cut
  S[Silver ?? publish] --> Cut
  Cut --> P[Chu?n b? v? ??i so?t 72h b?ng Python v? Polars]
  P --> L1[L1 kh? tr?ng n?i dung]
  L1 --> L2[L2 matching chuy?n s?u]
  L2 --> C[Ki?m tra revision v? commit]
  C --> M[MongoDB Gold v? ChangeSet]
  C -. revision ?? ??i .-> R[??c l?i v?ng ?nh h??ng r?i t?nh l?i]
  R --> P
```

## 5. Incremental Medallion

```mermaid
flowchart LR
  B[Bronze raw HDFS] --> S[Silver article HDFS]
  S --> G[Gold canonical MongoDB]
  G --> H[Gold snapshot HDFS theo revision]
  G --> D[DuckDB projection]
  S -. raw identity v? trace .-> B
  G -. b?i ngu?n v? revision .-> S
```

## 6. MongoDB ??n DuckDB

```mermaid
flowchart LR
  M[MongoDB revision R] --> I[Snapshot nh?t qu?n R]
  M --> O[Outbox ChangeSet R+1 tr? ?i]
  I --> W[DuckDB single writer]
  O --> X[Ki?m tra revision li?n m?ch]
  X --> W
  W --> T[Transaction d? li?u v? checkpoint]
  T --> A[Analytics API ??c revision ?? commit]
  X -. gap ho?c h?t retention .-> I
```

## 7. L?i v? kh?i ph?c

```mermaid
flowchart LR
  F[L?i tr??c commit] --> C[Checkpoint v? manifest g?n nh?t]
  C --> R[Replay message ho?c partition]
  R --> D[So kh?a idempotent v? revision]
  E[L?i sau commit v? tr??c ACK] --> R
  D --> S[Ti?p t?c ho?c x?c nh?n commit c?]
  D -. xung ??t .-> X[??c l?i v? ??i so?t]
  D -. d? li?u h?ng .-> Q[Quarantine ho?c DLQ]
  X --> D
```

## ADR

| ADR | Quy?t ??nh | H? qu? v? ki?m ch?ng |
|---|---|---|
| 01 | D?ng ??ng s?u c?ng ngh? ?? ch?t | RF3 t?n ba b?n sao block. Ki?m tra ??ng th?i tr?n m?y ??ch ? 7.5?7.6 |
| 02 | HDFS l? ngu?n raw v? Silver ?? publish. MongoDB l? n?i commit Gold | Snapshot Gold HDFS v? DuckDB d?n xu?t theo revision MongoDB. Kh?i ph?c projection t? snapshot v? ChangeSet |
| 03 | Streaming V2 l?m matching nh?, batch l?m L1 v? ??i so?t s?u | ?o t?nh t??ng ???ng tr?n golden fixtures. Kh?a idempotent theo message ho?c observation |
| 04 | MongoDB publish b?ng transaction v? version fence, c?ng outbox | Consumer projection ch? ?p d?ng revision li?n t?c. X?c minh ?i?u ki?n replica set ? 7.1 |
| 05 | RabbitMQ giao l?i v? sink idempotent | Crash test gi?a HDFS publish, MongoDB commit, checkpoint v? ACK ? 7.2 |

## Quy?n s? h?u d? li?u

| D? li?u | Ngu?n th?m quy?n | T?c nh?n ghi | T?c nh?n ??c |
|---|---|---|---|
| Raw article v? provenance | HDFS Bronze | Crawler | Relay, streaming, batch, recovery |
| Observation v? tr?ng th?i x? l? theo b?i | HDFS Silver ?? publish | Flink v? batch theo namespace ri?ng | Batch, tracing |
| Canonical article, association, event, alias, tombstone | MongoDB Gold | Writer chung v?i quy?n stream v? batch ri?ng | Serving API, analytics sync |
| Commit revision v? ChangeSet | MongoDB c?ng transaction Gold | Writer chung | DuckDB, snapshot export, audit |
| Gold snapshot l?ch s? | HDFS, d?n xu?t t? MongoDB | Snapshot exporter | Recovery v? audit |
| B?ng ph?n t?ch | DuckDB projection | Single writer | Analytics API |
| Tr?ng th?i th?c thi | Checkpoint Flink v? manifest batch ri?ng theo run | Flink, batch | Recovery |

## Schema compatibility

| Ranh gi?i | Gi? nguy?n | Ki?m tra khi t?ch h?p |
|---|---|---|
| Bronze ? RabbitMQ | ID ngu?n, timestamp UTC, provenance | Envelope c? version v? tham chi?u manifest, ki?m tra thi?u tr??ng ho?c checksum |
| RabbitMQ ? Flink ? Silver | ??nh danh v? lineage c?a observation | Ki?m tra nullable, timestamp UTC v? replay theo b?i |
| Silver ? MongoDB | Quy t?c canonical, ??nh danh s? ki?n, association v? confidence | Round trip tr??ng, ki?u BSON, revision v? tombstone |
| MongoDB ? DuckDB | Kh?a, null, timestamp UTC v? revision transaction | ??i chi?u schema AN2, AQ8 v? snapshot checksum |
| DuckDB ? Analytics API | H?p ??ng AQ0?AQ8 v? tr?ng th?i ch?t l??ng | Ki?m th? response v? provenance, hi?n th? freshness |

## Quy?t ??nh m?

- OPEN DECISION ? topology v? lo?i queue RabbitMQ, connector checkpoint?ACK, ??nh d?ng routing key. Ch?t sau smoke test v? ki?m th? redelivery.
- OPEN DECISION ? ng??ng l?ch l?u Bronze, Silver, Gold snapshot, outbox, DLQ v? checkpoint d?a tr?n dung l??ng v? y?u c?u replay.
- OPEN DECISION ? ch?nh s?ch ID v? alias c? th? cho split, canonical promotion v? kh? n?ng s?a th? c?ng. Gi? h?p ??ng ID hi?n t?i l?m chu?n.
- OPEN DECISION ? phi?n b?n pin, transaction k?ch th??c l?n, ng??ng SLO, t?i ??ng th?i v? RAM theo profile.
- UNVERIFIED ? kh? n?ng v?n h?nh to?n stack, ch?y l?i t? fault matrix, quy?n truy c?p v? t??ng th?ch connector. ?o ? 7.1?7.6.
