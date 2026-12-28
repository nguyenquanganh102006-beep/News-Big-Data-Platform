# Phase 7.0 — Architecture Contract

Trạng thái thiết kế — Đã duyệt triển khai. Sáu công nghệ do chủ dự án chốt gồm HDFS với 1 NameNode, 3 DataNode và RF3, Python + Polars, Apache Flink, MongoDB, RabbitMQ và DuckDB. RF2 là cấu hình xác nhận cuối Phase 1. RF3 là mục tiêu tích hợp theo yêu cầu hiện tại, hiệu năng toàn stack cần đo ở 7.6. Xem [Phase 1](../benchmark/phase_1_final/report.md), [A2 hiện hành](../a2_baseline_final.md) và [kế hoạch tích hợp](phase7_integration_plan.md).

## 1. Kiến trúc logic

```mermaid
flowchart LR
  WEB[RSS và HTML] --> Crawler
  Crawler --> B[HDFS Bronze]
  B --> Relay --> Q[RabbitMQ]
  Q --> F[Flink]
  F --> S[HDFS Silver]
  B --> P[Python và Polars]
  S --> P
  F --> G[MongoDB Gold]
  P --> G
  G --> Pub[HDFS Gold snapshot và manifest]
  G --> C[ChangeSet]
  C --> D[DuckDB]
  G --> SA[Serving API]
  D --> AA[Analytics API]
  SA --> UI[Dashboard]
  AA --> UI
  F -. metrics .-> O[Logging và monitoring]
  P -. metrics .-> O
  Q -. backlog .-> O
  C -. lag .-> O
```

## 2. Triển khai vật lý đề xuất

```mermaid
flowchart TB
  subgraph Host[Máy cá nhân 16 logical CPU và 16 GB RAM]
    subgraph Network[Docker network riêng]
      N[NameNode] --- D1[DataNode 1 và volume]
      N --- D2[DataNode 2 và volume]
      N --- D3[DataNode 3 và volume]
      R[RabbitMQ và volume] --> T[TaskManager]
      J[JobManager] -. điều phối .-> T
      T --> H[HDFS checkpoints]
      H --> N
      M[MongoDB replica set một node và volume] --> K[DuckDB writer và volume]
      K --> A[API]
      C[Crawler] --> N
      P[Batch worker theo lịch] --> N
      P --> M
      T --> M
    end
    A --> U[Dashboard]
    Network -. logs và metrics .-> O[Thu thập cục bộ]
  end
```

Replica set một node phục vụ transaction và thay đổi có revision. Mất cả máy là failure domain chung. Chỉ mở cổng cần thiết cho dashboard và phát triển. Chốt loại queue và connector ở 7.1–7.2. Xem [kế hoạch tài nguyên](phase7_0_resource_plan.md).

## 3. Streaming

```mermaid
flowchart LR
  B[Manifest Bronze đã commit] --> R[Relay có publisher confirm]
  R --> Q[RabbitMQ]
  Q --> F[Flink và checkpoint]
  F --> N[Chuẩn hóa và xử lý bài theo V2]
  N --> S[Silver và dấu vết nguồn]
  N --> L[Matching nhẹ 4h hoặc review]
  L --> M[MongoDB commit idempotent]
  M -. xác nhận với checkpoint đã hoàn tất .-> Q
  F -. lỗi vĩnh viễn .-> DLQ[DLQ]
```

## 4. Batch

```mermaid
flowchart LR
  T[Lịch 24h hoặc backfill đã yêu cầu] -. kích hoạt .-> Cut[Chốt manifest và revision R]
  B[Bronze đã publish] --> Cut
  S[Silver đã publish] --> Cut
  Cut --> P[Chuẩn bị và đối soát 72h bằng Python và Polars]
  P --> L1[L1 khử trùng nội dung]
  L1 --> L2[L2 matching chuyên sâu]
  L2 --> C[Kiểm tra revision và commit]
  C --> M[MongoDB Gold và ChangeSet]
  C -. revision đã đổi .-> R[Đọc lại vùng ảnh hưởng rồi tính lại]
  R --> P
```

## 5. Incremental Medallion

```mermaid
flowchart LR
  B[Bronze raw HDFS] --> S[Silver article HDFS]
  S --> G[Gold canonical MongoDB]
  G --> H[Gold snapshot HDFS theo revision]
  G --> D[DuckDB projection]
  S -. raw identity và trace .-> B
  G -. bài nguồn và revision .-> S
```

## 6. MongoDB đến DuckDB

```mermaid
flowchart LR
  M[MongoDB revision R] --> I[Snapshot nhất quán R]
  M --> O[Outbox ChangeSet R+1 trở đi]
  I --> W[DuckDB single writer]
  O --> X[Kiểm tra revision liền mạch]
  X --> W
  W --> T[Transaction dữ liệu và checkpoint]
  T --> A[Analytics API đọc revision đã commit]
  X -. gap hoặc hết retention .-> I
```

## 7. Lỗi và khôi phục

```mermaid
flowchart LR
  F[Lỗi trước commit] --> C[Checkpoint và manifest gần nhất]
  C --> R[Replay message hoặc partition]
  R --> D[So khóa idempotent và revision]
  E[Lỗi sau commit và trước ACK] --> R
  D --> S[Tiếp tục hoặc xác nhận commit cũ]
  D -. xung đột .-> X[Đọc lại và đối soát]
  D -. dữ liệu hỏng .-> Q[Quarantine hoặc DLQ]
  X --> D
```

## ADR

| ADR | Quyết định | Hệ quả và kiểm chứng |
|---|---|---|
| 01 | Dùng đúng sáu công nghệ đã chốt | RF3 tốn ba bản sao block. Kiểm tra đồng thời trên máy đích ở 7.5–7.6 |
| 02 | HDFS là nguồn raw và Silver đã publish. MongoDB là nơi commit Gold | Snapshot Gold HDFS và DuckDB dẫn xuất theo revision MongoDB. Khôi phục projection từ snapshot và ChangeSet |
| 03 | Streaming V2 làm matching nhẹ, batch làm L1 và đối soát sâu | Đo tính tương đương trên golden fixtures. Khóa idempotent theo message hoặc observation |
| 04 | MongoDB publish bằng transaction và version fence, cùng outbox | Consumer projection chỉ áp dụng revision liên tục. Xác minh điều kiện replica set ở 7.1 |
| 05 | RabbitMQ giao lại và sink idempotent | Crash test giữa HDFS publish, MongoDB commit, checkpoint và ACK ở 7.2 |

## Quyền sở hữu dữ liệu

| Dữ liệu | Nguồn thẩm quyền | Tác nhân ghi | Tác nhân đọc |
|---|---|---|---|
| Raw article và provenance | HDFS Bronze | Crawler | Relay, streaming, batch, recovery |
| Observation và trạng thái xử lý theo bài | HDFS Silver đã publish | Flink và batch theo namespace riêng | Batch, tracing |
| Canonical article, association, event, alias, tombstone | MongoDB Gold | Writer chung với quyền stream và batch riêng | Serving API, analytics sync |
| Commit revision và ChangeSet | MongoDB cùng transaction Gold | Writer chung | DuckDB, snapshot export, audit |
| Gold snapshot lịch sử | HDFS, dẫn xuất từ MongoDB | Snapshot exporter | Recovery và audit |
| Bảng phân tích | DuckDB projection | Single writer | Analytics API |
| Trạng thái thực thi | Checkpoint Flink và manifest batch riêng theo run | Flink, batch | Recovery |

## Schema compatibility

| Ranh giới | Giữ nguyên | Kiểm tra khi tích hợp |
|---|---|---|
| Bronze → RabbitMQ | ID nguồn, timestamp UTC, provenance | Envelope có version và tham chiếu manifest, kiểm tra thiếu trường hoặc checksum |
| RabbitMQ → Flink → Silver | Định danh và lineage của observation | Kiểm tra nullable, timestamp UTC và replay theo bài |
| Silver → MongoDB | Quy tắc canonical, định danh sự kiện, association và confidence | Round trip trường, kiểu BSON, revision và tombstone |
| MongoDB → DuckDB | Khóa, null, timestamp UTC và revision transaction | Đối chiếu schema AN2, AQ8 và snapshot checksum |
| DuckDB → Analytics API | Hợp đồng AQ0–AQ8 và trạng thái chất lượng | Kiểm thử response và provenance, hiển thị freshness |

## Quyết định mở

- OPEN DECISION — topology và loại queue RabbitMQ, connector checkpoint–ACK, định dạng routing key. Chốt sau smoke test và kiểm thử redelivery.
- OPEN DECISION — ngưỡng lịch lưu Bronze, Silver, Gold snapshot, outbox, DLQ và checkpoint dựa trên dung lượng và yêu cầu replay.
- OPEN DECISION — chính sách ID và alias cụ thể cho split, canonical promotion và khả năng sửa thủ công. Giữ hợp đồng ID hiện tại làm chuẩn.
- OPEN DECISION — phiên bản pin, transaction kích thước lớn, ngưỡng SLO, tải đồng thời và RAM theo profile.
- UNVERIFIED — khả năng vận hành toàn stack, chạy lại từ fault matrix, quyền truy cập và tương thích connector. Đo ở 7.1–7.6.
