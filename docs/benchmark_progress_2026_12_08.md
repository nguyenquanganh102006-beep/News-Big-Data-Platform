# Tiến độ benchmark kiến trúc — cập nhật 08/12/2026

Benchmark đang **tạm dừng theo yêu cầu người dùng**. Các phép đo dưới đây được thực hiện ngày 02/12/2026; cập nhật báo cáo và đưa code lên GitHub không đồng nghĩa chạy lại benchmark. Chưa chọn kiến trúc thắng, chưa chuyển cấu hình luồng chính.

Kế hoạch: [benchmark theo từng vai trò](../plan/benchmark_kien_truc_theo_vai_tro.md). Mã chạy: [benchmark/roles](../benchmark/roles/README.md). Số liệu từng lượt, hash kết quả và bằng chứng kiểm tra: [roles_progress_20261208.json](../benchmark/results/roles_progress_20261208.json).

## Phần đã chạy thật

| Hạng mục | Tiến độ đã xác minh | Phạm vi |
|---|---|---|
| Baseline A2 | Có Kafka thật, nghiệp vụ chung, snapshot riêng | Không dùng benchmark transform rút gọn thay cho NLP |
| Full history | Một lượt Polars với 238.106 đầu vào đã qua hậu kiểm | Đối chứng toàn lịch sử; chưa phải N5 so sánh finalist |
| Backfill 10K/50K | **50 lượt**, đủ bốn hậu kiểm mỗi lượt | 5 processor × 2 kích thước × 5 repetition |
| Streaming đối chiếu mới | **15/40 lượt**, đủ bốn hậu kiểm | 4 processor × cold/warm × N5; chưa hoàn tất |
| Update/replay | 5 processor, 7 tình huống mỗi processor | Update cùng URL, late data, retraction, stale capture, replay, đổi version |
| Crash/restart owner | 5 processor; 4 điểm ngắt và một control mỗi processor | Sau journal, sau Silver, trước publish, sau publish |
| Matching riêng | Đã chạy trên 3.228 đầu vào Silver đóng băng | Cache encoder được dùng chung; không suy tốc độ batch/stream từ tỷ lệ thời gian này |
| Đọc snapshot khi ghi | Đã kiểm 1/5/10 client | Kiểm nhất quán dữ liệu; chưa phải N5 hoặc browser SLA |
| Pressure streaming | Hai diagnostic 10K ở 50/200 tin/giây | Đã qua hậu kiểm; có backlog hiển thị |

Bốn hậu kiểm gồm: đối chứng nghiệp vụ độc lập, serving, UI và Gold; các report có hash được đối chiếu trước khi tính lượt đạt. Kết quả đối chứng chứng minh tương đương với logic đóng băng, không thay thế bộ nhãn NLP độc lập do người kiểm tra.

## Backfill: median thời gian toàn luồng

Đơn vị giây; mỗi ô có 5 lượt hợp lệ. Thời gian gồm setup engine, enqueue, drain và publish riêng; loại phần xuất archive, replay kiểm tra và hậu kiểm khỏi timer chính.

| Processor | 10.000 đầu vào | 50.000 đầu vào |
|---|---:|---:|
| Python/Polars | 121,437 | 560,322 |
| Spark batch | 134,232 | 575,467 |
| Spark Structured Streaming | 134,523 | 579,931 |
| Flink | 136,408 | 584,906 |
| Hadoop MapReduce | 135,563 | 606,239 |

Trong các series backfill đã đo, chưa có phương án thay thế đạt ngưỡng cải thiện 15% so với Polars. Các series có lần ngắt và sửa adapter được ghi lại; bảng này không chứng minh lợi thế nhân quả hay khả năng scale cluster. Cần kết quả streaming, phục hồi và finalist trước quyết định P1.

## Streaming: còn thiếu N5

Workload đối chiếu mới: 1.000 tin/lượt, phát 5 tin/giây, thứ tự processor/cache xen kẽ. Chỉ tính lượt đã qua đủ hậu kiểm; không gộp với baseline cũ hay pressure tests.

| Processor | Cold đã đạt / dự kiến | Warm đã đạt / dự kiến |
|---|---:|---:|
| Polars | 2/5 | 2/5 |
| Spark batch | 2/5 | 2/5 |
| Spark Structured Streaming | 2/5 | 1/5 |
| Flink | 2/5 | 2/5 |
| **Tổng** | **8/20** | **7/20** |

Lượt `live_structured_warm_r2` bị ngắt khi Docker Engine và controller không còn chạy, chưa có kết quả hoàn chỉnh được chấp nhận. Không tính thành công hoặc đưa thời gian 0 vào thống kê. Nguyên nhân ngắt chưa được xác định; không quy thành lỗi engine hoặc lỗi nghiệp vụ. Người dùng sau đó yêu cầu dừng.

Độ trễ đo từ lúc phát tin đến lần đầu xuất hiện trên snapshot phân loại riêng, không gồm crawl RSS, tải thân bài, refresh trình duyệt hoặc SLA production. Báo cáo tách cold/warm và chặn gộp các phiên bản source/JAR khác nhau thành N5.

## Pressure: đúng dữ liệu không đồng nghĩa theo kịp tốc độ phát

| Tốc độ phát danh nghĩa | Tốc độ phát thực tế | p95 first-classified publication | Drain sau tin cuối | Đỉnh tin đã phát chưa hiển thị |
|---|---:|---:|---:|---:|
| 50 tin/s | 50,002 tin/s | 91,097 s | 103,844 s | 2.908 |
| 200 tin/s | 200,008 tin/s | 197,162 s | 211,198 s | 8.331 |

Đây là hai lượt diagnostic hữu hạn, không phải sustainable maximum throughput hay Kafka consumer lag.

## Phần đã có code nhưng chưa chạy dịch vụ thật

- Storm/Kafka Streams: mã Java, bridge Python và lịch smoke/full flow đã chuẩn bị; chưa có kết quả SDK thực để kết luận.
- Pig/YARN: có bài chức năng và build/lifecycle; chưa nghiệm thu chạy thật.
- P2: có Parquet/Avro/ORC, local/HDFS, restart DataNode và Delta probes; unit test hoặc Compose không được tính là benchmark công nghệ thành công. Sqoop và tích hợp P2 còn thiếu.
- P3: có control typed facts DuckDB/PostgreSQL, query concurrency N5 cho SQL, CouchDB, MongoDB, Redis serving và graph Neo4j. Có kiểm NULL, Unicode, giá trị, transaction hoặc generation theo từng backend; các server/probe này vẫn chưa chạy thật trong đợt đã dừng.
- Redis serving có code kiểm AOF và SIGKILL sau ACK; chưa thực hiện nên chưa có bằng chứng persistence. Bài này khác broker Redis ở P4.
- Neo4j là graph control trên canonical query facts, không phải toàn bộ Gold writer. Timing HTTP diagnostic không đại diện Bolt hoặc kết luận hơn SQL.
- Các ứng viên NoSQL/emulator còn lại, P4 broker, P5 query/search/cache và P6 Batch-only/Lambda/Kappa vẫn cần triển khai hoặc kiểm chứng theo plan.

## Công việc còn lại trước khi nghiệm thu

1. Khi người dùng cho chạy tiếp: audit owner/container, bảo toàn attempt bị ngắt và resume phần chưa đạt; không tự khởi động lại vì báo cáo này.
2. Hoàn tất 25 lượt streaming còn thiếu, SDK bổ sung, chọn finalist dựa trên metric đã chốt và chạy full history/integration cần thiết.
3. Thực hiện P2–P6, ghi rõ giữ/thay từng vai trò; giữ baseline nếu kết quả chưa đủ hoặc không vượt ngưỡng.
4. P7: so combo cuối với A2, kiểm tương tác, lỗi/phục hồi và toàn lịch sử + tin mới.
5. P8: canary, kiểm dashboard, chu kỳ theo dõi đại diện và cấu hình rollback trước chuyển luồng chính.

## Giới hạn và dữ liệu

Kiểm tra trước push ngày 08/12/2026: 119 unit test của benchmark và 57 test địa lý, publisher country, bản đồ, tải thân bài, cache identity đều đạt. Đây là kiểm tra code, không phải chạy lại các phép đo hoặc xác nhận các server chưa thử.

Đợt thử chạy trên một máy với container giới hạn tài nguyên. Spark/Flink/Hadoop là các adapter có cầu nối Python; global dedup, journal và matching còn phần tập trung. Không gọi kết quả này là benchmark multi-host, native engine checkpoint, cloud replication hoặc HA.

Bronze/Silver/Gold gốc và pointer dashboard chính được giữ nguyên trong quá trình thử. Dataset, model cache, log và archive dung lượng lớn tiếp tục nằm local trong `data/` và `data_artifacts/`, không đưa lên GitHub. JSON số liệu tổng hợp đi cùng báo cáo chứa ID/hash và metrics, không chứa nội dung bài báo hay đường dẫn máy cá nhân.
