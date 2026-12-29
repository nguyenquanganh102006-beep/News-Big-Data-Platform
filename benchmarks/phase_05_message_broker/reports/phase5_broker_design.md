# Phase 5 · Thiết kế truyền bài báo tới A2

## 1. Hợp đồng đang vận hành

Đối chiếu mã nguồn tại `bbbcfe5`, [kiến trúc A2](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/a2_live_pipeline.md), [baseline](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/a2_baseline_final.md), [Phase 1](../../phase_01_storage/reports/phase_1_final/report.md), [Phase 2](../../phase_02_batch/reports/phase_2/v2/report.md), [Phase 3 V2](../../phase_03_streaming/phase3/v2/a2/README.md) và [Phase 4](../../phase_04_database/reports/phase4_database_design.md). Phase 5 đo từ lúc bắt đầu gửi dữ liệu đã chuẩn bị đến khi bên nhận xác minh và xác nhận. Không chạy crawler, phân loại, trích xuất, ghép sự kiện, HDFS hay Gold trong khoảng đo này.

```text
RSS → Bronze Parquet → kiểm tra snapshot và phiên bản → Kafka
                    ↖ checkpoint outbox sau ACK           ↓
                                         journal DuckDB → Silver Stream
                                               ↓               ↓
                                    Batch khi tới lịch    Provisional Gold
                                               ↓               ↓
                                        Canonical Gold → Serving → dashboard
```

**Đầu vào.** [Runtime](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/runtime.py) lập lịch thu RSS mỗi 300 giây và quét Bronze mỗi 5 giây theo mặc định. [Crawler](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/crawlers/rss_crawler.py) ghi snapshot Parquet theo tên nguồn và thời điểm Việt Nam. [Producer](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/producer.py) đọc Bronze qua [bronze_snapshots](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/preprocessors/run.py) và `additional_snapshots`. Layout 2 đọc thêm RSS tiếng Anh. Chế độ lịch sử đọc thêm các thư mục năm và tệp nội dung của các nguồn mở rộng. Producer ưu tiên nhóm tệp bổ sung hoặc lịch sử, sau đó sắp theo tên tệp và nguồn. Thứ tự này có thể khác thứ tự từng bản ghi được thu.

**Nội dung.** Lệnh `client.send(topic, value=envelope)` gửi cả hàng bài báo. JSON dùng UTF-8, `ensure_ascii=False`, `default=str`, `allow_nan=False`. Trường `schema_version` bằng 1. `article` mang dữ liệu tin, URL, mô tả, giờ đăng, metadata và nội dung nếu có. `bronze_reference` là đường dẫn tương đối kèm chỉ số hàng bắt đầu ở 0. `bronze_sha256` băm **toàn tệp**. `sent_at` là giờ UTC lúc tạo phong bì. Consumer có thể đọc bài mà không mở lại Parquet.

**Khóa.** Producer vận hành không truyền Kafka key. `ensure_topic` yêu cầu một partition và RF1 khi tạo mới. Consumer gán trực tiếp partition 0. Với topic có sẵn, đoạn khởi tạo bỏ qua lỗi trùng tên, không tự đổi bố cục. [Cấu hình](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/config.py) tạo topic và group theo thế hệ. Khóa nghiệp vụ do [normalize_article](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/streaming/message.py) và [tiện ích URL](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/preprocessors/utils.py) tính lại bằng SHA-256 của nguồn, ký tự xuống dòng và URL chuẩn hóa. URL bỏ fragment và tham số theo dõi đã cấu hình, giữ tham số nghiệp vụ. Tin có cùng tiêu đề ở hai URL vẫn có thể là hai khóa. [Bộ phát Phase 3 V2](../../phase_03_streaming/phase3/v2/a2/admission.py) đã dùng khóa tường minh và thêm trường đo. Phase 5 giữ JSON A2 và dùng khóa nghiệp vụ bên ngoài để định tuyến khi chia shard.

**Khi nào phát.** Snapshot không đổi kích thước và mtime được bỏ qua, nếu thuộc tính thay đổi thì so SHA-256 và kiểm tra lại tệp sau khi đọc. Outbox DuckDB `sent` theo dõi fingerprint tiêu đề và metadata đã chuẩn hóa, hash thân bài và thời gian thu. Bản RSS thiếu thân bài giữ dấu thân bài trước. Bản cũ chỉ bổ sung được nội dung khi đang thiếu. Dữ liệu sai định dạng vẫn có thể tới consumer để cách ly. Đây là so phiên bản theo khóa. So sao chép văn bản L1 thuộc Batch.

**Khi nào gửi thành công.** A2 dùng `acks=all`, tối đa 10 lần thử lại, một yêu cầu đang bay mỗi kết nối, giới hạn yêu cầu 8 MiB. Cứ tối đa 512 future, producer chờ xác nhận từng future với timeout 120 giây. Khi hoàn tất tệp, producer chờ phần còn lại, flush, commit bảng `sent` rồi thay tệp JSON outbox bằng ghi nguyên tử. Dừng sau ACK nhưng trước lưu trạng thái có thể làm bài được phát lại. `acks=all` trên RF1 chỉ có một bản.

**Khi nào nhận thành công.** Consumer tắt auto-commit, chọn `auto_offset_reset=none`, đọc tối đa 512 bản ghi mỗi poll, giới hạn 8 MiB mỗi partition. Khởi động bằng offset đã commit hoặc 0. Nếu journal cũ chưa có fingerprint thông điệp, có đường đọc lại từ 0. [State.ingest](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/state.py) ghi tọa độ topic, partition, offset, SHA-256 bytes và thay đổi bài trong cùng giao dịch. Cùng tọa độ và hash được coi là replay. Cùng tọa độ nhưng khác hash gây lỗi. Cùng bài ở offset mới được so với fingerprint nội dung hiện hành. Snapshot cũ không thay tiêu đề mới, thân bài cũ có thể bổ sung chỗ trống. Bản mới hoặc thay đổi bật hai cờ `stream_dirty` và `batch_dirty`. Bản không đổi, cũ hoặc bị cách ly có trạng thái riêng.

[windows.py](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/windows.py) xóa cờ sau khi ghi thành công từng nhánh. Khi chạy liên tục, `live_tick` khôi phục lần công bố dở nếu cần, nhận tin, materialize Streaming và commit Kafka rồi xét lịch Batch. Khi chạy `drain`, runtime lấy mốc cuối, đọc đến mốc đó rồi materialize và xác nhận. Khi thử lại sau lỗi, consumer có thể seek về `last_ack`. Không có giao dịch toàn cục giữa broker và các tệp DuckDB. A2 cần phát ít nhất một lần, cho phép phát lại, nhận diện giao lặp và giữ thứ tự phiên bản của cùng khóa. Cửa sổ ghép 4 giờ và 72 giờ dùng thời gian đăng, không dùng thời gian ACK.

## 2. Điều kiện tương đương

Không đánh đồng vào buffer, được broker tiếp nhận, được broker xác nhận, đạt chính sách bền vững, được consumer đọc và đã xác nhận xử lý. Chỉ tính throughput gửi ở các thông điệp đã nhận ACK. Đồng hồ phát và nhận phải dùng cùng miền thời gian. Bản ghi benchmark cần ID riêng cho mỗi lần chủ động phát, thứ tự, khóa và checksum nội dung. Một broker giao lại ID cũ là giao lặp. Hai ID khác nhau có cùng payload có thể là đầu vào phát lại có chủ đích.

Các khóa giống nhau phải định tuyến ổn định trong một lượt. Đổi số partition giữa hai cấu hình cần stream và checkpoint riêng. Phân vùng theo bài không tự bảo đảm thứ tự toàn cục giữa các bài cùng vụ. Việc chuyển sang nhiều consumer trong A2 còn cần sửa cơ chế gán partition, kiểm soát thứ tự cập nhật và thử lại checkpoint. Q0 đo giao nhận, không thay bước kiểm chứng tích hợp với engine được chọn sau Phase 3.

## 3. Thiết kế theo broker

| Broker | Đường dữ liệu và xác nhận | Yêu cầu trước khi cân nhắc thay thế |
|---|---|---|
| Kafka | Topic riêng, định tuyến theo khóa, gom lô và nén ở producer. Chờ callback giao thành công, commit offset kế tiếp sau xác minh. | So ảnh hưởng linger, batch, fetch, nén, số partition, bộ nhớ JVM và flush. Đánh giá khác biệt giữa client benchmark và kafka-python đang vận hành. |
| Redpanda | Dùng giao thức Kafka, phân CPU theo shard và giới hạn bộ nhớ riêng. Giữ thông số máy chủ, thông tin phiên bản và kết quả tách biệt. | Kiểm tra tạo topic, ACK, committed offsets, seek sau restart và replay. Cần kiểm chứng API dùng bởi cả A2 và engine Streaming đã chọn. |
| RabbitMQ Streams | Native Stream protocol, publisher confirmation, đọc theo credit, tuyến cố định theo khóa và lưu offset theo từng stream. | Xác minh quy ước điểm tiếp tục sau offset cuối, segment, retention và phục hồi producer. Không dùng classic queue thay stream. |
| Redis Streams | `XADD`, pipeline theo shard, `XREADGROUP`, `XACK` và thu hồi pending bằng `XAUTOCLAIM`. Bảo toàn dữ liệu tới khi hết nhu cầu replay. | So AOF và chính sách fsync, theo dõi RAM và backlog. Cần xử lý các bản pending trước bản mới cùng khóa. [Queue Redis cũ](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/streaming/queue.py) dùng List cùng danh sách đang xử lý, không có đúng ngữ nghĩa Streams. |

Các phép thử một nút phải ghi rõ chính sách lưu bền riêng. Một callback, một commit offset hay xác nhận từ một replica không tự chứng minh dữ liệu đã fsync. Không gộp kết quả có bảo đảm khác nhau. Dừng tiến trình không chứng minh khả năng chịu mất điện hay mất máy. Không có kết luận chọn broker trước khi đủ dữ liệu và kiểm chứng phục hồi.

Trong [Compose](../phase5/docker-compose.yml) và [launcher](../phase5/launch.py), Kafka dùng KRaft RF1 với `flush.messages` tối đa cho baseline và 1 cho durable. Redis bật AOF ở cả hai cấu hình, `everysec` cho baseline và `always` cho durable, tắt eviction. Redpanda RF1 tắt write caching. RabbitMQ bật plugin Stream và lưu volume riêng. Hai broker sau chỉ có một cấu hình durable. Kafka và Redpanda có thời gian lưu 24 giờ. Mốc này phục vụ thử nghiệm ngắn và cần đánh giá lại theo yêu cầu replay khi triển khai. Khả năng replay của Redis còn phụ thuộc dung lượng RAM và chính sách xóa stream.

## 4. Dữ liệu có thể tái lập

[Trình chuẩn bị](../phase5/prepare.py) đọc Parquet trên máy chủ. Không truy cập Kafka hoặc outbox đang chạy. Nó tái tạo JSON thô từ từng dòng trước quy tắc bỏ qua phiên bản của producer. Vì vậy tỷ lệ lặp đo ở đây đại diện cho đầu vào Bronze được chọn. `sent_at` cố định bằng giờ thu thực tế đổi sang UTC để tái tạo checksum. Khi dấu thời gian không ghi múi giờ, dùng giờ Việt Nam. Độ trễ trong lần thử dùng đồng hồ đơn điệu của client. [Lớp vận chuyển](../phase5/delivery.py) thêm ID 8 byte trước JSON, kiểm tra khóa, shard, ID và SHA-256, tách ID trước khi đọc JSON. Số byte payload chỉ tính JSON.

| Tập | Số bản tin | Cách lấy |
|---|---:|---|
| smoke | 100 | Lấy cách đều theo thời gian thu đã sắp xếp từ 6 tệp đầu của lượt RSS ngày 01/12/2026 lúc 16 giờ, theo [kiểm kê](../../phase_00_data_analysis/reports/phase_0_1/crawl_files.csv). |
| pilot | 1.000 | Lượt khác, ngày 28/11/2026 lúc 10 giờ. |
| S, M, L | 10.000, 50.000, 100.000 | Dùng lượt 01/12 có 9.393 dòng, bổ sung tệp lịch sử theo thứ tự SHA-256 của hạt giống 31 và đường dẫn tương đối đến khi đủ. Mỗi tập sắp theo thời điểm thu, rồi mã tham chiếu Bronze trước khi cắt. |

Không giả định các phần lịch sử là tiền tố của nhau. Khoảng cách nhiều ngày giữa RSS và backfill không đại diện lưu lượng thường ngày. Q3 trace chỉ phát 1.000 bản tin đầu của S theo chênh lệch thời điểm thu gốc. Các mức tải khác có lịch phát riêng. Tốc độ thu từng đợt không phải tốc độ xuất bản trên website.

[Manifest smoke](../phase5/fixtures/smoke.json) ghi nhận 81 bản tin từ bốn nguồn Việt Nam và 19 bản tin từ hai nguồn tiếng Anh, trải trong 0,955 giây, 100 khóa khác nhau. JSON trung bình 1.942,4 byte, P50/P95/P99 lần lượt 1.911/2.831/3.032 byte, lớn nhất 3.077 byte. Nén thử toàn chuỗi JSON bằng zlib mức 1 còn 22,19% kích thước gốc. Chỉ số này mô tả dữ liệu, không đại diện nén theo lô của broker. Smoke chưa kiểm chứng được thứ tự nhiều phiên bản cùng khóa.

Chỉ công bố manifest tổng hợp. Mỗi manifest có phân bố số byte và nguồn, tần suất khóa, số bản cùng khóa lặp hoặc thay đổi trường thô, số lượng theo khoảng 5 giây có dữ liệu, checksum tập tệp đầu vào và checksum tệp phát lại. So sánh phiên bản thô xét nguồn, tiêu đề, mô tả, nội dung, liên kết và ngày đăng, không áp dụng làm sạch A2. `data_artifacts/phase5/` giữ tệp nhị phân cục bộ. Mỗi khung gồm độ lệch micro giây, độ dài, khóa, JSON và SHA-256. `verify` đọc đến cuối để kiểm tra cả tệp, kể cả khi phép đo chỉ dùng một phần. Nếu nguồn hay cách tuần tự hóa thay đổi và lệch manifest đã khóa, dừng thay vì ghi đè. Chỉ tạo các tập lớn bằng `python -m phase5.launch prepare --size all` khi Phase 3 và Phase 4 đã hoàn thành.
