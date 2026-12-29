# Phase 5 · Benchmark Message Broker

**28/12/2026 · Đã xác minh 552/552 lượt lúc 12:33:46 (UTC+7).** Phiên tổng hợp `msg8` có 6 smoke, 72 pilot, 18 Q0 và 456 lượt chính thức kể cả warm-up. Cả sáu cấu hình đều đạt 76/76. Chưa chọn broker thắng.

Xem [báo cáo và 9 biểu đồ](../phase5/reports/msg8/20261228T053341197434Z/report.md), [6 lượt smoke và 72 lượt pilot](../phase5/reports/msg8/20261228T053341197434Z/smoke_pilot.csv), [lịch sử Q0–Q6](../phase5/reports/msg8/20261228T053341197434Z/attempts.csv) và [bảng tổng hợp](../phase5/reports/msg8/20261228T053341197434Z/summary.csv).

Trong 477 lần chạy Q0–Q6, có 474 lượt đạt. Ba lần thử Redis Durable Q6 backlog_restart đã nhận đủ 100 tin nhưng thiếu bộ đếm I/O sau restart. CSV giữ cả ba lần lỗi để đối chiếu. Chỉ tính lần hợp lệ sau khi đo lại. Các lượt thành công được giữ nguyên giữa các phiên. Mã đo khi chạy là `226e9f2`. Bản sửa bộ đọc cgroup áp dụng cho phiên mới sau thời điểm hoàn thành.

## Ghi chép trước khi chạy

**27/12/2026 · Chưa có kết quả đo broker thật.** Kafka vẫn chạy theo cấu hình A2 hiện tại. Chưa chọn công nghệ thắng.

## Trạng thái

| Hạng mục | Kết quả |
|---|---|
| Kiểm tra kiến trúc | [Đã ghi nhận hợp đồng A2, checkpoint và các điểm khác với benchmark](phase5_broker_design.md) |
| Adapter | Đã viết Kafka, Redpanda dùng chung Kafka API, RabbitMQ Streams và Redis Streams. Chưa xác nhận kết nối tới từng phiên bản Docker |
| Dữ liệu | Đã đối chiếu checksum tập smoke. Pilot, S, M, L chờ máy rảnh để tạo và khóa manifest |
| Runner | Có Q0–Q6, chia hạn mức, pilot, khóa, tiếp tục, kiểm tra kết quả và xuất báo cáo |
| Kiểm thử nhẹ | 28 ca đạt qua Python 3.11 và môi trường dự án. Docker Compose hợp lệ về cú pháp. Chín biểu đồ đã kiểm tra trong thư mục tạm với dữ liệu unit test |
| Broker smoke | 0/6 |
| Pilot | 0/72 |
| Q0 chính thức | 0/18 |
| Q1–Q6 | 0/456, gồm cả lượt khởi động |
| Tích hợp | Chờ lựa chọn engine và broker. Có bộ đối chiếu bằng chứng với oracle A2 |

Tại lần xem tiến độ lúc 21 giờ 43, Phase 3 đang ở 140/265 lượt và Phase 4 chờ bộ điều phối. Tại lần kiểm tra tài nguyên, Windows còn khoảng 1 GiB RAM khả dụng. Không thể đảm bảo benchmark cũ không bị ảnh hưởng. Chưa pull, build, khởi động broker, tạo fixture lớn hay tiêm lỗi. Ngày 28/12 đã bổ sung bộ điều phối tự chuyển từ Phase 4 sang Phase 5. Xem [tiến độ chung](../../shared/reports/benchmark_progress.md) để biết trạng thái mới nhất.

## Dữ liệu đã xác minh

[Manifest smoke](../phase5/fixtures/smoke.json) có 100 khóa riêng biệt từ 6 nguồn trong 0,955 giây thu tin, tổng 194.240 byte JSON thô. Trung bình 1.942,4 byte, P50 1.911, P95 2.831, P99 3.032, lớn nhất 3.077 byte. Đây là một phần của một đợt thu tin. Không dùng để suy ra lưu lượng ngày, phân phối toàn kho hay tốc độ broker.

## Bước tiếp theo

Khi guard xác nhận Phase 3 và 4 hoàn tất, làm theo [hướng dẫn chạy](../phase5/README.md). Kiểm tra API, khả năng khôi phục, giới hạn bộ nhớ Redis, cách ghi bền và số liệu cgroup trên broker thật. Chỉ ước lượng thời gian sau pilot. Xem [ma trận và tiêu chí](phase5_benchmark_methodology.md) trước khi diễn giải các bảng. Phân tích riêng throughput, latency, tài nguyên, độ tin cậy và lợi ích chuyển đổi sau khi có dữ liệu hợp lệ.
