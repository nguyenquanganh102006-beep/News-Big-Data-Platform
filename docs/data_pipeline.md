# Từ RSS đến vụ tai nạn

## Thu thập và chuyển tiếp

1. `news_platform.ingestion.collector` đọc nguồn RSS theo chu kỳ mặc định 300 giây. Collector lưu mốc thu thập riêng với ngày xuất bản. Nhiều lần quét có thể gặp cùng một URL.
2. `news_platform.storage.medallion` ghi ORC Snappy lên HDFS, hoàn tất tệp rồi công bố manifest. Bronze được chia theo ngày xuất bản UTC. Nhóm `unknown-date` giữ bài thiếu ngày.
3. `news_platform.streaming.relay` kiểm tra manifest khoảng 5 giây một lần. Các quan sát thuộc `history-v4/` được dành cho nạp lịch sử. Relay gửi từng bài lên hàng đợi bền vững `a2.phase7.articles` và ghi `relay_receipts` sau khi broker xác nhận toàn bộ lượt phát tương ứng.
4. Nếu relay dừng sau khi phát tin nhưng chưa ghi biên nhận, bản ghi có thể được phát lại. Mã tin được tạo từ đường dẫn manifest, SHA-256 và vị trí dòng để có thể nhận diện lần giao lại.

## Streaming

Job Flink đọc tin từ RabbitMQ và gọi `/commit` của worker Python. Worker chuẩn hóa và phân loại, trích xuất thông tin cần để ghép, tái sử dụng kết quả hợp lệ khi dấu vân tay nội dung còn khớp. Worker ghi Silver theo giờ UTC. Bài đủ điều kiện được so với các vụ có mốc thời gian phù hợp trong 4 giờ trước đó. Quyết định có thể là tạo vụ, ghép vào vụ đã biết hoặc đưa vào hàng chờ.

Worker lưu thay đổi vào Gold theo định danh thao tác. Flink xác nhận tin với broker khi checkpoint hoàn thành. Vì vậy, độ trễ xử lý, chu kỳ checkpoint và cửa sổ tìm vụ là ba thông số khác nhau. Nếu có tin không hợp lệ, kiểm tra `quarantine` và hàng đợi `a2.phase7.invalid`.

## Batch

`news_platform.batch.schedule` kiểm tra lịch theo ngày UTC. Với mốc chốt `T`, bộ lập lịch so sánh dấu vân tay dữ liệu và xem các ngày tồn đọng. Nếu dữ liệu không đổi và không có ngày chờ, bộ lập lịch cập nhật trạng thái để bỏ qua công việc thừa. Khi bị gián đoạn, lịch tiếp tục từ mốc ghi trong `batch_schedule`.

| Khoảng thời gian | Vai trò |
| --- | --- |
| `[T − 96 giờ, T − 72 giờ)` | Bổ sung ngữ cảnh 24 giờ để phát hiện bài trùng ở đầu cửa sổ |
| `[T − 72 giờ, T)` | Phạm vi kết quả được đối soát và cập nhật |
| Mỗi 24 giờ | Chu kỳ kiểm tra lịch thông thường |

Ví dụ, với `T = 2026-11-10 00:00 UTC`, batch cập nhật từ ngày 7 đến hết ngày 9 tháng 11 và xem thêm ngày 6 để khử trùng. Dữ liệu đến muộn ngoài cửa sổ có thể làm phát sinh xử lý bù ngày bị ảnh hưởng và tối đa ba ngày tiếp theo.

`news_platform.batch.pipeline` nạp tập đầu vào đã cố định cho lượt chạy rồi thực hiện các bước sau.

1. Chuẩn hóa và lọc bằng Polars. Phân biệt tin tai nạn, tin cần xem xét và tin ngoài phạm vi.
2. Phát hiện nội dung trùng trong nhóm bài tai nạn (L1). Tách bằng chứng trùng khỏi các ứng viên ghép vụ. Hai bài viết khác nhau vẫn có thể mô tả cùng một tai nạn.
3. Tái sử dụng đặc trưng Silver phù hợp phiên bản và nội dung, trích xuất lại khi cần. Ghép theo sự kiện (L2) trong 72 giờ, đối chiếu với Gold hiện tại.
4. Xuất Silver theo ngày UTC. Ghi các thay đổi Gold trong giao dịch có kiểm tra revision. Nếu có xung đột, đọc lại trạng thái trước khi thử lại. Sau khi đối soát thành công, lịch có thể tạo bản gộp để đọc hiệu quả hơn.

## Nạp lịch sử và giả lập

Nạp lịch sử quy mô lớn dùng các công cụ trong [scripts/backfill](../scripts/backfill/), có tiến độ và checkpoint riêng. Tránh mở thêm một tiến trình ghi cùng phạm vi khi đang nạp. [Công cụ mô phỏng](../scripts/simulation/) có thể ghi trực tiếp các collection mô phỏng ở Gold. Với dữ liệu đó, số bản ghi ở Bronze hoặc Silver không nhất thiết khớp với thống kê Merged. Xem [các khóa và nguồn dữ liệu](data_schema.md).
