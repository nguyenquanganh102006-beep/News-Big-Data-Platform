# Kiến trúc ứng dụng

Nền tảng theo dõi một vụ tai nạn từ bản tin RSS ban đầu đến lúc nhiều nguồn cùng đưa tin. Đơn vị thu thập là **bài báo**. Đơn vị phân tích là **vụ tai nạn**. Ví dụ, ba báo viết về cùng một vụ có thể tạo ba liên kết tới một sự kiện. Bài chưa xác định được vụ nằm trong hàng chờ duyệt.

## Ranh giới dịch vụ

| Dịch vụ | Đầu vào | Trách nhiệm và đầu ra |
| --- | --- | --- |
| `collector` | RSS | Chụp dữ liệu nguồn, xuất ORC và manifest Bronze trên HDFS |
| `relay` | Manifest Bronze | Phát từng bài lên RabbitMQ và ghi biên nhận chuyển tiếp |
| JobManager và TaskManager | Hàng đợi RabbitMQ | Chạy job Flink, quản lý trạng thái và checkpoint, gọi worker qua HTTP |
| `stream` | Yêu cầu từ Flink | Chuẩn hóa, phân loại, trích xuất và ghép vụ trong 4 giờ. Ghi Silver theo giờ và cập nhật Gold |
| `schedule` và `batch` | Bronze, dấu vết Silver và trạng thái Gold | Đối soát theo cửa sổ 72 giờ, ghi Silver theo ngày và cập nhật Gold |
| `analytics` | MongoDB và metadata HDFS cho thống kê crawl | Cung cấp thống kê và tìm kiếm cho dashboard |
| `serving` | MongoDB | Tra cứu sự kiện, bài thành viên, nguồn gốc và hồ sơ cần duyệt |
| `dashboard` | Analytics API | Hiển thị Streamlit tại cổng máy chủ 18501 |

Xem [sơ đồ tổng thể](../README.md#kiến-trúc-hiện-tại) và [luồng xử lý](data_pipeline.md). Cấu hình triển khai nằm ở [Compose](../docker-compose.yml). Tên hàng đợi, biến môi trường, lớp Java, đường dẫn và khóa trạng thái còn mang tên phiên bản cũ để tương thích với dữ liệu đã có.

## Trạng thái và tính nhất quán

- **HDFS** giữ bằng chứng Bronze, kết quả Silver và checkpoint Flink. Một NameNode quản lý namespace. Ba DataNode lưu block với RF2. HDFS dùng WebHDFS, có thử lại và loại trừ DataNode lỗi. Mất cả máy chủ vẫn có thể làm mất tất cả bản sao.
- **RabbitMQ** lưu tin đang chờ xử lý. Publisher confirm và việc xác nhận sau checkpoint cho phép giao lại khi gặp lỗi. Một bài có thể đến worker nhiều lần.
- **MongoDB** dùng replica set `a2` một thành viên để hỗ trợ giao dịch. Các lần cập nhật kiểm tra revision hiện hành và định danh thao tác. Khi có ghi cạnh tranh, worker phải tính lại trên trạng thái mới. Cấu hình này chưa có dự phòng máy chủ MongoDB.
- **Hai luồng ghi chung Gold**. Batch có thể điều chỉnh kết quả của streaming. Phép đếm vụ dùng sự kiện tại một phiên bản dữ liệu. Tệp Silver đã xuất có thể tồn tại trước khi giao dịch Gold hoàn tất. Kiểm tra biên nhận và revision khi xác định một lần xử lý đã thành công.

## Đọc và báo cáo

Analytics truy vấn MongoDB trực tiếp qua PyMongo. Một yêu cầu dùng ảnh chụp dữ liệu nhất quán, còn hai yêu cầu liên tiếp có thể thấy hai revision khác nhau. Serving hỗ trợ ghim revision khi phân trang. Các tệp DuckDB dùng làm vùng làm việc của thuật toán hoặc nguồn cho giao diện cục bộ cũ. [Các benchmark](../benchmarks/README.md) lưu lại các cấu hình từng được đo, bao gồm những phương án đã thay thế.

Môi trường mô phỏng có thể cung cấp góc nhìn `Merged` trên cơ sở dữ liệu đang có. Cần xác định đúng nguồn trước khi công bố thống kê. Xem [lược đồ dữ liệu](data_schema.md) và [cách kiểm tra dịch vụ](operations.md).
