# Phase 3 · Audit trước thực nghiệm Streaming

Đo lúc 17:32 ngày 27/12/2026 theo UTC+7 trên nhánh `feat/a2-incremental-medallion`, mã gốc `85a0a74`. [Môi trường](environment.json) và [hồ sơ dữ liệu](dataset_profile.json) lấy từ Docker, hệ điều hành, tệp đã khóa và volume Phase 2 gắn chỉ đọc. Đây là dữ liệu đầu vào để thiết kế phép thử. Chưa có số hiệu năng Streaming trong báo cáo này.

## 1. Các quyết định đã có bằng chứng

- [Phase 1](../../../phase_01_storage/reports/phase_1_final/report.md) dùng [Compose](../../../phase_01_storage/infra/phase1/compose.yaml) Hadoop 3.4.1 trên một máy. Một NameNode và ba DataNode, mỗi container 1 CPU, 640 MiB. WebHDFS tại `nn:9870` trong mạng và `127.0.0.1:19870` trên host. Hệ số sao chép **2** do client truyền khi tạo tệp, kể cả khi giá trị mặc định XML là 1. Bronze ORC Snappy ghi theo đợt rồi gộp theo ngày UTC. Silver Streaming theo ngày và giờ UTC, Batch theo ngày UTC. [Client Phase 2](../../../phase_02_batch/scripts/phase2_storage.py) tạo namespace riêng `/phase2/<run>-<uuid>/`, dưới đó là `bronze/day=…`, `silver/stream/day=…/hour=…` và `silver/batch/day=…`. Đọc thử lại tối đa hai lần và loại DataNode lỗi. Các thư mục này có vòng đời từng lượt, không phải dữ liệu đang phục vụ.
- Với 17.151 dòng ở Phase 1, Bronze giảm từ 12 xuống 5 tệp. Cửa sổ Silver 4 giờ mở 5/106 tệp, 802.825 byte, trung bình 0,278 giây. Khi tắt một DataNode, cả hai lượt vẫn đọc đủ ba tập sau retry. Phục hồi và xác minh trung bình 18,758 giây. Đây là phép thử lưu trữ trên 13 cột chuỗi, chưa đo mất tiến trình consumer hoặc độ trễ từng bài.
- [Phase 2 v2](../../../phase_02_batch/reports/phase_2/v2/report.md) chọn Python + Polars. Với 4 CPU và 5 GiB, Python và MapReduce đạt 8/8 lượt, Multiprocessing 4/8, Spark local 5/8. Cả 25 lượt hoàn tất đều khớp baseline. Bảy lượt lỗi OOM. [đối chứng gỡ trần](../../../phase_02_batch/reports/phase_2/v2/retries.md) thành công trong môi trường khác. B0 mất trung bình 49,91 giây ở Backlog, 66,22 ở Normal, 140,45 ở High và 195,95 ở Extreme. Với Normal, tạo đặc trưng tốn 6,81 giây, quyết định trùng 39,45 giây. Extreme dành 101,89 giây cho quyết định trùng và 61,76 giây cho matching. Cả bốn tải Batch có đủ Silver hợp lệ để bỏ qua tính lại lọc và trích xuất. Vì vậy không dùng thời gian này để dự báo độ trễ bài Streaming mới.

## 2. Ranh giới nghiệp vụ

[Producer](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/producer.py) quét Bronze mỗi 5 giây, crawl mặc định 300 giây. Producer kiểm tra khóa nguồn và URL chuẩn, dấu vân tay tiêu đề, mô tả, ngày đăng và nội dung, bảo lưu thân bài cũ khi tin RSS thiếu. [State](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/state.py) lưu payload, phiên bản và bộ ba topic, partition, offset cùng SHA-256 của bản tin trong DuckDB. [Runtime](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/runtime.py) tắt auto-commit, cập nhật trạng thái, vật hóa và xác nhận Kafka sau các commit. Phục hồi phải kiểm tra cả offset lẫn độ bền dữ liệu, kể cả khi hỏng ở giữa hai bước này.

**Khác biệt cần kiểm soát ở Phase 3.** [A2 hiện hành](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/windows.py) ghi Silver Streaming với `duplicate_status=unchecked`, rồi ghép tạm trong 4 giờ. Batch mỗi 86.400 giây khi có việc, đối soát 72 giờ và xử lý ngày muộn riêng. Bản thử Streaming tính L1 nội dung trên dữ liệu đã thấy là phần mở rộng của hợp đồng đang vận hành. Không thể lấy kết quả Batch có toàn bộ văn bản tương lai làm chuẩn cho quyết định này.

- [L1](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/preprocessors/content_dedup.py) làm sạch tiêu đề, mô tả và thân bài, tạo khóa sao chép, chữ ký và đặc trưng địa danh. TF-IDF ký tự `char_wb`, n-gram 3–5, sublinear TF. Trong 24 giờ, so bản tương thích về bằng chứng. Lấy điểm cosine thấp hơn giữa văn bản đầy đủ và tiêu đề kèm mô tả. Ngưỡng 0,85 đi cùng kiểm tra dữ kiện, thương vong và khóa sao chép. Bài gần giống nhưng chưa xác nhận giữ nhãn candidate. Tách corpus thành các worker độc lập làm thay đổi IDF và thứ tự chọn bản gốc.
- [Xử lý từng bài](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/processing.py) áp dụng bộ lọc theo ngôn ngữ nguồn, quy tắc kiểm duyệt có fingerprint và trích xuất cho nhãn tai nạn. Dữ liệu gồm địa chỉ, quốc gia, địa phương, đường, thời gian, loại va chạm, phương tiện, thương vong, bằng chứng và lý do cần xem xét. Chuẩn hóa và tạo đặc trưng từng bài có thể phân việc. Cần trả kết quả đúng thứ tự trước khi thay trạng thái chung.
- [Ghép L2](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/gold.py) chỉ nhận bài tai nạn giữ lại. Dùng `past_only=True`, đặt cả radius và followup là 4 giờ cho Streaming hoặc 72 giờ cho Batch. Giá trị mặc định 48/168 giờ trong [MatchConfig](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/config/events.py) không áp dụng cho hai đường gọi A2 này. [Kho ứng viên](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/events/repository.py) tìm cùng tỉnh, tính cả trường hợp cả hai thiếu tỉnh, theo thời điểm đăng của bài neo. Kiểm tra hồ sơ và thành viên có trong khoảng hợp lệ. Bài có lý do phải duyệt bỏ qua truy vấn.
- [Mô hình](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/events/similarity.py) dùng cosine TF-IDF và FastEmbed `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2` ONNX trên CPU, 384 chiều, hai luồng. Tách đoạn tối đa 120 token, gộp có trọng số theo độ dài rồi chuẩn hóa. Khởi tạo dense embedding khi corpus đối chiếu có văn bản. Không bắt buộc chạy encoder khi không có ứng viên. Có cache tối đa 20.000 biểu diễn và 32 corpus. [Quyết định](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/events/matching.py) kết hợp 65% ngữ nghĩa và 35% từ vựng khi cả hai có giá trị. Trọng số văn bản, vị trí, bằng chứng nhận dạng, phương tiện, thời gian lần lượt 35%, 20%, 25%, 10%, 10%. Điểm ghép từ 0,75 với chênh lệch tối thiểu 0,10, độ phủ tối thiểu 0,70 và các điều kiện xác nhận. Mốc 0,60 hỗ trợ chuyển duyệt. Xung đột dữ kiện có thể ngăn ghép.
- Ghi liên kết hoặc hàng đợi duyệt rồi [tổng hợp trường sự kiện](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/events/aggregation.py). Bài sau phải thấy các gán của bài trước. Khóa hoặc một writer phải bao trùm lấy ứng viên, quyết định và cập nhật. Mọi engine cần cùng chính sách với bản lặp, bài đến muộn, lỗi sau ghi và trước commit.

## 3. Dữ liệu và trạng thái

[Kiểm kê Bronze cố định](../../../phase_02_batch/reports/phase_2/workload.md) chốt lúc 14:39 UTC+7 ngày 27/12/2026, có 1.507.766 quan sát, 1.506.592 hợp lệ, 1.453.803 URL và 313 nguồn. Đây là mốc tham chiếu Phase 2. Tệp thu sau mốc không tham gia lấy mẫu Phase 3. Đã xác minh SHA-256 cả tám phần. Không cộng bốn tải vì các thời đoạn chồng lấn.

| Tải | Lịch sử + mới | Khóa Silver | Bài trùng L1 cuối Batch | Vụ lịch sử | Ứng viên chấm điểm/bài lịch sử | Vụ cuối Batch |
|---|---:|---:|---:|---:|---:|---:|
| Normal | 13.940 + 3.211 | 16.887 | 53 | 103 | 0,350 | 125 |
| Backlog | 12.487 + 5.148 | 17.386 | 55 | 90 | 0,235 | 133 |
| High | 19.576 + 7.666 | 27.051 | 131 | 96 | 0,395 | 124 |
| Extreme | 91.037 + 7.485 | 88.744 | 4.544 | 209 | 0,288 | 255 |

Số vụ lịch sử đọc từ Canonical trước kỳ Batch cuối. Số ứng viên là độ dài mảng `scores` trên cả liên kết và bài đang chờ duyệt, gồm các bài có 0 ứng viên. Đây là số vụ đã chấm điểm trên mỗi bài Gold lịch sử, chưa phản ánh kích thước truy vấn thô trước điều kiện và chưa phải số đo Phase 3. Trong 209 vụ lịch sử Extreme, 207 vụ có một bài, một vụ có hai bài và một vụ có bốn bài. 737 bài lịch sử có trung vị 0 ứng viên, P95 là 2 và cao nhất là 7. Hai JSONL Extreme chiếm 171.686.248 byte, tất cả 98.522 dòng qua ingestion không bị cách ly. Snapshot chiếm 675.357.134 byte khi cộng kích thước tệp, gồm journal 452.472.832 byte và Canonical 13.381.632 byte. Tỷ lệ trùng cuối Batch là 4.544/88.744, khoảng 5,12%.

### Khóa mẫu Phase 3

[Script](../dataset.py) chọn 986 khóa được gắn nhãn accident trong Silver Streaming Extreme theo ngày đăng UTC và khóa bài. Chọn bản Bronze đầu tiên có cùng khóa và ngày đăng theo thứ tự đã khóa Phase 2, không đưa đặc trưng Silver hoặc quyết định Gold vào payload. Tập 500 bài chính có 400 bài lịch sử và 100 bài mới. Hai kích thước trạng thái khác là 50 và 800 bài gần nhất trước cùng mốc. Tách 20 bài trước phần lịch sử dài nhất cho pilot và 10 bài bị lọc để kiểm tra âm. Đây là mẫu cố ý tập trung tin tai nạn, không đại diện tỷ lệ tai nạn của RSS và không có nhãn xác minh thủ công. Lịch sử phải được dựng lại, không sao chép trạng thái journal chứa các bài tương lai.

| Phần | Bài | Nguồn | Việt / Anh | Byte JSON bài TB | P95 byte |
|---|---:|---:|---:|---:|---:|
| Lịch sử dài | 800 | 178 | 77 / 723 | 1.397 | 3.432 |
| Lịch sử chính | 400 | 137 | 46 / 354 | 1.638 | 3.243 |
| Streaming | 100 | 56 | 21 / 79 | 2.698 | 7.995 |
| Pilot | 20 | 14 | 0 / 20 | 2.185 | 5.760 |
| Đối chứng âm | 10 | 9 | 7 / 3 | 1.762 | 5.427 |

Tệp 930 bản ghi chiếm 1.785.745 byte, SHA-256 `acf403ec53b805457819a17b939424ee894ee0decfe0495a67fb8b6dab87cebf`. Các kích thước lịch sử là tập con lồng nhau. Đếm theo ngày và giờ UTC, nguồn, số bài mỗi tệp, độ dài và các khoảng đến trong [JSON](dataset_profile.json).

### Năm đồng hồ

1. **Ngày đăng** quyết định ranh giới dữ liệu và giới hạn ứng viên. 400 bài lịch sử đăng từ 29/11 03:10 đến 30/11 21:50 UTC. Tin mới đăng từ 30/11 23:26:28 đến 01/12 14:46:24 UTC.
2. **Thời điểm tai nạn** là bằng chứng trong nội dung, có thể thiếu hoặc sớm hơn ngày đăng. Không mặc định ngày đăng chính là lúc xảy ra vụ việc.
3. **Thời điểm thu** tạo phân bố replay. Do có nạp lịch sử, mốc thu giữa hai phần chồng lấn. Không coi đây là mô phỏng kho đã biết chính xác tại từng giờ thu năm 2026. Trong 100 bài mới, thời gian thu từ 01/12 09:42:23 đến 27/12 04:40:01 UTC. 99 khoảng đến có trung vị 2,335 giây, P95 5.546,38 giây và 9 khoảng bằng 0. Có 32 ô 5 phút hoạt động, trung vị một bài, P95 năm bài, tối đa 51. Ô 5 phút là ước lượng đợt thu vì không có mã crawl chung cho mọi nguồn.
4. **Kafka ingestion** phát sinh khi replay, cần ghi nhận mốc gửi và xác nhận. Timestamp từ producer không tự chứng minh lúc broker ghi log.
5. **Thời gian xử lý** đo trong consumer đến commit bền vững và xác nhận offset. Đo riêng startup, chờ hàng đợi, xử lý và thời gian khôi phục.

**Hệ quả cho thiết kế.** 51 bài đầu theo giờ thu chỉ kéo dài 29,746 giây rồi cách đợt sau khoảng 2,16 triệu giây. Đoạn này thích hợp để thử tải dồn thực tế. Mục tiêu 300 bài/ngày tương ứng một bài mỗi 288 giây khi chia đều. Nếu phát 100 bài với 99 khoảng, một lượt mất 7 giờ 55 phút 12 giây, năm engine và ba lần lặp mất 118,8 giờ chưa tính khởi động. Phải tách số đo ngắn đúng tốc độ, vết thu tăng tốc và tải dồn. Không dùng riêng đợt 51 bài để suy ra chi phí nhàn rỗi suốt ngày.

## 4. Môi trường và tái lập kiểm kê

Máy Windows build 26300, Intel Core i7-13620H, 10 nhân vật lý và 16 luồng, 16.869.351.424 byte RAM, SSD NVMe 512 GB. Docker 29.9.3 trên WSL2 có 16 CPU logic và 8.172.474.368 byte RAM. Trong Compose, cgroup processor đo được 4 CPU, 5 GiB RAM. Kafka 3.9.1 một broker riêng, 1 CPU và 1 GiB. CPU xử lý mô hình, không bật GPU. Cộng trần HDFS, Kafka và processor vượt dung lượng máy ảo. Không giữ đồng thời nhiều engine; theo dõi cả áp lực bộ nhớ máy ảo.

Ảnh nền được kiểm kê là `a2p2full`, Python 3.11.18, OpenJDK 17.0.15, Polars 2.0.0, DuckDB 1.5.6, PyArrow 25.0.0, FastEmbed 0.9.1, scikit-learn 1.7.2, PySpark 3.5.5, kafka-python 2.2.15. Đây là môi trường trước khi bổ sung công nghệ mới. Phiên bản engine đã cài thêm và cấu hình khóa phải tra trong hồ sơ từng lượt.

Từ thư mục gốc trên Windows, cần có tám tệp Phase 2 trong `data_artifacts/phase_0_2`, mô hình ngoại tuyến, volume `a2p2_state` và mạng `a2phase1_default`. Lệnh dưới chỉ đọc dữ liệu Phase 2 và cập nhật hai JSON audit tại Phase 3.

```powershell
$env:P3_IMAGE = "a2p2full"
.venv/Scripts/python.exe -m phase3.audit
Remove-Item Env:P3_IMAGE
```
