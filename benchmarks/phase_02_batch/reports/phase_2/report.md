# Phase 2 · Vòng gốc với hai worker

[Xem báo cáo chọn công nghệ trên bốn tải v2](v2/report.md)

Đủ **16/16 lượt khớp B0**. Đây là kết quả v1 giữ nguyên hai bộ Phase 0.2. Tên Stress trong mã và biểu đồ cũ được hiểu là **Backlog Stress**. Chưa dùng hai tải này để chốt công nghệ cho tải cao.

[Phương pháp](README.md) · [Từng lượt](raw) · [Trung bình và chênh lệch](summary.csv) · [Đối chiếu](correctness.md) · [Môi trường](environment.json)

| Tải | Engine | Lượt 1 (s) | Lượt 2 (s) | TB (s) | Startup (s) | Bài mới/s | CPU (s) | RAM đỉnh (GiB) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Normal | B0 | 60,17 | 61,07 | 60,62 | 0,10 | 51,90 | 64,92 | 1,92 |
| Normal | B1 | 54,72 | 62,86 | 58,79 | 0,04 | 53,77 | 68,32 | 2,75 |
| Normal | B2 | 73,08 | 66,53 | 69,81 | 3,67 | 45,17 | 90,54 | 3,12 |
| Normal | B3 | 63,85 | 63,43 | 63,64 | 0,05 | 49,43 | 78,56 | 1,80 |
| Backlog | B0 | 49,36 | 49,93 | 49,64 | 0,05 | 102,72 | 53,61 | 1,45 |
| Backlog | B1 | 51,56 | 50,09 | 50,83 | 0,06 | 100,34 | 58,35 | 2,38 |
| Backlog | B2 | 54,30 | 61,24 | 57,77 | 3,74 | 88,58 | 76,93 | 2,73 |
| Backlog | B3 | 48,20 | 56,98 | 52,59 | 0,03 | 97,64 | 65,16 | 1,53 |

![Hiệu năng](performance.png)

Khử trùng chiếm 42,91/60,62 giây ở B0 Normal và 33,74/49,64 giây ở Backlog. B1 giảm trung bình 1,83 giây ở Normal nhưng hai lượt chênh 8,14 giây. Lợi thế này không lặp lại ở Backlog. Spark phát sinh 17,23 MB shuffle mỗi chiều trên Normal, tổng lượng nhận mạng gồm loopback là 330,15 MB so với 52,70 MB của B0. Hadoop có 89,14 MB shuffle và trung bình 251,82 MB tệp tạm đỉnh ở Normal. Phần chuẩn bị đặc trưng được phân tán chưa bù chi phí điều phối một cách ổn định. V1 chỉ có thời gian khử trùng tổng.

![Tài nguyên](resources.png)

## Khối lượng thực sự đi qua Batch

[Phase 0.1](../../../phase_00_data_analysis/reports/phase_0_1_data_and_system_analysis.md) ghi nhận trung vị 3.015 bài trong 24 giờ và 9.176,5 bài trong 72 giờ. Đỉnh RSS ước tính 5.134 dòng mới hoặc thay đổi có cả lúc khởi tạo. [Bộ đã khóa](../../../phase_00_data_analysis/reports/phase_0_2/manifest.json) giữ được những bài đăng liên tiếp và các bản sửa. Mỗi tải có lịch sử riêng, hai tải có khoảng thời gian giao nhau.

| Chỉ số | Normal | Stress |
|---|---:|---:|
| Dòng lịch sử + dòng mới | 13.940 + 3.211 | 12.487 + 5.148 |
| Khóa mới cần đối soát | 3.146 | 5.099 |
| Lần cập nhật / dòng không đổi trong đợt mới | 10 / 55 | 11 / 38 |
| Khóa lịch sử trong cửa sổ | 9.141 | 4.439 |
| Tổng số bài trong cửa sổ 72 giờ | 12.287 | 9.538 |
| Lượt đọc dòng Silver / file ORC | 28.406 / 92 | 17.963 / 85 |
| Dòng ghi lại trong 4 file Silver Batch | 15.776 | 11.531 |
| Tái dùng Silver / tính lại lọc và trích xuất | 100% / 0 | 100% / 0 |
| Bài đưa vào ghép sự kiện | 37 | 94 |
| Bài tai nạn giữ lại trong Gold | 257 | 277 |
| Bài gắn vụ / chờ duyệt | 127 / 130 | 135 / 142 |
| Sự kiện sau công bố | 125 | 133 |

A2 đọc payload chuẩn hóa từ DuckDB Journal và các partition Silver thuộc ngày cần thiết. Một bài có thể được đọc từ cả bản Streaming lẫn Batch. Khi thay partition ngày UTC, các bài ngoài cửa sổ trong ngày đó vẫn được giữ. Vì vậy số dòng I/O lớn hơn số bài được đối soát. Không có bài bị cách ly hay ngày muộn trong hai snapshot. Nhánh xử lý muộn vẫn có trong mã, chưa được kiểm chứng bằng hai tải này.

**Vì sao Stress có thể chạy nhanh hơn?** Stress dồn 42 giờ bài mới trước một kỳ Batch. Trong 72 giờ chỉ còn 30 giờ lịch sử, so với 48 giờ ở Normal. Mật độ bài cũng khác nhau. Dù số khóa mới tăng 62%, tập phải khử trùng giảm 22%. Thông lượng theo khóa mới tăng không chứng minh khả năng mở rộng tuyến tính.

## Phần công việc được thay thế

| Engine | Công việc riêng | Phần giữ chung |
|---|---|---|
| B0 | Chạy nguyên hàm khử trùng A2, Python duyệt bài, Polars xử lý bảng | Journal, Silver, Gold, commit và publish |
| B1 | Hai tiến trình chia đôi đầu vào liên tiếp, nhận lại đặc trưng theo thứ tự | Cùng phần còn lại với B0 |
| B2 | Spark DataFrame local[2], repartition, UDF trên hai Python worker, 4 task và 2 stage | Thu đặc trưng đã tính về driver theo chỉ mục |
| B3 | Hadoop Streaming LocalJobRunner, hai mapper, shuffle theo chỉ mục, một reducer giữ thứ tự | Python nhận lại đặc trưng đã sắp |

B1–B3 dùng đúng khối mã độc lập trong [content_dedup.py](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/preprocessors/content_dedup.py) để làm sạch HTML và văn bản, tạo token, khóa sao chép, đặc trưng tiêu đề, địa danh và tên đường. [Adapter](../../scripts/phase2_features.py) tách khối này từ mã nguồn khi khởi tạo. Khi sửa hàm gốc cần kiểm tra lại ranh giới và chạy test tương đương.

TF-IDF vẫn fit trên toàn cửa sổ. Chia riêng theo worker sẽ đổi trọng số. Việc chọn bản gốc phụ thuộc các bài trước theo thời gian, nguồn và khóa. Khi ghép vụ, bài vừa gán có thể làm thay đổi ứng viên của bài tiếp theo. Vì vậy cả bốn dùng chung phần Python có thứ tự, mô hình MiniLM, quy tắc đối soát, DuckDB một writer, checkpoint và công bố. Polars có tối đa 4 luồng, Journal dùng 2 luồng và encoder cấu hình 2 luồng. Không thể suy ra B0 đơn luồng từ việc Python duyệt từng bài.

![Thời gian theo bước](stages.png)

Các bộ đếm lồng nhau tính thời gian riêng, tránh cộng một thao tác hai lần. Đọc gồm truy vấn payload và I/O Silver. Chuẩn bị gồm dựng frame và đổi mốc UTC. Tái dùng gồm kiểm tra phiên bản, fingerprint và khôi phục trường. Ghép gồm tạo mô hình, đối soát gồm tổng hợp sự kiện. Ghi gồm thay partition và ghi Gold. Cột cuối gồm commit, checkpoint, reset overlay, công bố và phần điều phối còn lại. JSON giữ chi tiết theo từng bộ đếm. Thời gian startup là phần khởi tạo tường minh. Khởi động worker trễ và JVM cho job Hadoop nằm trong thời gian xử lý.

## Độ tin cậy và phạm vi

- Cùng ảnh Docker, cùng hạn mức, cùng byte snapshot đầu vào theo từng tải. Tách HDFS và engine. Đây là một máy, một JVM Spark local và một Hadoop LocalJobRunner. Chưa đo YARN, executor trên nhiều máy, lỗi worker, mất NameNode hay mở rộng ngang. Không dùng số liệu chịu lỗi Phase 1 để suy ra thời gian phục hồi Batch.
- Không chạy đồng thời Streaming và Batch. A2 hiện dùng chung tiến trình điều phối. Cần đo lag Kafka và độ trễ công bố khi hai luồng cùng hoạt động ở phase tích hợp. Chưa thể kết luận Batch không chặn Streaming.
- Có hai lượt mỗi cặp. Cache hệ điều hành và tải nền có thể ảnh hưởng kết quả. Cảnh báo FastEmbed về metadata có đường dẫn Windows đã được kiểm tra với kích thước năm tệp và mã băm trọng số trong môi trường đo. Mô hình chạy CPU ngoại tuyến. Lần chuẩn bị ban đầu gặp DuckDB 2.0.1 ngoài phạm vi dự án, đã ghim 1.5.6 trước mọi lượt đo.
- Xác minh tính nhất quán nghiệp vụ qua [báo cáo đối chiếu](correctness.md). Không có nhãn chuẩn độc lập để đánh giá đúng sai từng vụ. Các trường thương vong chưa biết vẫn được giữ riêng.
