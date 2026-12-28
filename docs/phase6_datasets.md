# Phase 6.2 · Bộ dữ liệu phân tích v2.0

## Số liệu sau khi tạo và đọc lại

Các tệp Parquet đã được tạo trên máy, kiểm SHA-256, đọc lại và đối chiếu khóa. Bảng dưới ghi kích thước đầu vào phân tích, chưa tính chi phí lưu tại từng engine. Không có số đo hiệu năng trong bước này.

| Tập | Loại Gold | Vụ | Bài Gold | Liên kết | Pending | Silver catalog | Dòng trích xuất | Byte Parquet |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| [S](../phase6/datasets/manifests/S.json) | Thật | 1.496 | 3.228 | 1.533 | 1.695 | 238.106 | 3.321 | 27.928.369 |
| [M](../phase6/datasets/manifests/M.json) | Mô phỏng 100% | 5.000 | 10.792 | 5.127 | 5.665 | 245.670 | 10.792 | 15.531.581 |
| [L](../phase6/datasets/manifests/L.json) | Mô phỏng 100% | 15.000 | 32.366 | 15.371 | 16.995 | 267.244 | 32.366 | 36.805.142 |

**S** dùng [bản khóa ngày 01/12](../phase6/data/manifest.json) với watermark 2026-12-01T10:17:29.756800+00:00. Bảng extracted chứa thêm 93 dòng tham chiếu. Chỉ lấy bài thuộc tập khóa Gold khi đo chất lượng trích xuất. Với catalog, dùng pub_date UTC cho thời gian đăng và loại is_duplicate trước khi tính phân bố nhãn. Trường published_at dạng chuỗi trong nguồn Silver là metadata gốc. Trong Gold, published_at là timestamp UTC.

Kiểm kê Bronze Phase 0.1 ngày 27/12 được gắn mã riêng và SHA-256 của tập bảng kiểm kê chuẩn hóa xuống dòng LF. AQ7 phải gắn nhãn đây là đầu vào tổng hợp sẵn, tách khỏi phép quét Silver và Gold. Không tính tỷ lệ hao hụt từ Bronze sang Silver. Dataset S không hợp nhất với dữ liệu provisional hoặc với các bản công bố cũ trùng khóa.

## Giả định M và L

Chưa có đủ sự kiện Gold thật trong cùng đợt công bố. Hai tập mô phỏng phục vụ đo tăng trưởng theo số sự kiện. Các tập đều sử dụng seed 60228 và tham chiếu cùng quy tắc v2.0.

1. Xáo trộn có seed các cụm vụ và toàn bộ bài liên kết. Lấy lần lượt từng vòng cho tới quy mô đích. Bài chờ ghép được lấy theo tỷ lệ tương ứng từ nhóm pending, tách biệt với thành viên.
2. Tạo UUID mới cho mỗi vụ và SHA-256 mới cho khóa bài, ánh xạ lại khóa neo, liên kết, bằng chứng tổng hợp và Silver. Dời ngày của cả cụm lùi 1–21 ngày, giữ khoảng cách giữa các bài. Mẫu địa lý và thương vong đi theo cụm, kể cả NULL. Giữ thiên lệch theo nguồn báo, ngôn ngữ và địa lý đã quan sát.
3. Giữ cố định 234.878 dòng nền Silver không đủ điều kiện ghép, thay khóa để tránh lẫn dữ liệu. Tỷ lệ bài tai nạn của catalog vì thế tăng theo quy mô Gold. Không dùng M và L để suy diễn tốc độ tăng Silver hoặc tỷ lệ tai nạn thực tế. Nhãn thô trong manifest gồm cả các bản trùng.
4. Dùng tiêu đề có dấu hiệu mô phỏng, URL trên miền .invalid và bằng chứng rút gọn. Bản mô phỏng không phải bản ẩn danh của văn bản gốc. Giữ dữ liệu cục bộ. Tệp M nhỏ hơn S do rút gọn payload, không dùng các tập này để suy diễn tăng trưởng dung lượng lưu toàn văn.
5. Khởi tạo mỗi tập ở revision 0. [AQ8](../phase6/v2/updates.py) tạo chuỗi thay đổi phiên bản trên bản sao của tập đầu vào. Khi đo lại, khôi phục revision 0 và kiểm tra checksum. Phải tạo kỳ vọng theo chính tập đích trước phép đo. Không coi số liệu tham chiếu S là kết quả mong đợi của M/L.

| Kiểm tra phân phối | S | M | L |
|---|---:|---:|---:|
| Vụ nhiều bài | 29 | 97 | 291 |
| Vụ có quốc gia Hoa Kỳ | 1.118 | 3.739 | 11.209 |
| Vụ thiếu ngày xảy ra | 1.287 | 4.296 | 12.904 |
| Bài Gold tiếng Anh | 2.501 | 8.376 | 25.072 |

**XL** hoãn tới vòng stress. Chỉ lập tập 100.000 vụ nếu M/L chưa phân biệt giới hạn, đã duyệt nguồn lực cho cả stack và cùng kịch bản được áp dụng cho các ứng viên đạt điều kiện. Chưa có manifest thực nghiệm XL.

## Tái lập

Từ gốc dự án, dùng môi trường [Phase 6](../phase6/README.md). Bản khóa được tạo bằng Python 3.10, Polars 2.0.0 và PyArrow 25.0.1, Parquet 2.6 Snappy, nhóm 8.192 dòng. Cần bản gốc tại máy theo đường dẫn trong manifest Phase 6.0.

~~~powershell
.venv/Scripts/python.exe -m phase6.datasets.builder --size all
.venv/Scripts/python.exe -m unittest phase6.tests.test_datasets
~~~

Có thể thay all bằng S, M hoặc L. Bộ tạo dùng một CPU, kiểm tra tài nguyên trước mỗi nhóm, ghi thư mục tạm rồi đổi tên sau khi kiểm thành công. Nếu gặp WAITING_FOR_EXECUTION, chạy lại cùng lệnh khi máy rảnh. Thư mục đã tồn tại được xác minh và giữ nguyên. Khi có sai khác, không tự thay bản khóa.

Hàm phase6.datasets.manifest(size) đọc bản công khai. Hàm phase6.datasets.load(size) xác minh bản cục bộ, từng checksum, kiểu thời gian, khóa, phân hoạch bài đã ghép và chờ ghép, khóa neo, nguồn, ngôn ngữ và mốc đăng đầu cuối. Đầu vào thực tế nằm trong data_artifacts/phase6/datasets/{S,M,L}. Mỗi tập gồm events, articles, links, reviews, extracted, catalog và manifest. Tách đọc và kiểm tra này khỏi thời gian truy vấn ấm. Toàn bộ tập chỉ dành cho benchmark, không cấp dữ liệu cho API production.
