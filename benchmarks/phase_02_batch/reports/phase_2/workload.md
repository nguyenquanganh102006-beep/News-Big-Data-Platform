# Phase 2 · Phân bố tải Batch và khóa bộ dữ liệu mở rộng

**Tại 14:39:00 ngày 27/12/2026, UTC+7, kho Bronze có 1.453.803 URL hợp lệ duy nhất.** So với [Phase 0.1](../../../phase_00_data_analysis/reports/phase_0_1_data_and_system_analysis.md), kho tăng 35.421 URL, khoảng 2,50%. P99 của số URL trong 72 giờ tăng từ 60.317 lên 61.962. Hai cửa sổ mới được chọn theo phân bố cập nhật này, trước khi chạy engine trên chúng.

## Kiểm kê toàn kho

Cố định danh sách 48.446 Parquet, gồm 275 tệp chỉ chứa URL khám phá. Tái sử dụng chỉ mục Phase 0.1 cho 46.081 tệp có cùng đường dẫn, kích thước và mốc sửa cuối. Đọc thêm 2.365 tệp mới. Dấu băm trong [inventory.json](extended/inventory.json) nhận diện danh sách đường dẫn, kích thước và mốc sửa. Dữ liệu benchmark có SHA-256 riêng trên nội dung từng phần.

- Đếm 1.507.766 dòng có dạng bài báo. Sau khi kiểm tra URL và tiêu đề còn 1.506.592 dòng, 1.468.734 khóa nguồn và URL. Khi chọn một đại diện mỗi URL, ưu tiên ngày đăng hợp lệ, rồi lượt thu gần nhất, thân bài dài hơn, đường dẫn và các trường văn bản để phá hòa.
- 1.393 URL thiếu ngày đăng. Có 1.448.954 URL đăng trong năm 2026 đến giờ chốt. Biểu thống kê ngày đăng và cửa sổ dùng nhóm năm 2026. Thành phần ngôn ngữ, nguồn và độ dài dùng toàn bộ URL đại diện.
- 471.687 URL thuộc nhóm nguồn Việt (32,45%), 982.116 thuộc nhóm Anh (67,55%). Đây là phân loại theo nguồn. Trong [313 nguồn](extended/sources.csv), chicagotribune.com đứng đầu với 66.037 URL, chỉ 36 có thân bài.
- Trong 875.770 URL có mô tả hoặc thân bài, 34.626 bản dư trùng chính xác cả tiêu đề, mô tả và thân bài (3,95%), sau khi bỏ khoảng trắng hai đầu. Riêng 744.327 URL có thân bài thì 44.559 bản dư trùng thân (5,99%). Các số này đo sao chép nguyên văn trên kho, còn nhãn trùng của A2 dùng cửa sổ và điều kiện nghiệp vụ.
- Bronze chưa có nhãn tai nạn cho mọi URL. [Độ phủ nhãn](coverage.md) nêu phạm vi có thể đối chiếu. Không gán tỷ lệ từ vài cửa sổ cho cả kho.

### Phân vị lưu lượng

| Đơn vị | Mẫu | P50 | P75 | P95 | P99 | Max |
|---|---:|---:|---:|---:|---:|---:|
| URL đăng theo ngày đủ 24 giờ | 360 | 3.025 | 4.427 | 7.725,85 | 21.765,91 | 44.503 |
| URL đăng 24 giờ cuối mỗi cửa sổ | 34.331 | 2.996 | 4.417 | 7.710,5 | 24.035,7 | 44.571 |
| URL đăng trong 72 giờ trượt | 34.331 | 9.205 | 13.378 | 22.507,5 | 61.961,9 | 93.051 |
| Quan sát mới hoặc đổi theo ngày thu có dữ liệu, gồm nạp lịch sử | 11 | 7.565 | 32.619,5 | 466.585,5 | 485.537,9 | 490.276 |

[Ngày đăng](extended/published_day.csv) cao nhất đã khép lại là 29/11. Cửa sổ trượt cao nhất kết thúc lúc 13:00 ngày 27/12. Ngày 27/12 chưa đủ 24 giờ nên chỉ đưa các khoảng đã khép lại vào phân vị. Số liệu phản ánh kho tại giờ chốt, không suy ra tổng lượng tin xuất bản trên Internet.

[Ngày thu](extended/capture_day.csv) đo lần đầu gặp mỗi khóa cùng các lần đổi tiêu đề, mô tả, nội dung hoặc ngày đăng, so với quan sát trước theo thời gian thu, đường dẫn rồi trường văn bản. Một khóa có thể đổi nhiều lần. Đây là ước lượng tải ghi từ ảnh chụp, chưa áp quy tắc giữ nội dung cũ của journal. Ngày không có tệp không chứng minh tải bằng 0. Đỉnh 30/11 gồm 479.718 khóa mới và 10.558 thay đổi do có nạp lịch sử. Dùng hàng này làm tải sinh tin thường nhật sẽ phóng đại lưu lượng.

### Số ký tự khi có dữ liệu

| Trường | URL có giá trị | P50 | P75 | P95 | P99 | Max |
|---|---:|---:|---:|---:|---:|---:|
| Tiêu đề | 1.453.803 | 72 | 86 | 113 | 138 | 649 |
| Mô tả | 849.283 | 150 | 184 | 343 | 564 | 24.851 |
| Thân bài | 744.327 | 3.003 | 4.944 | 9.285 | 14.541 | 1.451.286 |

## Từ kho Bronze đến bốn tải Batch

Mọi mốc thời gian trong bảng tính theo **giờ Việt Nam, năm 2026**. Lấy ngày đăng trong khoảng nửa mở, gồm đầu và bỏ cuối. Lịch sử đi trước dữ liệu mới đúng 72 giờ. Cửa sổ đối soát lùi 72 giờ từ cuối phần mới nên chỉ bao trùm 48 giờ cuối lịch sử với Normal, High và Extreme. Backlog giữ nguyên 42 giờ tin dồn từ Phase 0.2, tức chỉ còn 30 giờ lịch sử trong cửa sổ.

| Tải | Bắt đầu lịch sử | Bắt đầu tin mới | Kết thúc | Dòng lịch sử | Dòng mới | URL toàn tập | Khóa toàn tập |
|---|---|---|---|---:|---:|---:|---:|
| Normal | 14/10 00h | 17/10 00h | 18/10 00h | 13.940 | 3.211 | 16.706 | 16.887 |
| Backlog Stress | 15/10 00h | 18/10 00h | 19/10 18h | 12.487 | 5.148 | 17.191 | 17.386 |
| High | 27/09 05h30 | 30/09 05h30 | 01/10 05h30 | 19.576 | 7.666 | 26.866 | 27.051 |
| Extreme | 27/11 22h | 30/11 22h | 01/12 22h | 91.037 | 7.485 | 88.678 | 88.744 |

| Tải | Khóa trong phần mới | Dòng quan sát 72h | URL quan sát 72h | Khóa quan sát 72h | So với Normal |
|---|---:|---:|---:|---:|---:|
| Normal | 3.146 | 12.487 | 12.152 | 12.287 | 1,00× |
| Backlog Stress | 5.099 | 9.663 | 9.437 | 9.538 | 0,78× |
| High | 7.594 | 22.823 | 22.507 | 22.662 | 1,84× |
| Extreme | 7.485 | 64.520 | 61.989 | 62.025 | 5,05× |

Các khóa quan sát là cặp nguồn và URL chuẩn trong tệp trước khi Streaming giải quyết bài sửa ngày đăng, bài cũ đến muộn và cập nhật cùng URL. Tám khóa Extreme xuất hiện ở cả phần lịch sử và phần mới. Riêng tại ranh giới 72 giờ, 54 khóa có ngày đăng ở cả hai phía. Dù journal giữ ngày cũ cho cả 54 khóa, vẫn còn 61.971 khóa nằm trọn trong 72 giờ. High, Normal và Backlog đều không có khóa vượt ranh giới này.

Khi khóa dữ liệu, script kiểm tra High và Extreme có ít nhất 1,5 lần số khóa 72 giờ của Normal. Số khóa bẩn sau Streaming phải lấy từ journal, còn số bản ghi Batch thực xử lý lấy từ bộ đếm `rows.content_dedup`. Số tin phải lọc và trích xuất lại phụ thuộc fingerprint và phiên bản xử lý của Silver. Bài cần ghép sự kiện còn phụ thuộc nhãn, trùng lặp và trạng thái Gold. Xem [kết quả thực thi](v2/report.md) để đối chiếu.

### Cách chọn trước khi đo

1. Trên toàn bộ URL đại diện có ngày đăng năm 2026, cộng các ô 15 phút trong 72 giờ liên tiếp. Tính phân vị bằng nội suy tuyến tính trên tất cả cửa sổ hoàn chỉnh.
2. Xét từng mốc kết thúc có đủ 96 giờ từ đầu năm, chọn cửa sổ chênh ít nhất với phân vị mục tiêu rồi ưu tiên mốc sớm hơn nếu hòa. P95 là 22.507,5 URL, cửa sổ gần nhất có **22.511**. P99 là 61.961,9 URL, cửa sổ gần nhất có **61.973**. Xem [toàn bộ cửa sổ](extended/rolling72.csv).
3. Đọc lại mọi quan sát trong 96 giờ, giữ các phiên bản khác nhau kể cả trùng lặp. Áp dụng đầu vào Producer và kiểm tra URL, tiêu đề, nguồn. High loại 10 ảnh chụp thân bài rỗng. Extreme loại 788 ảnh chụp như vậy và ba dòng lỗi URL. URL quan sát có thể lệch số đại diện do loại dòng lỗi và ngày đăng khác nhau giữa các phiên bản. Không lấy mẫu ngẫu nhiên, đổi nhãn, nhân bản hoặc chọn lại theo hiệu năng.
4. Dùng thứ tự Phase 0.2 theo thời điểm đăng, lúc thu rồi ID dòng. Giữ nguyên hai tải cũ. [Manifest](extended/manifest.json) lưu từng khoảng, SHA-256 của tám phần, phân bố theo nguồn, giờ UTC, ngôn ngữ, độ dài và dữ liệu thiếu. Danh sách tệp [High](extended/high.txt) và [Extreme](extended/extreme.txt) cố định đầu vào ngay cả khi crawler ghi thêm tệp.

### Độ dài và thành phần tin mới

| Tải | Nguồn | Việt | Anh | Thiếu thân | Trung vị ký tự khi có thân | P95 |
|---|---:|---:|---:|---:|---:|---:|
| Normal | 136 | 886 | 2.325 | 1.514 | 3.023 | 8.226 |
| Backlog Stress | 140 | 1.632 | 3.516 | 2.243 | 2.817 | 8.223 |
| High | 147 | 4.462 | 3.204 | 2.263 | 3.552 | 9.949 |
| Extreme | 189 | 2.098 | 5.387 | 4.024 | 3.156 | 9.939 |

Hai tải cao có số tin mới tương tự nhưng ngữ cảnh và độ dài khác nhau. Extreme còn có 74.443 dòng lịch sử thiếu thân bài và một thân bài dài 1.451.286 ký tự. Khi so thời gian, cần đọc cả phân bố nội dung, tỷ lệ tái sử dụng và số ứng viên ghép sự kiện. Tỷ lệ thời gian giữa các tải không cô lập riêng ảnh hưởng của số dòng.

## Đối chiếu trạng thái nghiệp vụ

Hai tải cũ xác nhận vì sao cần tách Backlog khỏi thử tải tính toán. Dưới đây là kết quả nghiệp vụ của B0 lượt đầu trong loạt v2. Số bài trùng và tai nạn tính trên toàn bộ Silver Batch sau đối soát. Cột matching đếm số bài xử lý ở bước ghép trong lượt hiện tại.

| Tải | Khóa chờ đối soát | Đầu vào dedup | Bài ghép trong lượt | Tổng Silver | Trùng | Nhãn tai nạn |
|---|---:|---:|---:|---:|---:|---:|
| [Normal](v2/raw/B0-normal-1.json) | 3.146 | 12.287 | 37 | 16.887 | 53 (0,31%) | 258 (1,53%) |
| [Backlog](v2/raw/B0-stress-1.json) | 5.099 | 9.538 | 94 | 17.386 | 55 (0,32%) | 278 (1,60%) |
| [High](v2/raw/B0-high-1.json) | 7.594 | 22.662 | 90 | 27.051 | 131 (0,48%) | 344 (1,27%) |
| [Extreme](v2/raw/B0-extreme-1.json) | 7.485 | 62.015 | 617 | 88.744 | 4.544 (5,12%) | 986 (1,11%) |

Extreme còn 62.015 khóa sau xử lý ngày đăng trong Journal, ít hơn 10 so với lúc tính trên mọi phiên bản. [Thống kê sau Streaming](v2/windows.json) đã được đối chiếu với bộ đếm thực thi.

## Tái lập

Từ thư mục gốc, sử dụng môi trường Python của dự án có DuckDB, PyArrow và đầu vào [Phase 0.2](../../../phase_00_data_analysis/reports/phase_0_2_methodology.md). Để kiểm tra tệp hiện có, chạy lệnh đầu. Để dựng lại hai tải bổ sung từ Bronze và so với manifest khóa, chạy lệnh thứ hai. Mọi tệp nguồn đã liệt kê cần có tại đúng đường dẫn. Tệp gốc và JSONL chứa nội dung bài báo chỉ lưu cục bộ.

```powershell
.venv/Scripts/python.exe -m scripts.phase2_dataset verify
.venv/Scripts/python.exe -m scripts.phase2_dataset build verify
```

Để kiểm kê độc lập và kiểm tra lại việc chọn cửa sổ, dùng đúng kho Bronze tại giờ chốt, bao gồm mốc sửa tệp gốc. Lệnh sau đọc lại dữ liệu từ đầu. Tham số tùy chọn `--reuse` chỉ dùng khi còn cả hai tệp `data_artifacts/phase01_analysis/{cut.json,facts.parquet}` và mọi tệp cũ vẫn khớp metadata. Bước này không cần thiết nếu chỉ tái lập benchmark từ tệp đã khóa.

```powershell
.venv/Scripts/python.exe -m scripts.phase2_dataset cut index profile --as-of 2026-12-27T14:39:00.258453+07:00
```

Đối chiếu `files_sha256` trong [bản kiểm kê](extended/inventory.json) khi lưu chuyển kho. Không dùng thêm tệp thu sau giờ chốt để thay đổi khoảng đã khóa. Các tệp chỉ mục tạm nằm dưới `data_artifacts/p2dataset/` và không tham gia xử lý Batch.
