# Lựa chọn sơ bộ cho vòng kiểm chứng kiến trúc

Giữ A2 làm đối chứng trên máy hiện tại. Ưu tiên giảm thời gian chờ công bố khi đồng thời nạp lịch sử và nhận tin mới. Chưa có cơ sở chuyển luồng chính. Theo [mục 8 của kế hoạch](../plan/benchmark_kien_truc_theo_vai_tro.md), ứng viên cần qua kiểm tra dữ liệu, độ bền và tài nguyên, cải thiện ít nhất 15% vượt nhiễu đo, đồng thời tránh làm chỉ số quan trọng khác xấu đi quá 10%.

## Đối chứng và ứng viên cần kiểm tra tương tác

| Vai trò | Giữ làm đối chứng | Bằng chứng và đánh đổi | Thử tiếp |
|---|---|---|---|
| P1 · Xử lý | Polars | [W3, 5 cặp](../benchmark/results/p1_v2_w3_report_20261222.json) có trung vị 3.033,08 giây với Polars và 3.099,44 giây với Spark. [W1 sau khởi động](../benchmark/results/p1_processor_screen_20261220.json) ghi nhận 5,06 giây với Polars và 7,96 giây với Spark trong cùng đợt. Đợt SDK có đối chứng riêng. | Spark khi đổi nơi lưu và kích thước lô |
| P2 · Nơi lưu | Lưu cục bộ | [Phát lại 50.000 tin đến lúc công bố](../benchmark/results/p2_layout_replay_50k_n5_20261219.json) mất 588,89 giây với ổ cục bộ và 591,93 giây với HDFS theo trung vị. HDFS trên một máy chưa thể hiện lợi ích chịu lỗi nhiều máy. | Đối chiếu HDFS với cả hai bộ xử lý |
| P3 · Cơ sở dữ liệu | DuckDB | [10 client, có ghi nền](../benchmark/results/p3_sql_n5_20261219.json), trung vị P95 của truy vấn tổng quan giảm từ 59,63 xuống 42,68 ms với PostgreSQL. Truy vấn bằng chứng sự kiện tăng từ 112,91 lên 145,92 ms. Chỉ đo trên các bảng phục vụ đã chuẩn hóa. | PostgreSQL với đầy đủ đường ghi và truy vấn Gold |
| P4 · Hàng đợi | Kafka | [75 lượt](../benchmark/results/p4_screen_paired_v3_20261223.json) chưa đạt tiêu chí đổi ở tải thường. [Tải 50 tin/giây](../benchmark/results/p4_pressure_lag_v3_20261223.json), Redis gộp tối đa 512 tin giảm trung vị thời gian giải quyết tồn đọng từ 114,43 xuống 90,66 giây. | Redis và Kafka trên cùng chính sách gộp |
| P5 · Truy vấn | DuckDB | [W6 khi đổi phiên bản, 10 client](../benchmark/results/p5_w6_audit_v2_20261222.json) có trung vị P95 cả nhóm là 0,76 giây với DuckDB, 27,62 giây với Spark SQL và 75,58 giây với Presto. Đo trên cùng máy, có thời gian chờ đồng bộ. | Kiểm tra lại khi đổi kho |
| P5 · Bộ nhớ đệm | Truy vấn trực tiếp | [10 client](../benchmark/results/p5_cache_n5_20261219.json), Redis giảm P95 nhóm đọc nóng từ 458,83 xuống 186,92 ms nhưng tăng P95 khi đổi phiên bản từ 283,03 lên 664,87 ms. Memcached có đánh đổi tương tự. | Đo tỷ lệ trúng thực tế khi cập nhật liên tục |

## P6 · Tin nào chậm và chậm ở đâu

[Phân rã vòng đầu](../benchmark/results/p6_cuda_phases_20261223.json) theo đúng tin đứng ở P95 trong mỗi lượt. Các cột là số giây của cùng một tin. Không cộng các phân vị độc lập.

| Dữ liệu | Chiến lược | Gửi đến bắt đầu dựng kết quả | Dựng, công bố và chờ đọc | Đọc dashboard | Tổng |
|---|---|---:|---:|---:|---:|
| Tin mới | Batch | 190,60 | 1.254,14 | 4,89 | 1.449,63 |
| Tin mới | Kappa | 2.152,22 | 846,90 | 1,29 | 3.000,41 |
| Tin mới | Lambda | 1.670,75 | 1.132,20 | 1,92 | 2.804,87 |
| Trùng lịch sử | Batch | 190,66 | 784,64 | 2,12 | 977,42 |
| Trùng lịch sử | Kappa | 930,24 | 2,89 | 1,06 | 934,19 |
| Trùng lịch sử | Lambda | 863,70 | 2,65 | 1,23 | 867,58 |

Lambda nhận tin mới ở P95 và ghi xong nhánh nhanh sau 87,66 giây. Tin đó chờ thêm 1.583,09 giây trước khi bắt đầu dựng kết quả. Khi tin trùng lịch sử, Kappa và Lambda có thể dùng lại Gold nhưng vẫn phải chờ lần công bố lịch sử đầu tiên. Ngay cả khi bỏ toàn bộ thời gian đọc dashboard, cả sáu lượt vẫn vượt 60 giây.

Trong [bộ chạy hiện tại](../benchmark/roles/replay_mixed.py), nhánh nhận tin công bố theo lô 512 ở tốc độ 5 tin/giây. Riêng việc chờ đủ lô đầu mất khoảng 102 giây kể từ tin đầu. Cần thử giới hạn cả số lượng lẫn thời gian chờ và đo chi phí xử lý tăng thêm. Nếu vẫn dựng lại toàn bộ Silver và Gold cho mỗi lô có thay đổi, giảm kích thước lô có thể làm tồn đọng tăng. Cần kiểm chứng xử lý gia tăng với tin đến muộn, sửa và rút bài trước khi dùng kết quả vào luồng chính.

## P6 · Kết quả đủ năm vòng lúc 18 giờ 48

[Bảng đo 30 lượt](../benchmark/results/p6_cuda_n5_20261223.json) giữ cùng mã nguồn, giới hạn 16 luồng CPU, 5 GiB RAM và CUDA. Mỗi ô dưới đây là trung vị của năm giá trị P95 tính từ lúc gửi đến khi bộ nạp dashboard đọc được tin, đơn vị phút.

| Kịch bản | Batch | Kappa | Lambda |
|---|---:|---:|---:|
| Tin mới ngoài lịch sử | 17,85 | 43,40 | 46,88 |
| Tin đã có trong lịch sử | 18,04 | 16,99 | 14,46 |

Cả 30.000 lượt tin đều mất hơn 60 giây. Kết quả cuối khớp và các lần công bố đã được đối chiếu theo cùng tập khóa. Lambda nhanh nhất ở nhóm trùng lịch sử. Batch nhanh nhất ở nhóm tin mới. Khi so Kappa với Lambda trên tin mới, khoảng bootstrap 95% của chênh lệch P95 theo cặp bao gồm 0. Chưa có phương án đạt tiêu chí thời gian thực khi phát lại lịch sử. Giữ A2 làm đối chứng.

Vòng 5 chạy lại Lambda với tin mới sau khi người dùng tạm dừng. Lượt dở không có kết quả hoàn chỉnh nên không tính vào 30 lượt. Thời gian xử lý cộng dồn 13 giờ 44 phút loại trừ thời gian dừng và lượt dở. Phép đo không bao gồm thời gian sửa sai W5, chi phí trình duyệt hay tải nhiều máy.

## P7 · Kiểm tra dashboard trên W3

[AppTest](../benchmark/results/p7_native_w3_20261223.json) đọc bản sao có mã băm khớp Gold của lượt W3 đối chứng. Đã kiểm tra chuyển Batch → Streaming → Batch, tổng lịch sử, hôm nay theo giờ Việt Nam, lọc ngôn ngữ và bản đồ. Dữ liệu đóng băng không có vụ mới trong ngày chạy. [Kiểm thử riêng](../tests/test_dashboard_p7.py) bổ sung một vụ hôm nay và một bài tháng 3/2026 có nhắc năm 2024 để kiểm tra số tử vong.

| Kho | Vụ | Có nguồn Việt | Có nguồn Anh | Bản đồ quốc gia | Bản đồ tỉnh của Việt Nam |
|---|---:|---:|---:|---:|---:|
| Batch | 1.495 | 307 | 1.188 | 1.495/1.495 | 302/307 |
| Streaming | 1.517 | 310 | 1.207 | 1.517/1.517 | 305/310 |

Mỗi kho còn 5 vụ chưa khớp ranh giới tỉnh Việt Nam. Kiểm tra trực tiếp cho thấy cả ba trường `region`, `province` và `city` của các vụ này đều trống trong dữ liệu sự kiện phục vụ dashboard. Vẫn tính các vụ này ở cấp quốc gia. Kiểm tra đã xác nhận số liệu qua Streamlit, chưa kiểm tra kết xuất trong trình duyệt hoặc dữ liệu canary mới.

## Phạm vi còn mở

- Kiểm tra thời gian sửa sai W5 trong điều kiện phát lại và đánh giá cơ chế công bố gia tăng.
- Rà các công nghệ chưa có kết quả hoặc chỉ chạy mô phỏng, ghi rõ lý do và phạm vi. Các số đo trên chỉ hỗ trợ lựa chọn ứng viên cho P7.
- P7 cần kiểm tra tương tác, lỗi và phục hồi trên cùng combo. P8 cần canary tách riêng, thử quay lại cấu hình cũ và theo dõi trước khi chuyển luồng.
