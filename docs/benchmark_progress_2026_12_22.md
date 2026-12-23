# Tiến độ benchmark ngày 22/12/2026

Tiếp theo [báo cáo ngày 21/12](benchmark_progress_2026_12_21.md).

## P1 — Toàn bộ lịch sử W3

[Lượt Polars đầu tiên](../benchmark/results/p1_w3_polars_r1_20261222.json) qua Kafka trên một máy đã hoàn tất. Từ lúc thiết lập bộ xử lý đến khi công bố dữ liệu mất 3.131,15 giây, tương đương 76,04 tin/giây. Thời gian này gồm 5,74 giây thiết lập, 83,61 giây gửi và 3.041,81 giây xử lý và công bố. Phát lại giữ nguyên kết quả.

Đã đối chiếu 237.868 bài hợp lệ với dữ liệu tham chiếu, không có dòng khác biệt. Kiểm tra riêng 238 bản ghi cách ly. Tổng cộng 238.106 tin đã được xác nhận trong Kafka.

| Kho | Bài tai nạn | Sự kiện | Bài đã gắn | Bài chờ duyệt |
|---|---:|---:|---:|---:|
| Batch | 3.227 | 1.495 | 1.531 | 1.696 |
| Streaming | 3.227 | 1.517 | 1.553 | 1.674 |

**Một lượt đo, ba lần xác minh.** Docker mất kết nối trong lần xác minh đầu tiên. Lần thứ hai gặp lỗi do bản sao Streaming dùng để thử dashboard thiếu 245.379.096 byte. Đã giữ bản sao lỗi riêng và sửa [bước sao chép](../benchmark/roles/serving_probe.py) để kiểm tra SHA-256 của cả hai kho trước khi đưa bản sao vào sử dụng. Lần thứ ba đạt đủ bốn kiểm tra dữ liệu tham chiếu, phục vụ dữ liệu, dashboard và Gold. Dashboard thử nghiệm hiển thị đúng số sự kiện khi chuyển kho, bộ lọc tiếng Anh và bốn mục đều hoạt động. Thời gian xác minh nằm ngoài số đo.

Mỗi bộ xử lý cần năm lượt. Chưa đủ số liệu để chọn giữa Polars và Spark.

### Lỗi bộ nhớ Spark và đợt đo thứ hai

Trong đợt đầu, Spark nhận đủ 238.106 tin nhưng JVM hết bộ nhớ heap khi đóng gói tác vụ ở giai đoạn 0. Chưa tác vụ nào trong hai tác vụ bắt đầu xử lý. Đã lưu nhật ký và dừng riêng worker bị kẹt. Lượt đó không có số đo hợp lệ.

[Bộ xử lý Spark](../benchmark/roles/processors/spark.py) giới hạn mỗi lần gửi ở 8.192 bài. [Bước chuẩn bị](../benchmark/roles/processors/partition.py) vẫn khử trùng trên toàn bộ tập đầu vào, sau đó chia lô xử lý từng bài rồi ghép lại. Không tăng giới hạn CPU hoặc bộ nhớ.

[Kiểm tra 10.000 bài đầu của W3](../benchmark/results/p1_w3_spark_block_gate_20261222.json) cho 0 dòng Silver khác biệt ở cả lần đầu và lần đọc lại theo thứ tự đảo ngược. Spark vẫn cảnh báo kích thước tác vụ. Cần kiểm tra đủ W3 để xác nhận khả năng xử lý toàn bộ lịch sử.

Đợt thứ hai bắt đầu bằng Spark, luân phiên thứ tự trong năm cặp Spark và Polars. Lượt Polars của đợt đầu là số tham chiếu riêng và không tính vào năm cặp này.

### Spark hoàn thành lượt đầu ở đợt thứ hai

[Kết quả Spark](../benchmark/results/p1_v2_w3_spark_r1_20261222.json) ghi nhận 3.549,64 giây từ lúc thiết lập đến công bố, tương đương 67,08 tin/giây. Thời gian thiết lập là 8,66 giây, gửi tin 82,97 giây, còn lại 3.458,02 giây cho xử lý và công bố. Mức dùng bộ nhớ cao nhất ghi nhận trong nhóm tiến trình khoảng 4,72 GiB trên giới hạn 5 GiB, gồm cả phát lại.

Kiểm tra độc lập đối chiếu 25 trường trên 237.868 dòng Silver và không phát hiện dòng nào sai khác. Đã kiểm tra cả 238 bản ghi cách ly. Phát lại giữ nguyên kết quả. Dashboard đọc đúng 1.495 sự kiện Batch và 1.517 sự kiện Streaming. Cả bốn kiểm tra sau phép đo đều đạt. Spark còn cảnh báo kích thước tác vụ và có cảnh báo hết thời gian chờ phản hồi, nhưng lượt này hoàn tất mà không gặp lại lỗi hết bộ nhớ heap.

Bước kiểm tra dung lượng trước lượt Polars từ chối khởi động khi còn 8,17 GiB trống, thấp hơn ngưỡng 14,53 GiB. Chưa có thời gian đo Polars trong đợt này. Chỉ thu hồi bản sao tạm riêng của benchmark sau khi xác nhận có thể khôi phục từ bản lưu tương ứng.

### Cặp đầu tiên đã xác minh

Sau khi thu hồi các bản sao tạm, [Polars lượt 1](../benchmark/results/p1_v2_w3_polars_r1_20261222.json) đã hoàn thành. Cả hai lượt dùng 238.106 tin cùng mã băm đầu vào. Kết quả Silver, Gold và dashboard đều đạt các kiểm tra. Phát lại giữ nguyên kết quả.

| Chỉ số | Spark | Polars |
|---|---:|---:|
| Thiết lập (giây) | 8,66 | 5,42 |
| Gửi vào Kafka (giây) | 82,97 | 85,46 |
| Xử lý và công bố (giây) | 3.458,02 | 2.997,65 |
| Tổng thời gian (giây) | 3.549,64 | 3.088,52 |
| Tin/giây | 67,08 | 77,09 |

Trong cặp này, Polars mất ít hơn 461,12 giây, chủ yếu ở khâu xử lý và công bố. Đây là một trong năm cặp dự kiến. Chưa dùng kết quả này để chọn bộ xử lý.

Lần kiểm tra Polars đầu tiên sau đo gặp lỗi cấp phát bộ nhớ khi sao chép tệp Gold tham chiếu. Lần xác minh tiếp theo dựng lại Silver và Gold độc lập, kiểm tra trực tiếp 238 bản ghi cách ly và đối chiếu 237.868 dòng hợp lệ. Từ lượt này, W3 luôn dựng lại tham chiếu để kiểm tra bản ghi cách ly trên từng lượt. Lần từ chối do dung lượng và thời gian xác minh đều nằm ngoài số đo.

### Cặp thứ hai của W3 v2

[Polars lượt 2](../benchmark/results/p1_v2_w3_polars_r2_20261222.json) mất 3.169,60 giây, tương đương 75,12 tin/giây. Lượt này lâu hơn lượt đầu 81,08 giây (2,63%). Kết quả kiểm tra độc lập đạt, phát lại giữ nguyên số liệu. Cả ba lượt đã xác minh đều ghi nhận 3.227 bài tai nạn, 1.495 sự kiện batch và 1.517 sự kiện streaming.

Lần đầu khởi chạy Spark lượt 2, ổ đĩa còn 13,74 GiB, thấp hơn mức yêu cầu 14,53 GiB. Kiểm tra dung lượng đã dừng lượt này trước khi bật Kafka. Sau khi đối chiếu các bản sao tạm với tệp lưu trữ và thu hồi 2,93 GiB, hệ thống đã kiểm tra lại ba kết quả trước và bắt đầu Spark lượt 2 lúc 10 giờ 13 phút ngày 22/12 (giờ Việt Nam). Chỉ tính thời gian của lượt đo thực tế.

[Spark lượt 2](../benchmark/results/p1_v2_w3_spark_r2_20261222.json) mất 2.786,56 giây, tương đương 85,45 tin/giây. Spark mất ít hơn Polars 383,05 giây trong cặp thứ hai. Cặp đầu có kết quả ngược lại. Cần hoàn tất ba cặp còn lại trước khi phân tích độ ổn định.

Tiến trình điều phối Windows thoát sau khi khởi chạy Spark lượt 2. Container gốc vẫn chạy đến hết. Hệ thống đã đối chiếu mã container, lệnh chạy, nhật ký, mã thoát Docker bằng 0 và tệp kết quả trước khi xác minh độc lập. Không dùng chuỗi mẫu tài nguyên máy chủ bị gián đoạn để so sánh. Đồng hồ trong container và bộ đếm cgroup vẫn ghi nhận số đo của lượt này. Silver khớp 237.868 dòng, 238 bản ghi cách ly đã được kiểm tra, Gold batch và streaming khớp tham chiếu, dashboard và phát lại đều đạt.

### Ba cặp cuối của W3 v2

[Spark lượt 3](../benchmark/results/p1_v2_w3_spark_r3_20261222.json) mất 2.951,13 giây và [Polars lượt 3](../benchmark/results/p1_v2_w3_polars_r3_20261222.json) mất 2.861,85 giây. Chênh lệch tính từ số đo gốc là 89,27 giây. Cả hai lượt đạt kiểm tra độc lập và phát lại.

| Cặp | Spark (giây) | Polars (giây) | Spark trừ Polars (giây) |
|---|---:|---:|---:|
| 1 | 3.549,64 | 3.088,52 | +461,12 |
| 2 | 2.786,56 | 3.169,60 | −383,05 |
| 3 | 2.951,13 | 2.861,85 | +89,27 |
| [4 · Spark](../benchmark/results/p1_v2_w3_spark_r4_20261222.json) / [Polars](../benchmark/results/p1_v2_w3_polars_r4_20261222.json) | 3.099,44 | 2.934,42 | +165,01 |
| [5 · Spark](../benchmark/results/p1_v2_w3_spark_r5_20261222.json) / [Polars](../benchmark/results/p1_v2_w3_polars_r5_20261222.json) | 3.277,39 | 3.033,08 | +244,31 |

### Tổng hợp W3 v2 — 10/10 lượt đã xác minh

[Báo cáo máy đọc được](../benchmark/results/p1_v2_w3_report_20261222.json) ghi nhận năm cặp khởi động lạnh trên cùng máy, giới hạn 2 CPU và 5 GiB RAM cho mỗi worker. Thời gian gồm khởi tạo bộ xử lý, gửi Kafka, xử lý và công bố. Kiểm tra độc lập, phát lại và thu hồi tệp tạm nằm ngoài thời gian đo. Các lần thiếu dung lượng đều bị chặn trước khi bật broker.

| Chỉ số trên 238.106 tin | Polars | Spark |
|---|---:|---:|
| Thời gian trung vị | 50 phút 33 giây | 51 phút 39 giây |
| Khoảng thời gian đo được (giây) | 2.861,85–3.169,60 | 2.786,56–3.549,64 |
| Thông lượng trung vị (tin/giây) | 78,50 | 76,82 |
| CPU trung vị (giây CPU) | 3.667,54 | 3.776,07 |
| Trung vị mức RAM đỉnh của cgroup, gồm phát lại (GiB) | 4,40 | 4,63 |

Polars nhanh hơn ở 4/5 cặp. Chênh lệch giữa hai trung vị là 66,36 giây. Khi trừ thời gian trong từng cặp rồi lấy trung vị, kết quả là 165,01 giây. Khoảng bootstrap 95% cho chênh lệch theo cặp từ −383,05 đến +461,12 giây bao gồm 0. Chưa đủ bằng chứng để kết luận Polars luôn nhanh hơn. Giữ baseline hiện tại trong khi kiểm tra các vai trò khác.

Cả mười lượt đều khớp Silver, Gold và dashboard theo dữ liệu tham chiếu, phát lại không thay đổi kết quả. Các kiểm tra đánh giá tính tương đương giữa các bộ xử lý. Độ chính xác của mô hình nhận diện tai nạn cần được đánh giá riêng trên dữ liệu gán nhãn thủ công.

## P4 — Phục hồi sau khi mất một nút

[Đối chiếu 1.000 tin](../benchmark/results/p4_replication_report_20261222.json) cho thấy Redis và Kafka có cùng mã băm dữ liệu đầu vào, nhật ký giao nhận và nội dung cuối. Sau khi ghi dữ liệu nhưng chưa xác nhận đủ với hàng đợi, hệ thống phát lại 512 tin, tiếp nhận 487 tin mới và giữ nguyên tin đầu tiên đã xác nhận.

- Redis dùng AOF, đồng bộ bản sao, khởi động lại nút chính rồi chuyển vai trò thủ công sang bản sao.
- Kafka dùng ba broker, hệ số sao chép 3, yêu cầu ít nhất hai bản sao đồng bộ. Hệ thống tiếp tục ghi khi mất leader và phát lại đủ 1.000 tin bằng nhóm consumer riêng sau khi phục hồi.

Lần chạy đầu của Redis vướng đường dẫn tệp tạm dài trên Windows. Lần chạy đầu của Kafka gặp lỗi khi trình quản trị kết nối tới broker đã bị tắt. Đã sửa cách ghi báo cáo và đọc trạng thái phân vùng từ broker còn hoạt động, sau đó chạy lại từng bài từ đầu trên mạng Docker cô lập. Kết quả chỉ chứng minh tính toàn vẹn trong hai tình huống trên cùng máy. Chưa đo tính sẵn sàng khi mất máy chủ.

## P3 — Giao dịch DuckDB và PostgreSQL

[Tám lần dừng đột ngột tiến trình ghi](../benchmark/results/p3_sql_atomicity_20261222.json) trên bản sao dữ liệu W3 cho cùng kết quả ở cả hai hệ quản trị. Các kiểm tra gồm khả năng đọc đồng thời, khôi phục giao dịch, thử lại sau khi mất phản hồi, sửa và rút thông tin. Đây là thay đổi giả lập W5 trên máy cục bộ. Chưa thử mất điện hoặc dừng máy chủ cơ sở dữ liệu.

## Kiểm tra bổ sung tối 22/12

| Phép thử trên máy cục bộ | Kết quả | Giới hạn |
|---|---|---|
| [P4 · Cập nhật W5](../benchmark/results/p4_updates_w5_v2_20261222.json) | Kafka và hai cấu hình Redis khớp cả 7 tình huống | Redis phát lại từ đầu vào đã lưu. Chưa đo tốc độ trong bài này. |
| [P5 · Đọc khi đổi phiên bản W6](../benchmark/results/p5_w6_audit_v2_20261222.json) | Đã kiểm tra 1.200 nhóm gồm 16.800 truy vấn với 1, 5 và 10 client | Mỗi client đọc một nhóm truy vấn ở mỗi pha. Với cỡ mẫu này P95 bằng giá trị lớn nhất trong pha. |
| [P5 · Tìm kiếm](../benchmark/results/p5_search_report_v2_20261222.json) | Qua 5 cặp chạy và 1.470 truy vấn, trung vị chênh lệch P95 của nhóm 7 từ khóa sau khởi động là 657 ms, DuckDB nhanh hơn Elasticsearch | Thời gian tính cả phân trang và giải mã HTTP. Chỉ so khớp chuỗi cố định. |
| [P3 · Truy vấn đồ thị](../benchmark/results/p3_graph_n5_v2_20261222.json) | Trung vị P95 cho nhóm 4 truy vấn là 25,55 ms với DuckDB và 986,65 ms với Neo4j qua HTTP | Có cài công cụ GPU trong khoảng thử nghiệm. Cần đo lại riêng trước khi kết luận. |

## Tài nguyên và khả năng kiểm tra lại

Đã dọn 143 tệp ZIP trung gian của P1 và P4, tổng kích thước 28,27 GiB. Các số đo và mã băm vẫn được giữ để tính lại thống kê. Một số bản sao trung gian chỉ còn mã băm, cần chạy lại nếu muốn dựng lại nội dung. Nhật ký nằm trong thư mục experiment tại `maintenance_checks/metrics_only_20261222T230631.jsonl`.

Nhóm tăng tốc có ngân sách 16 luồng CPU, 5 GiB RAM trong Docker và GPU RTX 4050. Báo cáo riêng nhóm này vì ngân sách khác nhóm đối chứng 2 CPU. DirectML trên Windows dùng chung bộ nhớ đệm giữa hai chế độ để kiểm tra kết quả ghép bài, không dùng thời gian này để xếp hạng.

- [DirectML trên Windows](../benchmark/results/w4_dml_assignments_20261222.json) cho kết quả gán sự kiện trùng với CPU ở cả 3.228 bài trong từng chế độ. Batch 48 giờ có 1.496 sự kiện và Streaming 24 giờ có 1.518 sự kiện. Hai chế độ dùng hai mốc đối chiếu riêng.
- [CUDA trong Docker](../benchmark/results/cuda_probe_20261222.json) tạo đủ 3.170 vector hữu hạn từ bộ W4. Đã xác nhận CUDA đứng đầu danh sách bộ thực thi và Polars nhận đủ 16 luồng.

## P1 · Tách ảnh hưởng của cửa sổ thời gian

[Kiểm tra chéo trên W4](../benchmark/results/p1_w4_windows_v2_20261222.json) cho thấy Batch và Streaming gán giống nhau trên toàn bộ 3.228 bài khi dùng cùng cửa sổ 24 giờ hoặc cùng cửa sổ 48 giờ. Ở cả hai chế độ, mở rộng từ 24 lên 48 giờ đưa thêm 22 bài vào nhóm chờ duyệt. Cả 49 cặp bài cùng sự kiện vẫn giữ nguyên. Cần nhãn thủ công để đánh giá cửa sổ nào chính xác hơn.

## P4 · Đo tải kết thúc lúc 00 giờ 56 ngày 23/12

Mỗi cấu hình chạy 5 lần với cùng 10.000 tin theo lịch 50 tin/giây. Tất cả các lượt đều xác nhận đủ 10.000 tin. [Độ trễ công bố](../benchmark/results/p4_pressure_lag_v3_20261223.json) được tính theo lịch gửi. Bảng ghi trung vị của từng chỉ số.

| Cấu hình | Đã hiển thị ở giây 200 | Chờ hiển thị | Thời gian thêm để hiển thị hết |
|---|---:|---:|---:|
| Kafka | 6.783 | 3.217 | 114,43 giây |
| Redis gom tối đa 512 tin | 7.554 | 2.446 | 90,66 giây |

Cả hai đã gửi đủ tin ở giây 200 nhưng còn tồn đọng trong luồng xử lý. [Tổng hợp 75 lượt](../benchmark/results/p4_screen_paired_v3_20261223.json) chưa đạt tiêu chí thay Kafka ở tải thông thường. Redis xử lý từng tin đã dừng theo yêu cầu ở 899/10.000 xác nhận trong lần thử tải trước, được ghi riêng và loại khỏi so sánh này.

## P3 và P6 · Kết quả sáng 23/12

[Đo lại truy vấn đồ thị](../benchmark/results/p3_graph_n5_v3_20261223.json) sau khi cài xong công cụ GPU cho trung vị P95 của nhóm 4 truy vấn là 19,96 ms với DuckDB và 852,80 ms với Neo4j qua HTTP. Kết quả bao gồm chi phí gọi HTTP của Neo4j.

[Sáu lượt P6](../benchmark/results/p6_cuda_report_v2_20261223.json) phát lại lịch sử cùng 1.000 tin mỗi lượt, tốc độ 5 tin/giây. Holdout tách các tin khỏi lịch sử. Overlap giữ các tin đó trong lịch sử. [Đối chiếu CPU và CUDA](../benchmark/results/p6_hardware_comparison_20261223.json) xác nhận cả 14 lần công bố có cùng mã băm câu trả lời theo từng mốc. Bảng ghi P95 từ lúc gửi đến lúc đọc được kết quả qua bộ nạp dashboard, tính bằng giây.

| Chiến lược | Dữ liệu | CPU đối chứng | 16 luồng và CUDA |
|---|---|---:|---:|
| Batch | Holdout | 1.439,2 | 1.449,6 |
| Kappa | Holdout | 3.844,5 | 3.000,4 |
| Lambda | Holdout | 3.482,4 | 2.804,9 |
| Batch | Overlap | 1.396,0 | 977,4 |
| Kappa | Overlap | 1.287,1 | 934,2 |
| Lambda | Overlap | 1.306,1 | 867,6 |

Cả 6.000 lượt tin của nhóm tăng tốc vượt 60 giây. Mỗi ô chỉ có một lần chạy. Ngoài GPU, số luồng, cách cấp phát bộ nhớ và thời điểm nạp mô hình cũng thay đổi. Chưa thể tách riêng tác động của GPU hoặc xếp hạng chính thức.

Lượt Batch đầu của phiên bản v1 hết bộ nhớ ở giới hạn 5 GiB. Phiên bản v2 giải phóng bộ nhớ của bước Silver trước khi nạp mô hình CUDA và chạy lại từ đầu. Kappa Holdout mất kết nối theo dõi Docker giữa chừng. Container tiếp tục xử lý và bộ kiểm tra đã xác minh đầu ra khi kết nối lại. Số liệu giám sát bên ngoài bị gián đoạn trong khoảng này.
