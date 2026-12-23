# Tiến độ benchmark kiến trúc ngày 20/12/2026

## P4 · Đối chứng đạt 9/10 lượt lúc 22h14

Đã hoàn tất [vòng ba](../benchmark/results/p4_bulk50_v4_r3_20261220.json), [vòng bốn](../benchmark/results/p4_bulk50_v4_r4_20261220.json) và Redis vòng năm. Kafka đang chạy lượt cuối. Bốn cặp hoàn chỉnh cho trung vị 92,38 tin/giây ở Redis gom lô và 89,84 tin/giây ở Kafka. Đây là số liệu tạm thời cho W2 khi cùng giới hạn 128 tin chờ xác nhận. Cần đủ năm cặp và kiểm tra tải streaming trước khi chốt broker.

## P4 · Tiếp tục đợt đối chứng lúc 21h20

Đã hoàn tất [vòng 1](../benchmark/results/p4_bulk50_v4_r1_20261220.json), [vòng 2](../benchmark/results/p4_bulk50_v4_r2_20261220.json) và lượt Kafka vòng 3. Ở hai vòng đầu Redis gom lô đạt 94,09 và 90,68 tin/giây, Kafka đạt 88,81 và 89,55 tin/giây. Cả hai cùng giới hạn 128 tin chờ xác nhận và 512 tin mỗi lần đọc.

Lúc 21h12, kiểm tra dung lượng trước lần khởi động Redis vòng 3 phát hiện ổ C còn 5,89 GiB, dưới mức 8 GiB. Máy chưa khởi động broker cho lượt này. Đã chờ toàn bộ tiến trình đo và tiến trình phụ thuộc thoát rồi kiểm tra ZIP, từng bản sao và hậu kiểm của 35 lượt W2. [Biên bản thu hồi](../benchmark/results/w2_cache_release_20261220.json) ghi nhận 105 tệp tạm, khôi phục lại 3 tệp của một lượt thật đúng SHA-256. Còn 102 bản sao giải nén đã được thu hồi, tương đương 11,04 GiB. Các ZIP, dữ liệu nguồn, Silver và kết quả canonical vẫn còn. Có thể khôi phục tệp thiếu bằng `restore_trial_cache.py --restore-missing` khi hệ thống đo nghỉ.

Đã giữ bản ghi lần dừng, xác minh 5 lượt trước và khởi động lại từ lượt 6 với cùng kế hoạch. Có 22 tiến trình chờ phụ thuộc được thiết lập lại dưới tiền tố `capacity_2012`. Ổ C còn 20,12 GiB khi kiểm tra. Những thay đổi khác trên ổ đĩa cũng ảnh hưởng đến số đo dung lượng trống.

## P5 · Hoàn thành 16.800 truy vấn W6 lúc 20h08

[Báo cáo tổng hợp 5 vòng](../benchmark/results/p5_w6_sql_n5_20261220.json) đã kiểm tra 15 lượt, 1.200 bộ truy vấn và 16.800 truy vấn riêng. Từng bộ đọc đúng phiên bản đã chọn trước khi chạy. Không phát hiện kết quả trộn giữa bản cũ và mới khi đổi phiên bản hoặc hoàn tác. Bằng chứng theo [vòng 1](../benchmark/results/p5_w6_sql_r1_20261220.json), [vòng 2](../benchmark/results/p5_w6_sql_r2_20261220.json), [vòng 3](../benchmark/results/p5_w6_sql_r3_20261220.json), [vòng 4](../benchmark/results/p5_w6_sql_r4_20261220.json) và [vòng 5](../benchmark/results/p5_w6_sql_r5_20261220.json).

| Hệ | Đọc lặp 1 máy (s) | 5 máy (s) | 10 máy (s) | 10 máy nhận đủ kết quả sau công bố (s) |
|---|---:|---:|---:|---:|
| DuckDB | 0,067 | 0,373 | 0,814 | 1,653 |
| Spark SQL | 2,798 | 13,222 | 30,042 | 54,279 |
| PrestoDB | 9,786 | 36,653 | 75,504 | 146,112 |

Ba cột đọc lặp dùng trung vị 5 giá trị p95 theo lượt cho một bộ 14 truy vấn. Với tối đa 10 máy khách và một bộ cho mỗi máy ở mỗi giai đoạn, p95 theo lượt là thời gian chậm nhất trong nhóm. Cột cuối tính từ khi đổi xong phiên bản đã dựng sẵn, bao gồm chờ các lượt đọc trước hoàn tất, chưa tính làm mới trình duyệt.

**Đề xuất giữ DuckDB cho truy vấn dashboard trên một máy.** DuckDB có trung vị p95 thấp nhất ở cả 42 tổ hợp truy vấn đọc lặp và mức đồng thời. Với 10 máy khách, chênh lệch theo cặp so với DuckDB có trung vị 29,19 giây cho Spark SQL và 74,65 giây cho PrestoDB. Khoảng bootstrap 95% mô tả lần lượt là 25,92–33,37 và 71,74–94,69 giây. Bộ dữ liệu phục vụ gồm 1.495 sự kiện và 3.227 bài. Cần đánh giá riêng xử lý lịch sử lớn, truy vấn phân tán và các hệ còn lại trong kế hoạch.

Đợt P4 v4 đã bắt đầu với Kafka. Đợt này so sánh Redis và Kafka khi cùng cho phép tối đa 128 tin chờ xác nhận, mỗi lần đọc tối đa 512 tin.

## P5 · Vòng đầu W6 lúc 18h56

[Vòng đầu](../benchmark/results/p5_w6_sql_r1_20261220.json) đã đối chiếu 240 bộ, tổng cộng 3.360 truy vấn trên cùng phiên bản dữ liệu W3. Cả ba hệ trả đúng kết quả trong lúc công bố, sau khi công bố và khi hoàn tác. Mỗi máy khách chạy một bộ 14 truy vấn trong mỗi giai đoạn, vì vậy p95 trong nhóm 1, 5 hoặc 10 máy khách là số lớn nhất của nhóm.

| Hệ | Đọc lặp 1 máy (s) | 5 máy (s) | 10 máy (s) | 10 máy nhận đủ kết quả sau công bố (s) |
|---|---:|---:|---:|---:|
| DuckDB | 0,063 | 0,446 | 0,715 | 1,604 |
| Spark SQL | 2,798 | 18,581 | 26,635 | 46,514 |
| PrestoDB | 8,781 | 42,242 | 72,456 | 127,908 |

Thời gian sau công bố bao gồm chờ các lượt đọc trước kết thúc và đồng bộ máy khách. Chưa tính dựng bản dữ liệu mới và làm mới trình duyệt. DuckDB nhanh nhất ở vòng này trên dữ liệu đã chuẩn hóa của dashboard. Chưa dùng kết quả này để chọn hệ xử lý toàn bộ lịch sử.

## P4 · Hoàn thành 15/15 lượt W2 50.000 tin lúc 18h34

[Báo cáo đủ 5 vòng v3](../benchmark/results/p4_bulk50_n5_v3_20261220.json) và [bằng chứng vòng cuối](../benchmark/results/p4_bulk50_v3_r5_20261220.json) đã được đối chiếu với nhật ký và các bước hậu kiểm. Mỗi lượt commit đủ 50.000 tin, phát lại cùng đầu vào không đổi kết quả. Ở cả 15 lượt, batch và stream đều có 690 bài, 349 sự kiện, 353 bài đã liên kết và 337 bài chờ duyệt.

| Cấu hình | Gửi hết (s) | Xử lý sau gửi (s) | Tổng (s) | Tin/giây | Phát lại riêng (s) |
|---|---:|---:|---:|---:|---:|
| Kafka | 19,00 | 540,46 | 564,26 | 88,61 | 42,54 |
| Redis tối đa 512 tin | 439,23 | 538,32 | 964,68 | 51,83 | 37,50 |
| Redis từng tin | 411,96 | 1.436,33 | 1.729,60 | 28,91 | 889,93 |

Các cột dùng trung vị độc lập nên tổng có thể khác tổng hai cột thành phần. Kafka nhanh hơn Redis gom lô cả 5 vòng. Trung vị chênh lệch theo cặp là 37,80 tin/giây, khoảng bootstrap 95% mô tả từ 28,59 đến 44,54 tin/giây. Redis gom lô phát lại nhanh hơn nhưng cần lưu đầu vào riêng để phát lại dữ liệu đã xác nhận.

Thời gian sau gửi của Kafka và Redis gom lô chỉ lệch 2,14 giây ở trung vị. Phần gửi dùng Kafka cho phép tối đa 128 tin chờ xác nhận, còn Redis chờ từng lệnh. Cần đối chiếu đợt v4 với giới hạn gửi đồng nhất trước khi kết luận về broker. Đã ghi nhận thử nghiệm cục bộ chạy cùng máy ở vòng 2 và 4. Đợt W6 đã bắt đầu với Spark SQL.

## P4 · Đạt 12/15 lượt W2 lúc 17h07

[Vòng bốn v3](../benchmark/results/p4_bulk50_v3_r4_20261220.json) đã qua hậu kiểm. Cả 12 lượt có cùng mã băm đầu vào, nội dung truyền, dữ liệu bổ trợ và kết quả. Batch và stream cùng ghi nhận 690 bài, 349 sự kiện, 353 bài đã gắn và 337 bài chờ duyệt.

| Cấu hình | Vòng 4 (tin/s) | Trung vị 4 vòng (tin/s) | Trung vị ghi nhật ký (s) | Trung vị phát lại (s) |
|---|---:|---:|---:|---:|
| Kafka | 87,32 | 88,47 | 350,44 | 42,22 |
| Redis tối đa 512 tin | 58,73 | 55,28 | 333,85 | 37,93 |
| Redis từng tin | 28,91 | 29,06 | 1.186,40 | 875,14 |

Đã bắt đầu vòng năm với Redis gom lô. Dự kiến đợt v3 hoàn thành lúc 18h25 nếu không gián đoạn. Đợt truy vấn đồng thời W6 sẽ chạy sau khi toàn bộ lượt v3 đạt kiểm tra.

## P4 · Đạt 10/15 lượt W2 lúc 16h35

[Redis từng tin vòng bốn](../benchmark/results/p4_bulk50_redis1_r1_4_20261220.json) đã qua hậu kiểm, đạt 28,91 tin/giây trong 1.729,60 giây. Phát lại 50.000 tin mất 926,36 giây và giữ nguyên kết quả. Bốn vòng dùng cùng nội dung truyền và đều cho 690 bài, 349 sự kiện, 353 bài đã gắn và 337 bài chờ duyệt trên cả hai nhánh. Phần gửi ở vòng bốn diễn ra cùng lúc với kiểm thử DuckDB cục bộ.

Redis gom lô đang chạy lượt 11. Từ thời gian thực tế của các lượt đã hoàn tất, dự kiến đợt v3 xong khoảng 18h24 nếu không gián đoạn. Mốc này chưa gồm các đợt tiếp theo. Ổ C còn 13,21 GiB lúc kiểm tra.

## P5 · Tìm kiếm tiêu đề W3 lúc 15h55

[Thử nghiệm cục bộ](../benchmark/results/p5_search_local_20261220.json) trên bản sao 3.227 bài đã chạy 21 bộ, mỗi bộ có 7 truy vấn tìm kiếm. Cả 7 kết quả ban đầu khớp [bản Elasticsearch trước đó](../benchmark/results/p5_elastic_w3_v7_20261220.json), bao gồm thứ tự bài, chữ hoa, tiếng Việt và ký tự đặc biệt. Đã thử thêm, sửa và rút một bài trong khi một lượt đọc khác vẫn giữ bản cũ. Sau khi rút bài còn đúng 3.227 bài.

Ở lần chạy đầu, kết nối DuckDB mới dùng múi giờ khác với kết nối đối chiếu làm sai chuỗi thời gian. Đã đặt UTC riêng cho từng kết nối của bộ đo và chạy đạt 8 kiểm thử. Không thay đổi dữ liệu nguồn.

Đã xếp [5 cặp đo tìm kiếm](../benchmark/roles/search_series.py) gồm 1.470 truy vấn, tách lượt đầu và 20 lượt lặp, kèm thời gian tạo chỉ mục và thời gian từ ghi dữ liệu tới khi đọc thấy thay đổi. [Bước đối chiếu](../benchmark/roles/search_report.py) kiểm tra kết quả, phiên bản đọc và phạm vi từng lượt. Chưa có tốc độ Elasticsearch mới.

## P5 · Đọc đồng thời khi đổi phiên bản lúc 15h51

[Lượt thử DuckDB cục bộ](../benchmark/results/p5_w6_duckdb_local_20261220.json) trên bản sao W3 đã chạy 80 bộ gồm 1.120 truy vấn. Có 1.495 sự kiện, 3.227 bài, 1.531 liên kết và 1.696 bài chờ duyệt. Mỗi bộ trả về đúng phiên bản trong cả 5 giai đoạn. Các lượt đọc đang chạy khi đổi phiên bản giữ nguyên bản cũ. Lượt tiếp theo nhận bản mới và sau khi hoàn tác nhận lại bản cũ.

| Máy khách đồng thời | Từ lúc đổi xong đến kết quả mới đầu tiên | Đến khi tất cả nhận kết quả mới | Tất cả nhận lại kết quả cũ sau hoàn tác |
|---:|---:|---:|---:|
| 1 | 0,175 s | 0,175 s | 0,076 s |
| 5 | 0,695 s | 0,772 s | 0,325 s |
| 10 | 1,096 s | 1,331 s | 0,719 s |

Đây là một lần kiểm tra chức năng trên Windows. Các số đo gồm thời gian chờ nhóm đọc trước hoàn tất và điều phối máy khách, chưa gồm dựng dữ liệu mới hoặc làm mới trình duyệt. Lượt thử này trùng thời điểm Redis từng tin vòng bốn gửi dữ liệu trên cùng máy. Cần lưu ý khả năng nhiễu khi phân tích phần gửi. Đã chạy đạt 11 kiểm thử và xếp lịch hậu kiểm 1.200 bộ truy vấn của DuckDB, Spark SQL và PrestoDB.

## P4 · Đạt 9/15 lượt W2 lúc 15h48

[Vòng ba v3](../benchmark/results/p4_bulk50_v3_r3_20261220.json) đã qua hậu kiểm. Đối chiếu cả 9 lượt xác nhận cùng mã băm đầu vào, nội dung truyền, dữ liệu bổ trợ và kết quả xử lý. Mỗi nhánh có 690 bài, 349 sự kiện, 353 bài đã gắn, 337 bài chờ duyệt. Redis từng tin đã bắt đầu vòng bốn.

| Cấu hình | Trung vị gửi (s) | Trung vị ghi nhật ký (s) | Trung vị tổng (s) | Trung vị tin/s | Trung vị phát lại (s) |
|---|---:|---:|---:|---:|---:|
| Kafka | 18,92 | 344,16 | 557,87 | 89,63 | 42,54 |
| Redis tối đa 512 tin | 439,23 | 338,20 | 964,68 | 51,83 | 38,36 |
| Redis từng tin | 389,28 | 1.240,62 | 1.711,83 | 29,21 | 860,34 |

Mỗi cột lấy trung vị riêng trên 3 vòng. Kafka gửi nhanh hơn trong cả 3 vòng. Redis gom lô phát lại nhanh hơn trong cả 3 vòng nhưng cần bản đầu vào giữ riêng. Đợt đối chứng cùng giới hạn gửi vẫn đang chờ.

## P4 · Đạt 8/15 lượt W2 lúc 15h29

Kafka vòng ba đã qua hậu kiểm, đạt 89,63 tin/giây trong 557,87 giây. Phát lại mất 39,58 giây và giữ nguyên dữ liệu. Batch và stream cùng cho 690 bài, 349 sự kiện, 353 bài đã gắn và 337 bài chờ duyệt. Đang chạy Redis gom lô vòng ba.

Trong [21 mẫu dung lượng](../benchmark/results/p4_disk_kafka_r3_20261220.json), ổ C dao động từ 12,86 đến 18,40 GiB trống và kết thúc ở 16,23 GiB. Dung lượng cấp phát của ổ ảo Docker và tệp hoán trang Windows giữ nguyên. Các tệp xuất ZIP tăng khoảng 246 MiB. Chưa đủ bằng chứng xác định nguồn biến động còn lại.

Đã kiểm tra [cách đối chiếu lịch sử sau khi thiếu dung lượng](../benchmark/roles/broker_capacity_audit.py). Chỉ chấp nhận gián đoạn có nhật ký xác minh ngưỡng trống trước khởi động, các lượt trước phải giữ nguyên bằng chứng và từng tiến trình phải có bản quan sát riêng. Đã chạy đạt 20 kiểm thử. Tính lại báo cáo 40 lượt W1 và W2 đã hoàn tất cho kết quả không đổi.

## P4 · Đạt 7/15 lượt W2 lúc 15h16

[Ba lượt Redis từng tin](../benchmark/results/p4_bulk50_redis1_r1_3_20261220.json) cùng đầu vào và cùng kết quả ở cả hai nhánh. Mỗi lượt có 690 bài, 349 sự kiện, 353 bài đã gắn và 337 bài chờ duyệt. Lượt thứ ba đạt 29,46 tin/giây trong 1.697,02 giây. Phát lại riêng mất 889,93 giây và giữ nguyên kết quả. Kafka đang chạy lượt thứ 8.

Ổ C còn 12,86 GiB, giảm khoảng 2,89 GiB từ lần kiểm tra lúc 14h37. Mức giảm lớn hơn dung lượng các tệp xuất của một lượt nên dự báo trước đó có thể lạc quan. Chưa xác định toàn bộ nguyên nhân. Vẫn giữ ngưỡng 8 GiB trước mỗi lượt P4 mới.

## Dung lượng · Kiểm tra bản sao tạm lúc 14h37

Ổ C còn 15,75 GiB. Đếm theo dung lượng cấp phát của 36 lượt W2 đã có bản giải nén và báo cáo kiểm tra, tối đa 11,68 GiB thuộc các bản sao nhật ký và kết quả streaming tạm. Cần xác minh từng tệp với ZIP trước khi biết chính xác phần có thể thu hồi. Chưa giải phóng dung lượng.

[Công cụ bảo trì](../benchmark/roles/trial_cache_release.py) mặc định chỉ đọc, giới hạn trong thư mục riêng của lượt W2 50.000 tin hoặc W3 đã qua kiểm tra và giữ nguyên lượt W3 dùng chung. Khi áp dụng cần chỉ định từng lượt và ngưỡng dung lượng trống. Công cụ kiểm tra mã băm ZIP, từng bản sao và bốn báo cáo hậu kiểm. Tệp nguồn, bộ dữ liệu cố định, ZIP, kết quả canonical và Silver vẫn giữ nguyên. Đã xác minh cơ chế từ chối bảo trì trên máy đang đo.

Đã chạy đạt 16 kiểm thử trong thư mục tạm. Thử nghiệm khôi phục tạo lại đúng byte của từng bản sao thiếu, giữ tệp đang có và chỉ khôi phục cờ giải nén sau khi kiểm tra danh sách tệp cùng mã băm các bản sao đã giải phóng.

## P3 · Đối chiếu truy vấn quan hệ W3 lúc 14h34

Đã [kiểm tra dữ liệu W3](../benchmark/results/p3_graph_input_20261220.json) từ bản ZIP Neo4j đã lưu. Ba truy vấn SQL trả về cùng nội dung với kết quả Cypher trước đó, gồm 1.495 dòng theo sự kiện, 10 nhóm quốc gia và 137 nhóm nguồn báo. Truy vấn mới đi từ bài báo qua sự kiện tới địa phương. SQL và phép duyệt độc lập bằng Python trên 1.531 liên kết cùng trả về 747 nhóm theo nguồn, quốc gia, tỉnh và thành phố. Kết quả Cypher của truy vấn mới còn chờ chạy.

Đã kiểm tra cấu hình mạng riêng, ngân sách tổng 2 CPU và 5 GiB cho mỗi phương án. 10 kiểm thử đạt. Đã xếp [5 cặp đo](../benchmark/roles/graph_series_lifecycle.py) đảo thứ tự, mỗi lượt có 4 truy vấn trong một bộ đầu và 20 bộ lặp. Tổng cộng dự kiến 840 lần gọi. Đo thời gian tới khi ứng dụng nhận kết quả, gồm chi phí HTTP cho Neo4j. Báo cáo riêng thời gian khởi động, tạo đồ thị và chuẩn hóa. Kết quả chỉ áp dụng cho truy vấn quan hệ qua giao thức đã đo.

## P4 · Đạt 6/15 lượt W2 lúc 14h31

[Vòng hai v3](../benchmark/results/p4_bulk50_v3_r2_20261220.json) đã kiểm tra đủ 3 cấu hình. Hai nhánh ở cả 3 lượt cùng ghi nhận 690 bài, 349 sự kiện, 353 bài đã liên kết và 337 bài chờ duyệt. Phát lại giữ nguyên kết quả.

| Cấu hình | Gửi hết (s) | Ghi nhật ký sau gửi (s) | Xử lý tiếp (s) | Tổng (s) | Tin/giây | Phát lại riêng (s) |
|---|---:|---:|---:|---:|---:|---:|
| Kafka | 17,91 | 344,16 | 194,32 | 556,39 | 89,87 | 42,54 |
| Redis tối đa 512 tin | 296,36 | 343,11 | 197,94 | 837,40 | 59,71 | 38,37 |
| Redis từng tin | 389,28 | 1.132,17 | 190,38 | 1.711,83 | 29,21 | 860,34 |

Redis gom lô mất thêm 281,01 giây so với Kafka, trong đó 278,45 giây nằm ở khâu gửi. Sau khi gửi hết, thời gian ghi nhật ký của hai cấu hình chỉ lệch 1,05 giây. Cần đợt đối chứng cùng giới hạn 128 tin chờ xác nhận để tách ảnh hưởng của cách gửi. Đã bắt đầu vòng ba với Redis từng tin.

## P4 · Đối chiếu 40 lượt và đạt 5/15 lượt W2 lớn lúc 14h18

[Kết quả đối chiếu](../benchmark/results/p4_screen_regular_bulk10_20261220.json) gồm 15 lượt W1, 15 lượt W2 với 10.000 tin và 10 lượt W2 kiểm soát cách gửi. Bảng so Redis gom lô với Kafka, cả hai đọc tối đa 512 tin. Khoảng 95% mô tả mức cải thiện của Redis theo 5 cặp đo. Số âm nghĩa là Redis kém hơn Kafka.

| Chỉ số | Kafka | Redis gom lô | Cải thiện theo trung vị | Khoảng 95% theo cặp |
|---|---:|---:|---:|---:|
| W1 · p95 gửi đến commit, giây | 2,660 | 2,487 | 6,51% | −30,97% đến 12,74% |
| W1 · p95 lịch phát đến công bố, giây | 5,135 | 5,226 | −1,78% | −60,62% đến 13,59% |
| W2 · Redis chờ xác nhận từng tin, tin/s | 85,86 | 68,53 | −20,19% | −41,14% đến −19,55% |
| W2 · cả hai chờ tối đa 128 tin, tin/s | 86,29 | 88,27 | 2,30% | −9,02% đến 5,28% |

Chưa có cơ sở đổi Kafka theo ngưỡng 15% ở chỉ số chính W1. Khi cho phép nhiều tin chờ xác nhận, chênh lệch tốc độ W2 thu hẹp rõ rệt. Hai đợt chạy ở thời điểm khác nhau và chính sách ghi bền vẫn khác nhau. Đã xếp lịch đối chiếu đủ 80 lượt khi có kết quả W1 áp lực và W2 lớn.

Lượt Redis từng tin vòng hai đã qua hậu kiểm, đạt 29,21 tin/giây trong 1.711,83 giây. Phát lại mất 860,34 giây. Cả hai nhánh giữ 690 bài và 349 sự kiện. Kafka đã bắt đầu lượt thứ 6.

## Dung lượng và khôi phục bản lưu lúc 13h41

[Dự báo theo dung lượng cấp phát thực tế](../benchmark/results/space_forecast_20261220.json) dùng 4 lượt P4 đã xác minh và một lượt W3 Polars. Lúc đo ổ C còn 19,55 GiB. Một lượt P4 chiếm 686–698 MiB. Một lượt W3 dự kiến cần 2.548 MiB nếu các bản sao được giải nén độc lập.

| Đợt | Lượt còn lại | Lượt dự kiến đủ chỗ khởi động | Dung lượng bổ sung tích lũy để qua ngưỡng |
|---|---:|---:|---:|
| P4 v3 · 50.000 tin | 11 | 11 | 0 |
| P4 v4 · đối chứng cách gửi | 10 | 6 | 2,08 GiB |
| P1 W3 · 238.106 bài | 10 | 0 | 31,69 GiB |

Dự báo giả định giữ toàn bộ bản giải nén, lấy mẫu lớn nhất của từng nhóm và kiểm tra ngưỡng trước mỗi lượt. Docker, các đợt xen kẽ và ứng dụng khác có thể làm ổ đĩa đầy sớm hơn. Chưa hạ ngưỡng an toàn hoặc dọn dữ liệu.

[Khôi phục thử](../benchmark/results/cache_restore_rehearsal_20261220.json) từ ZIP của một lượt Kafka W1 vào thư mục tạm cho kết quả 5/5 tệp DuckDB trùng SHA-256 với bản gốc. [Công cụ khôi phục](../benchmark/roles/restore_trial_cache.py) chỉ tạo tệp thiếu và từ chối ghi đè. Đã chạy đạt 11 kiểm thử về dung lượng, khôi phục và bảo vệ bản lưu. Phép thử này chưa chứng minh mọi bản ZIP đều khôi phục được.

## P4 · Chuẩn bị W5 lúc 13h37

Đã kiểm tra cấu hình Docker Compose và chạy đạt 18 kiểm thử cho [bộ đối chiếu W5](../benchmark/roles/broker_updates.py), cơ chế xác nhận theo lô và giao nhận Redis. Đã đọc lại bản lưu Kafka `P0-updates-polars-125142-70e96b` và xác minh 5 thông điệp, 7 trạng thái. Ba lượt đối chiếu mới trên Kafka, Redis từng tin và Redis gom lô đang chờ sau W1 áp lực.

| Trạng thái | Phiên bản | Số tin đã xác nhận | Bài tai nạn còn trong Gold |
|---|---:|---:|---:|
| Bài đầu | 1 | 1 | 1 |
| Cập nhật cùng URL | 2 | 2 | 1 |
| Bài đến muộn về cùng vụ | 3 | 3 | 2 |
| Rút bài đầu khỏi nhóm tai nạn | 4 | 4 | 1 |
| Bản cũ đến sau | 4 | 5 | 1 |
| Phát lại cả 5 tin | 4 | 5 | 1 |
| Khởi động lại và sửa kết quả lỗi | 4 | 5 | 1 |

Redis cần bản sao đầu vào để phát lại sau khi đã xác nhận. Bài thử này giữ 5 thông điệp trong bộ nhớ phía gửi. Việc khôi phục sau khi mất cả nguồn phát cần được đánh giá riêng.

## P4 · Đạt 4/15 lượt W2 lúc 13h32

Lượt `P4-redis512-bulk-3e0dad9d78b4` đã qua hậu kiểm. Hai nhánh cùng có 690 bài, 349 sự kiện, 353 bài đã liên kết và 337 bài chờ duyệt. Phát lại 50.000 tin mất 38,37 giây và giữ nguyên kết quả. Redis từng tin đã bắt đầu vòng hai.

Redis gom lô đạt 59,71 tin/giây trong 837,40 giây. Thời gian gửi giảm từ 715,99 xuống 296,36 giây so với vòng một, còn thời gian sau gửi gần như giữ nguyên (538,32 và 541,05 giây). Cần đối chiếu các vòng còn lại và bài đo kiểm soát cách gửi trước khi xếp hạng.

## P4 · Tồn đọng sau 200 giây lúc 13h26

[Đối chiếu 15 lượt W1](../benchmark/results/p4_regular_lag_20261220.json) trên 1.000 tin ở 5 tin/giây. Trong cả 15 lượt, producer đã bắt đầu gửi đủ 1.000 tin trước giây 200. Bảng dùng trung vị của 5 lượt cho từng cột. Thời điểm công bố là khi hệ thống xuất bản danh mục cho dashboard, chưa bao gồm thời gian trình duyệt tải lại.

| Cấu hình | Đã công bố | Đã gửi, chờ công bố | Thời gian thêm để công bố hết |
|---|---:|---:|---:|
| Kafka | 985 | 15 | 4,14 giây |
| Redis gom tối đa 512 tin | 980 | 20 | 4,07 giây |
| Redis từng tin | 163 | 837 | 1.659,66 giây |

Hai cấu hình gom lô có kết quả gần nhau ở mức tải này. Redis từng tin mất thêm gần 28 phút để công bố hết. Cách gom lô thay đổi cùng cấu hình nên chưa thể quy toàn bộ chênh lệch cho broker.

Đã xếp 15 lượt W1 với 10.000 tin ở 50 tin/giây và bước [đối chiếu tồn đọng](../benchmark/roles/broker_lag.py) sau khi hoàn tất. Chưa có số đo của đợt này.

## P3 · Thử ngắt tiến trình ghi DuckDB lúc 13h23

[Kết quả W5 trên bản sao W3](../benchmark/results/p3_duckdb_w5_local_20261220.json) gồm 3.227 bài, 1.495 sự kiện, 1.531 liên kết và 1.696 bài chờ duyệt. Ba lần ngắt trước commit đều giữ bản cũ. Ngắt sau commit giữ bản mới và thử gửi lại không tạo dữ liệu trùng. Sau khi sửa rồi thu hồi thay đổi, số liệu trở về ban đầu. Mã băm tệp nguồn không đổi.

Đã chạy đạt 7 kiểm thử. Đã xếp lịch đối chiếu DuckDB và PostgreSQL trong môi trường riêng. Phép thử cục bộ chỉ kiểm tra tính đúng khi tiến trình ghi bị ngắt. Trong lúc thử, Redis đang xử lý lượt 4/15 của P4 v3 trên cùng máy, cần lưu ý khi phân tích thời gian lượt này.

## P4 · Đạt 3/15 lượt W2 lúc 13h15

[Vòng đầu đợt v3](../benchmark/results/p4_bulk50_v3_r1_20261220.json) đã qua kiểm tra tham chiếu, Gold, phục vụ và giao diện. Đã đối chiếu cùng 50.000 thông điệp, tính lại thời gian từ các mốc ghi nhật ký và xác minh phát lại giữ nguyên dữ liệu. Mỗi nhánh của cả ba cấu hình có 690 bài, 349 sự kiện, 353 bài đã liên kết và 337 bài chờ duyệt. Redis gom lô đang chạy vòng hai.

| Cấu hình | Gửi hết (s) | Ghi nhật ký sau gửi (s) | Xử lý tiếp (s) | Tổng (s) | Tin/giây | Phát lại riêng (s) |
|---|---:|---:|---:|---:|---:|---:|
| Kafka | 18,92 | 387,63 | 205,04 | 611,59 | 81,75 | 44,52 |
| Redis tối đa 512 tin | 715,99 | 338,20 | 200,13 | 1.254,31 | 39,86 | 38,36 |
| Redis từng tin | 415,48 | 1.244,52 | 202,26 | 1.862,26 | 26,85 | 857,74 |

Phần xử lý sau ghi nhật ký dao động từ 200 đến 205 giây. Redis từng tin mất nhiều thời gian nhất ở bước ghi nhật ký và phát lại. Hai cấu hình Redis cùng dùng cách gửi đồng bộ nhưng chênh lệch thời gian gửi lớn. Chưa kết luận broker thắng từ một vòng đo.

## P4 · Thử nghiệm phục hồi có bản sao lúc 12h52

Đã kiểm tra cấu hình Compose và chạy đạt 20 kiểm thử cho các bộ điều phối, thứ tự giao tin và điều kiện phục hồi. Đã xếp hai lượt W1 sau đợt W3 và thêm bước [đối chiếu nhật ký](../benchmark/roles/replication_report.py). Các cụm có bản sao chưa chạy thật.

| Kịch bản | Điều kiện cần xác nhận trên 1.000 tin |
|---|---|
| [Redis List, máy chính và một bản sao](../benchmark/roles/redis_recovery_lifecycle.py) | Xác nhận ghi AOF trên cả hai máy. Sau khi consumer thoát và máy chính khởi động lại, nhận lại 512 tin đã ghi nhưng chưa ACK. Ngắt máy chính lần nữa, chuyển bản sao thành máy chính bằng lệnh và ghi 487 tin còn lại. |
| [Kafka ba broker](../benchmark/roles/kafka_replicated.py) | Ba bản sao, tối thiểu hai bản đồng bộ. Ngắt leader sau 513 tin, xác nhận bầu leader khác và tiếp tục ghi 487 tin. Khởi động lại broker cũ, chờ đủ ba bản đồng bộ, dùng nhóm consumer thứ hai đọc đủ 1.000 tin. |

Hai bài thử dùng mạng Docker riêng trên cùng một máy. Bước cuối đối chiếu thứ tự, nội dung và dữ liệu đã ghi với [Kafka một broker](../benchmark/results/p4_kafka_fault_w1_v7_20261220.json). Redis chuyển vai trò bằng lệnh chủ động. Kết quả không đủ chứng minh tự động chuyển đổi khi mất cả máy vật lý. Các lượt này tách khỏi bảng tốc độ một máy chủ.

## P1 · Chuẩn bị 5 cặp W3 lúc 12h44

Đã xếp lịch `w3_space_audit_v1`, `p1_full_history_v1` và `p1_full_history_summary_v1` sau W4. Cả ba bước còn chờ. Mỗi cặp gồm Polars và Spark batch khởi động lạnh, đổi thứ tự qua các vòng. Mỗi lượt dùng Kafka thử nghiệm với 1 CPU và 768 MiB RAM, worker có 2 CPU và 5 GiB RAM. Trước khi chạy, hệ thống kiểm tra đúng container, phiên bản ảnh Docker và dung lượng trống ít nhất 14,53 GiB. Nếu không đạt, lượt đo dừng trước khi khởi động broker.

Lượt Polars cũ `P1-bulk-polars-182129-908b15` mất 3.056,43 giây gồm 4,89 giây chuẩn bị, 90,86 giây gửi và 2.960,67 giây xử lý đến công bố. Đây là mốc kiểm tra đầu ra riêng, không gộp với 10 lượt mới. Mỗi lượt mới phải ghi đủ 238.106 tin, xác nhận 238 bản ghi cách ly, đối chiếu 237.868 bài hợp lệ, phát lại không đổi kết quả và qua kiểm tra Silver, Gold, phục vụ và giao diện.

Kiểm kê sơ bộ 174 thư mục thử nghiệm có cả bản lưu và bản giải nén cho thấy các tệp DuckDB giải nén chiếm khoảng 18,8 GiB. Đây là dung lượng đang dùng. Cần đối chiếu từng tệp với bản lưu để biết phần nào có thể khôi phục. [Bộ kiểm kê](../benchmark/roles/verified_cache_inventory.py) chỉ đọc và đã xác minh thử 5 tệp của một lượt. Chưa giải phóng dung lượng. Các bài kiểm thử cho bộ điều phối W3, phép tính thời gian và xử lý bản sao đã đạt 11/11.

## P1 · Đối chiếu dữ liệu W3 và W4 lúc 12h37

[Đối chiếu bằng mã bài](../benchmark/results/p1_w3_w4_inputs_20261220.json) cho thấy W4 lấy 3.228 bài từ ảnh chụp Silver, còn W3 dựng lại từ dữ liệu đầu vào và đưa 3.227 bài vào cả hai nhánh Gold. Hai tập chung 3.223 bài. Chín bài khác nhau đều còn trong Silver, không bị mất khi truyền.

| Thay đổi khi dựng lại W3 | Số bài |
|---|---:|
| Áp dụng nhãn duyệt từ chưa chắc chắn sang tai nạn | 4 |
| Áp dụng nhãn duyệt từ tai nạn sang chưa chắc chắn | 4 |
| Giữ nhãn tai nạn nhưng đánh dấu trùng | 1 |

Giữ nguyên tập đầu vào đã đóng băng của mỗi phép đo. Không dùng chênh lệch số sự kiện giữa W3 và W4 để đánh giá riêng thuật toán ghép sự kiện. Bản lưu và bản đã giải nén của lượt W3 Polars cũ chiếm khoảng 2,49 GiB. Bộ chạy W3 hiện kiểm tra dung lượng trống tối thiểu 14,53 GiB trước khi đo.

## P1 · Chọn ứng viên đo W3 lúc 12h36

Đã đối chiếu [150 lượt P1](../benchmark/results/p1_processor_screen_20261220.json) bằng [mã kiểm tra](../benchmark/roles/processor_finalists.py). Có 70 lượt W1 và 80 lượt W2. Mỗi ô là trung vị của 5 lượt, tính theo giây. W1 đo p95 từ gửi đến kết quả phục vụ ở tải 5 tin/giây. W2 tính cả thời gian khởi động bộ xử lý. Dấu gạch ngang chỉ phép đo không có trong đợt này.

| Đợt | Bộ xử lý | W1 lạnh | W1 ấm | W2 10.000 | W2 50.000 |
|---|---|---:|---:|---:|---:|
| Đầu | Polars | 9,30 | 5,06 | 121,44 | 560,32 |
| Đầu | Spark batch | 12,43 | 7,96 | 134,23 | 575,47 |
| Đầu | Spark Structured Streaming | 13,01 | 13,46 | 134,52 | 579,93 |
| Đầu | Flink | 38,99 | 39,28 | 136,41 | 584,91 |
| Đầu | Hadoop | — | — | 135,56 | 606,24 |
| Bổ sung | Polars | 5,07 | 4,55 | 112,37 | 521,45 |
| Bổ sung | Kafka Streams | 29,40 | 27,88 | 126,50 | 540,71 |
| Bổ sung | Storm | 52,17 | 49,91 | 139,17 | 555,31 |

Chọn Polars và Spark batch vào vòng thử W3. Polars có trung vị thấp nhất ở cả hai đợt. Spark batch có độ trễ gần Polars nhất trong các phương án thay thế và chậm hơn khoảng 2,7% ở W2 50.000. Kafka Streams chậm hơn Polars khoảng 3,7% ở W2 50.000 trong đợt bổ sung, độ trễ W1 cao hơn nhiều. So từng ứng viên với Polars trong cùng đợt vì thời gian của chính Polars đã thay đổi giữa hai đợt. Spark Structured Streaming có một lượt W1 ấm vượt 60 giây.

Chưa có kết quả đối đầu W3 để quyết định triển khai. Dự kiến cần thêm dung lượng cho bản lưu lịch sử trước khi chạy. Lúc 12h33 ổ C còn 23,32 GiB. Riêng hai lượt P4 50.000 đầu tiên của đợt v3 dùng khoảng 688 và 686 MiB trên đĩa, gồm cả bản lưu và dữ liệu đã giải nén để kiểm tra.

## P1 · Đối chiếu từng bài W4 lúc 12h31

Đã đọc lại hai cơ sở dữ liệu DuckDB trong bản lưu của lượt thăm dò. [Kết quả đối chiếu 3.228 bài](../benchmark/results/p1_w4_pilot_assignments_20261220.json) cho thấy 1.533 bài được ghép giống nhau, 1.673 bài cùng chờ duyệt và 22 bài chỉ streaming tạo sự kiện. Hai nhánh đồng ý ở cả 49 cặp bài được xếp chung vụ. Toàn bộ chênh lệch về số vụ đến từ 22 sự kiện một bài.

| Lý do streaming tạo sự kiện mới | Số bài |
|---|---:|
| Độ tương đồng thấp | 12 |
| Không tìm được ứng viên | 9 |
| Bằng chứng về vụ việc mâu thuẫn | 1 |

Batch xếp cả 22 bài vào nhóm ghép chưa chắc chắn. Trong số này, 12 bài có tín hiệu từ điểm tương đồng đạt ngưỡng xét duyệt 0,6, 2 bài có địa điểm chung và 8 bài có cả hai tín hiệu. Với 12 bài, mọi ứng viên kích hoạt duyệt đều cách hơn 24 giờ. Với 10 bài còn lại, ít nhất một ứng viên nằm trong 24 giờ. Chưa thể quy toàn bộ chênh lệch cho cửa sổ thời gian hoặc kết luận nhánh nào đúng nếu thiếu nhãn đối chứng.

Đã xếp bước tổng hợp 10 cặp đo độc lập. Bộ kiểm tra tách thay đổi bài đại diện khỏi thay đổi thành viên cùng vụ, kiểm tra kết quả giữa các vòng, tính riêng trung vị và khoảng tin cậy bootstrap cho từng chế độ bộ nhớ đệm.

## P4 · Hai lượt đạt kiểm tra lúc 12h27

Đợt `p4_bulk50_n5_v3` đã hoàn thành 2/15 lượt. Cùng 50.000 thông điệp, cả hai lượt đã qua kiểm tra dữ liệu tham chiếu, phục vụ, giao diện và Gold. Mỗi nhánh trả về 690 bài, 349 sự kiện, 353 bài có liên kết và 337 bài chờ duyệt. Redis từng tin đã bắt đầu.

| Cấu hình | Gửi hết tin (giây) | Từ lúc gửi hết đến khi hoàn tất (giây) | Tổng (giây) | Tin/giây |
|---|---:|---:|---:|---:|
| Kafka | 18,92 | 592,67 | 611,59 | 81,75 |
| Redis tối đa 512 tin | 715,99 | 538,32 | 1.254,31 | 39,86 |

Trong cặp này, chênh lệch chủ yếu nằm ở thời gian gửi. Sau khi gửi hết, Redis hoàn tất sớm hơn 54,34 giây. Cần đủ các vòng và đối chứng cùng giới hạn tin chờ xác nhận trước khi lựa chọn broker.

## P1 · Tách phép đo ghép sự kiện W4 lúc 12h20

Lượt thăm dò `P0-matching-121511-ee37ed` dùng 3.228 bài Silver đủ điều kiện. Hai nhánh cùng chạy trong một tiến trình. Streaming chạy trước, batch có thể dùng lại các vector đã tính nên thời gian của cặp này chưa đủ để so tốc độ độc lập.

| Nhánh | Thời gian thăm dò | Sự kiện | Bài đã gắn | Bài chờ duyệt |
|---|---:|---:|---:|---:|
| Streaming | 464,61 giây | 1.518 | 1.555 | 1.673 |
| Batch | 67,07 giây | 1.496 | 1.533 | 1.695 |

Đã xếp `p1_w4_isolated_n5_v1` sau P6. Mỗi cặp chạy hai tiến trình riêng, đảo thứ tự qua các vòng. Có 5 cặp khởi động lạnh và 5 cặp nạp trước mô hình bằng một văn bản ngoài tập đo. Bộ nhớ đệm tệp của hệ điều hành được giữ nguyên. Mỗi lượt lưu ánh xạ từ bài đến bài đại diện của sự kiện và các bài chờ duyệt. Dùng quy tắc hiện hành của từng nhánh với cửa sổ chính 24 giờ cho streaming và 48 giờ cho batch. Chênh lệch số vụ chưa cho biết nhánh nào chính xác hơn.

## P6 · Đối chiếu giữa các mô hình

Đã xếp `p6_mixed_report_v1` sau sáu lượt thử. Bộ kiểm tra sẽ tính lại độ trễ từ mốc phát và đọc, đối chiếu từng bài, thương vong, liên kết và hàng chờ tại các mốc có cùng tập dữ liệu. Ba kiểm thử bổ sung đã đạt, gồm trường hợp đánh tráo liên kết mà tổng số bài và số sự kiện không đổi. Kiểm tra cấu trúc liên kết cũng đã đạt trên 21 kết quả W5 lưu từ đợt trước.

## P6 · Lượt thử W3 và W1 lúc 12h12

Đã xếp sáu lượt `p6_mixed_serving_v1` sau kiểm tra W5. Mỗi mô hình chạy một lần với 1.000 tin trùng và một lần với 1.000 tin đã tách khỏi lịch sử. Bộ phát độc lập gửi 5 tin/giây. Các lượt này chưa chạy, chưa đủ cơ sở xếp hạng.

| Mô hình | Cách xử lý thử nghiệm | Số lần công bố mỗi lượt |
|---|---|---:|
| Batch | Chờ đủ lịch sử và tin mới rồi tạo Gold | 1 |
| Lambda | Nạp lịch sử và ghi nhật ký tin mới song song. Áp dụng từng phần tin mới đã xác minh lên bản sao lịch sử, theo thứ tự | 3 |
| Kappa | Dùng cùng một đường ghi nhật ký và tạo kết quả cho lịch sử và từng phần tin mới | 3 |

Lambda và Kappa công bố ở cuối lịch sử, sau 512 tin mới và sau đủ 1.000 tin. Cả ba dùng cùng quy tắc ghép sự kiện theo 48 giờ về trước. Khi dữ liệu đổi, bộ thử xây dựng lại kết quả từ trạng thái hiện tại. Khi tin lặp giữ nguyên phiên bản dữ liệu, bộ thử dùng lại Gold và yêu cầu dashboard xác nhận mốc mới. Đây là giới hạn của phép thử vì phần ghép sự kiện vẫn tính lại trên toàn bộ dữ liệu khi có thay đổi.

Đã chạy đạt 12 kiểm thử P6 trên máy. Trong đó, bài kiểm tra mốc mới với Gold không đổi sử dụng dữ liệu mô phỏng. Lượt Docker sẽ kiểm tra 237.868 bài hợp lệ, 238 bản ghi cách ly và đối chiếu nội dung nhật ký với lần nạp tuần tự. Độ trễ tính từ lúc phát tin đến khi hàm đọc dashboard trả dữ liệu đã đối chiếu, gồm cả thời gian chờ giữa các lần đọc.

## P6 · Kiểm tra dữ liệu dashboard khi đổi phiên bản

Đã xếp đợt `p6_w5_dashboard_v1` sau bước đối chiếu journal. Với mỗi mô hình Batch, Lambda và Kappa, một luồng đọc độc lập sẽ gọi `read_dashboard_database` qua con trỏ thử nghiệm ở cả 7 lần công bố W5, kể cả lúc sửa lỗi mà vị trí cuối nhật ký không đổi. Luồng ghi chờ xác nhận của luồng đọc trước khi công bố phiên bản kế tiếp.

Bộ kiểm tra đối chiếu bài báo, sự kiện, liên kết và hàng chờ duyệt với Gold. W5 hiện có hàng chờ duyệt rỗng, nên trường hợp sai lý do duyệt mới được kiểm tra trên mẫu riêng. Thời gian ghi nhận bao gồm việc kiểm tra tệp và chờ lần đọc kế tiếp, chưa bao gồm trình duyệt. Đây là kiểm tra chức năng. Chưa có kết quả đo 21 lần công bố trên Docker.

## P4 và P6 · 12h03

Lượt Kafka `P4-kafka-bulk-7e45ae00c223` của đợt v3 đã qua kiểm tra tham chiếu, Gold, phục vụ dữ liệu và giao diện. Ghi đủ 50.000 tin trong 611,59 giây (81,75 tin/giây), phát lại giữ nguyên kết quả. Batch và stream đều có 690 bài, 349 sự kiện, 353 bài đã liên kết và 337 bài chờ duyệt. Đây là lượt đầu trong 15 lượt của v3. Thời gian kiểm tra sau chạy được tính riêng.

Sau ba đợt dưới đây, `p6_replay_paced_v1` sẽ phát W1 ở tốc độ 5 tin/giây trong lúc nạp W3. Đợt `p6_replay_compare_v1` sẽ đối chiếu dấu vân tay dữ liệu đầu vào, nội dung đã lưu và trạng thái của 1.000 tin với [kết quả tuần tự](../benchmark/results/p6_replay_ledger_v7_20261220.json). Độ trễ được tính lại từ biên nhận ghi DuckDB của lần phát đồng thời. Cả hai đợt còn chờ. Độ trễ hiển thị trên dashboard cần đo riêng.

## P4 · Chạy lại W2 lúc 11h48

Lúc 07h00, Docker báo `unexpected EOF` ở lượt Redis gom lô thứ hai. Hai đợt phụ thuộc dừng trước khi đo. Giữ riêng ba kết quả vòng đầu bên dưới để tham khảo và loại lượt bị ngắt khỏi thống kê.

Đã xác nhận Kafka và worker đang chạy ở đầu đợt mới. Để giữ cùng điều kiện đo sau gián đoạn, đợt mới bắt đầu lại từ vòng một. Ba đợt chạy tuần tự, mỗi đợt chỉ bắt đầu khi đợt trước qua kiểm tra.

| Đợt | Khối lượng | Trạng thái lúc 11h48 |
|---|---|---|
| `p4_bulk50_n5_v3` | 5 vòng × 3 cấu hình × 50.000 tin | Đang đo Kafka vòng 1 |
| `p5_w6_sql_n5_v2` | 15 lượt DuckDB, Spark SQL và Presto khi đổi phiên bản dữ liệu | Chờ |
| `p4_bulk50_n5_v4` | 5 cặp Kafka và Redis với cùng giới hạn 128 tin chờ xác nhận | Chờ |

## P4 · Hoàn thành vòng đầu W2 50.000 tin lúc 06h56

Đã hậu kiểm [3/15 lượt của đợt gửi ban đầu](../benchmark/results/p4_bulk50_r1_20261220.json). Cả ba cấu hình cùng ghi nhận 690 bài tai nạn, 349 sự kiện, 353 liên kết và 337 bài chờ duyệt trong mỗi nhánh. Đã xác nhận đủ 50.000 tin và phát lại không đổi phiên bản. Vòng hai bắt đầu với Redis gom lô.

| Cấu hình | Gửi hết (s) | Ghi journal sau gửi (s) | Xử lý sau journal (s) | Tổng (s) | Tin/giây | Phát lại riêng (s) |
|---|---:|---:|---:|---:|---:|---:|
| Kafka | 19,852 | 351,527 | 200,319 | 571,698 | 87,459 | 52,793 |
| Redis tối đa 512 tin | 638,771 | 345,736 | 195,759 | 1.180,266 | 42,363 | 37,685 |
| Redis từng tin | 307,501 | 1.113,261 | 193,550 | 1.614,312 | 30,973 | 842,977 |

Ở cặp đầu, phần xử lý sau khi gửi xong mất 551,85 giây với Kafka và 541,50 giây với Redis gom lô. Thời gian gửi của hai cấu hình Redis chênh 331,27 giây dù dùng cùng producer đồng bộ. Chưa thể quy chênh lệch tổng thời gian cho broker. Đã xếp riêng năm cặp với cùng giới hạn 128 tin chờ xác nhận để đo ảnh hưởng của cách gửi.

## P5 · Thiết kế W6 đọc đồng thời khi đổi phiên bản

[Kịch bản SQL](../benchmark/roles/w6_sql.py) đã xếp sau đợt W2 50.000 tin đầu tiên. DuckDB, Spark SQL và PrestoDB mỗi hệ chạy 5 lượt, xoay thứ tự hệ thống và nhóm 1, 5, 10 người đọc. Dự kiến 1.200 bộ gồm 16.800 truy vấn. Phiên bản mới được chuẩn bị trước khi đo. Phép thử kiểm tra thao tác đổi phiên bản trong lúc đọc, không đo thời gian xây dựng phiên bản mới đồng thời với truy vấn.

[Mỗi phiên đọc](../benchmark/roles/query_generations.py) chọn một phiên bản cho cả bộ 14 truy vấn. Ở giai đoạn đổi phiên bản, mọi người đọc hoàn tất truy vấn đầu rồi chờ cập nhật trước khi gửi 13 truy vấn còn lại. Toàn bộ kết quả phải khớp phiên bản đã chọn. Bộ kế tiếp phải thấy phiên bản mới, bộ cuối phải thấy phiên bản cũ sau khi quay lại. Khoảng chờ đồng bộ được tính trong độ trễ toàn bộ bộ truy vấn, tách khỏi thời gian từng câu SQL.

Chỉ nhóm đầu mỗi lượt mở trong tiến trình mới. Với tối đa 10 mẫu mỗi nhóm và giai đoạn, p95 theo hạng gần nhất bằng giá trị lớn nhất. [Bộ tổng hợp](../benchmark/roles/w6_report.py) kiểm tra đủ lượt, thứ tự đối chiếu, mã băm dữ liệu, cấu hình, truy vấn và kết quả trước khi so sánh. Chưa có kết quả W6 cho cả ba hệ.

## P4 · Đủ 5 cặp W2 với tối đa 128 tin chờ xác nhận lúc 05h36

[Kết quả 10 lượt bổ sung](../benchmark/results/p4_bulk10_n5_v8_20261220.json) giữ cùng dữ liệu và mức đọc tối đa 512 tin. Phía Redis dùng pipeline, phía Kafka dùng các yêu cầu gửi bất đồng bộ. Cả hai đều giới hạn 128 tin chờ xác nhận. Mỗi lượt đã commit đủ 10.000 tin, phát lại không đổi phiên bản và qua bốn kiểm tra đầu ra. Mỗi nhánh có 140 bài tai nạn, 70 sự kiện, 70 liên kết và 70 bài chờ duyệt.

| Cấu hình | Tổng thời gian trung vị (s) | Khoảng thời gian (s) | Tin/giây trung vị | Gửi (s) | Xử lý sau gửi (s) | Phát lại riêng (s) |
|---|---:|---:|---:|---:|---:|---:|
| Kafka | 115,89 | 114,51–118,81 | 86,29 | 3,65 | 112,32 | 7,59 |
| Redis pipeline | 113,29 | 111,30–125,86 | 88,27 | 2,41 | 110,88 | 5,57 |

Redis nhanh hơn ở 4/5 cặp. Trung vị chênh lệch tổng thời gian theo cặp, lấy Redis trừ Kafka, là −2,61 giây. Khoảng bootstrap 95% mô tả từ −5,88 đến +11,35 giây bao gồm 0. Ở vòng ba Redis gửi mất 10,49 giây, tổng thời gian dài hơn Kafka 11,35 giây.

Khi Redis gửi đồng bộ từng tin, Kafka nhanh hơn ở cả 5 cặp. Khi Redis dùng pipeline, lợi thế này không còn rõ. Vì vậy cần nêu cách gửi và chính sách ghi bền khi báo cáo. Redis phục hồi bằng cách nạp lại dữ liệu nguồn, Kafka đọc lại log lưu sẵn. Đợt W2 50.000 tin bắt đầu với cấu hình gửi ban đầu.

## P6 · Đối chiếu journal W3 và W1 lúc 05h01

[Hai cách phát lại](../benchmark/results/p6_replay_ledger_v7_20261220.json) cùng kết thúc ở 237.868 bài hợp lệ, 238 bản ghi cách ly và cùng mã băm dữ liệu bài. Khi phát lại cả W3 rồi đưa thêm W1, cả 1.000 tin đều được ghi nhận không đổi. Khi tách W1 khỏi lịch sử rồi đưa vào sau, cả 1.000 tin đều tạo bài mới. Mở lại journal và phát lại 1.000 offset cuối không làm thay đổi dữ liệu. Bài này kiểm tra tuần tự. Còn phải đo thời gian đến dashboard khi lịch sử và tin mới chạy đồng thời.

## P6 · Đối chiếu W5 lúc 04h57

[Ba cách phát lại](../benchmark/results/p6_replay_w5_v7_20261220.json) cùng cho kết quả Gold đã kiểm tra tại bảy mốc gồm bản đầu, sửa bài, tin đến muộn, rút bài, bản cũ đến sau, chèn lỗi trích xuất và sửa lỗi. Bản cũ đưa mốc đọc từ 4 lên 5 nhưng giữ phiên bản nội dung ở 4. Đã thử mở lại khi bản mới chưa công bố và từ chối ghi đè bằng phiên bản cũ. Bài kiểm chứng dùng chung cửa sổ 48 giờ và chưa đo hiệu năng toàn kiến trúc.

## P5 · Elasticsearch lúc 04h56

[Chỉ mục 3.227 tiêu đề](../benchmark/results/p5_elastic_w3_v7_20261220.json) hoàn tất sau 6,18 giây gồm tạo chỉ mục, nạp và kiểm tra số dòng. Tìm chuỗi con “tai nạn” khớp 144 tiêu đề và “crash” khớp 1.555 tiêu đề. Kết quả và thứ tự khớp DuckDB, kể cả chữ hoa và ký tự đặc biệt. Phiên đọc cũ giữ dữ liệu nhất quán. Phiên mới thấy thay đổi sau 0,35 giây khi thêm, 0,77 giây khi sửa và 0,82 giây khi xóa. Mỗi thao tác mới có một mẫu.

## P4 · Phục hồi Kafka lúc 04h54

[Phép thử Kafka một nút](../benchmark/results/p4_kafka_fault_w1_v7_20261220.json) ngắt consumer lần lượt trước và sau giao dịch journal. Ở lần thứ hai, journal đã ghi 513 tin và Kafka mới xác nhận 1 tin. Sau khi khởi động lại broker, consumer nhận lại đúng 512 tin đã ghi, xử lý tiếp 487 tin mới rồi xác nhận đủ 1.000. Nhóm consumer độc lập đọc lại đủ 1.000 tin. Mã băm nội dung và thứ tự đều khớp đối chứng.

Trong bài thử hết thời gian chờ phía ứng dụng, tin đầu vẫn đến Kafka. Gửi lại tạo thêm một offset. Journal có hai lần giao, một bài và một phiên bản nội dung. Kết quả này chỉ kiểm tra việc xử lý trùng trong ứng dụng và khởi động lại một broker. Chưa kiểm tra mất nút trong cụm có bản sao.

## P5 · Đối chiếu PrestoDB lúc 04h52

[PrestoDB 0.291-852eb0d](../benchmark/results/p5_presto_w3_v7_20261220.json) đã khớp DuckDB ở 1.495 sự kiện, 3.227 bài, 1.531 liên kết và 1.696 bài chờ duyệt. Hai lượt chạy đều khớp giá trị và thứ tự của 14 truy vấn. Tổng thời gian thực thi 14 câu lệnh là 15,06 giây lần đầu và 11,16 giây lần hai, chưa gồm khởi động và nạp bảng. Dữ liệu dùng bộ nhớ, ngày và thời gian UTC được lưu dạng chuỗi ISO. Đây là kiểm chứng chức năng với một máy khách.

## P3 · Cassandra và HBase đã qua kiểm chứng W3 lúc 04h45

[Cassandra 4.1.7](../benchmark/results/p3_cassandra_w3_20261220.json) và [HBase 2.6.1-hadoop3](../benchmark/results/p3_hbase_w3_20261220.json) đều qua ba bước gồm ngắt tiến trình ghi có chủ đích, kiểm tra phiên bản công bố và đọc lại sau khi khởi động lại dịch vụ. Hai hệ thống cho cùng số bản ghi trên từng nhánh.

| Nhánh | Bản ghi gốc | Sự kiện theo ngày | Sự kiện theo tỉnh và tháng | Liên kết bài và sự kiện | Bài chờ xét duyệt |
|---|---:|---:|---:|---:|---:|
| Batch | 12.673 | 1.495 | 1.495 | 1.531 | 1.696 |
| Stream | 12.717 | 1.517 | 1.517 | 1.553 | 1.674 |

Hai cột sự kiện là hai cách lưu cùng tập sự kiện để truy vấn. Mỗi nhánh có dữ liệu tham chiếu riêng. Các phép thử chạy trên một nút, chưa đánh giá khả năng chịu mất nút hoặc xếp hạng tốc độ dưới tải đồng thời.

HBase cần cho phép worker truy cập ZooKeeper trên mạng Docker riêng, chờ máy chủ sẵn sàng trước khi tạo bảng và chờ bảng hệ thống sau khi khởi động lại. Đã lưu log các lần lỗi, kiểm thử thao tác chờ và chạy lại đủ ba bước sau khi sửa.

## P4 · Hoàn thành W2 10.000 tin lúc 04h29

[Kết quả 15 lượt W2](../benchmark/results/p4_bulk10_n5_v1_20261220.json) bao gồm các lần phát lại và hậu kiểm. Mỗi lượt commit 10.000 tin, sau đó phát lại cùng 10.000 offset mà không tăng phiên bản dữ liệu. Hai nhánh đều ghi nhận 140 bài tai nạn, 70 sự kiện, 70 bài gắn sự kiện và 70 bài chờ duyệt trong cả 15 lượt.

| Cấu hình | Tổng thời gian trung vị (s) | Khoảng thời gian (s) | Tin/giây trung vị | Gửi (s) | Xử lý sau gửi (s) | Phát lại riêng (s) |
|---|---:|---:|---:|---:|---:|---:|
| Kafka | 116,47 | 115,45–121,54 | 85,86 | 4,10 | 112,41 | 7,54 |
| Redis tối đa 512 tin | 145,93 | 144,77–206,50 | 68,53 | 33,90 | 111,85 | 5,84 |
| Redis từng tin | 356,96 | 291,01–452,49 | 28,01 | 34,22 | 325,36 | 274,10 |

Các cột trung vị tính riêng. Thời gian phát lại nằm ngoài tổng thời gian. Kafka nhanh hơn Redis gom lô trong cả năm vòng. Trung vị chênh lệch theo cặp là 30,48 giây, với khoảng bootstrap 95% mô tả từ 28,30 đến 84,95 giây. Phần gửi chênh 29,55 giây theo cặp. Sau khi gửi, Redis gom lô nhanh hơn 0,56 giây theo trung vị chênh lệch, khoảng từ −6,30 đến +3,51 giây nếu lấy Redis trừ Kafka. Chờ phép đo bổ sung với 128 tin cùng chờ xác nhận để tách ảnh hưởng của cách gửi.

Các báo cáo trung gian của [vòng hai](../benchmark/results/p4_bulk10_r2_20261220.json), [vòng ba](../benchmark/results/p4_bulk10_r3_20261220.json) và [vòng bốn](../benchmark/results/p4_bulk10_r4_20261220.json) giữ nguyên số liệu từng lượt.

## P3 · Khôi phục hàng đợi

Lần đầu mở báo cáo Cassandra bị lỗi giới hạn đường dẫn tệp tạm trên Windows trước khi khởi động dịch vụ. Đã chuyển thao tác ghi tệp báo cáo sang đường dẫn mở rộng, kiểm thử ở độ dài 260 ký tự và tiếp tục từ Cassandra. Các lượt W1 và W2 đã hoàn tất được giữ nguyên.

## P4 · Vòng đầu W2 lúc 03h14

[Ba lượt đầu W2](../benchmark/results/p4_bulk10_r1_20261220.json) đều commit 10.000 tin. Mỗi lượt đã phát lại 10.000 offset và giữ nguyên phiên bản dữ liệu. Batch và stream cùng có 140 bài tai nạn, 70 sự kiện, 70 bài đã gắn và 70 bài chờ duyệt.

| Cấu hình | Gửi hết (s) | Ghi journal sau gửi (s) | Xử lý sau journal (s) | Tổng (s) | Tin/giây | Phát lại riêng (s) |
|---|---:|---:|---:|---:|---:|---:|
| Kafka | 3,939 | 67,305 | 50,297 | 121,541 | 82,276 | 7,593 |
| Redis tối đa 512 tin | 95,196 | 61,287 | 50,012 | 206,496 | 48,427 | 5,842 |
| Redis từng tin | 53,281 | 347,327 | 51,881 | 452,489 | 22,100 | 297,646 |

W2 gửi xong mới bắt đầu đọc. Tổng thời gian gồm gửi, ghi journal rồi chạy đến khi hoàn thành xử lý và xác nhận. Thời gian phát lại được đo riêng. Kafka đọc lại từ log, Redis List phải nạp lại từ dữ liệu đã đóng băng.

Ở vòng một, Redis gom lô mất thêm 91,257 giây cho phần gửi so với Kafka. Redis chờ xác nhận từng lệnh ghi với AOF always. Kafka dùng acks=all trên một nút và cho phép chờ kết quả của tối đa 128 tin cùng lúc. Cả hai Redis đều dùng cùng cơ chế gửi nhưng thời gian gửi chênh tới 41,915 giây giữa hai lượt. Cần xem đủ năm vòng để đánh giá biến động.

Đã xếp thêm [năm cặp thử nghiệm](../benchmark/roles/pipeline_trial.py) dùng tối đa 128 tin chưa xác nhận cho cả hai producer và 512 tin mỗi lần đọc. Redis dùng pipeline với từng lệnh kiểm tra offset và mã băm như trước. Sẽ báo riêng kết quả của đợt này. Cách ghi bền của hai dịch vụ vẫn khác nhau.

## P4 · Hoàn thành W1 1.000 tin lúc 02h51

[Báo cáo đủ 15 lượt](../benchmark/results/p4_regular_n5_20261220.json) đã qua hậu kiểm. Mỗi cấu hình chạy 5 lần, mỗi lần phát 1.000 tin với tốc độ mục tiêu 5 tin/giây. Mọi lượt đều commit đủ 1.000 tin. Cả batch và stream ghi nhận 14 bài tai nạn, 8 sự kiện, 8 bài đã gắn và 6 bài chờ duyệt.

Bốn cột thời gian là trung vị của năm giá trị p95 theo lượt, đơn vị giây. Cột cuối cộng số tin vượt 60 giây từ lúc gửi đến lúc hiển thị trên dashboard.

| Cấu hình | Gửi → journal | Lịch phát → journal | Gửi → dashboard | Lịch phát → dashboard | Tin trên 60 giây |
|---|---:|---:|---:|---:|---:|
| Kafka | 2,660 | 2,903 | 5,126 | 5,135 | 0/5.000 |
| Redis tối đa 512 tin | 2,487 | 2,760 | 5,115 | 5,226 | 0/5.000 |
| Redis từng tin | 1.536,386 | 1.536,386 | 1.539,235 | 1.539,235 | 4.687/5.000 |

So theo từng cặp vòng, lấy Redis gom lô trừ Kafka rồi tính trung vị, chênh lệch p95 journal là +0,095 giây và p95 dashboard là +0,210 giây. Khoảng bootstrap 95% mô tả lần lượt là [−0,339, +2,121] và [−0,885, +2,827] giây. Cả hai đều chứa 0. Trung vị của hiệu từng cặp và hiệu của hai trung vị tính riêng có thể khác dấu. Dữ liệu W1 chưa đủ để kết luận một trong hai broker nhanh hơn ổn định.

Ở [vòng bốn](../benchmark/results/p4_regular_r4_20261220.json), Kafka và Redis gom lô có p95 dashboard lần lượt 5,126 và 4,737 giây. Vòng năm tăng lên 10,228 và 13,055 giây. Độ trễ gửi lớn nhất so với lịch ở Redis gom lô vòng năm là 10,082 giây. Giữ cả năm vòng vì chưa xác định được nguyên nhân. Độ trễ Redis từng tin bao gồm chi phí công bố dashboard sau từng tin nên chỉ dùng để đánh giá cấu hình cũ.

W2 đã bắt đầu với Kafka trên 10.000 tin. Còn phải đo tải cao, khả năng phục hồi và phát lại trước khi quyết định thay broker.

## P6 · Kiểm tra dữ liệu phát lại W3 và W1 lúc 01h23

[Kết quả đối chiếu đầu vào](../benchmark/results/p6_replay_input_audit_20261220.json) cho thấy cả 1.000 mã bài W1 đều nằm trong W3. Từng trường dữ liệu thô cũng giống nhau sau khi sắp đúng thứ tự. Vì vậy cần hai phép thử riêng.

| Phép thử | Tin lịch sử | Tin đến trong lúc phát lại | Tổng lượt giao | Mã bài mới |
|---|---:|---:|---:|---:|
| Phát lại W3 nguyên vẹn | 238.106 | 1.000 | 239.106 | 0 |
| Tách W1 ra khỏi lịch sử rồi phát sau | 237.106 | 1.000 | 238.106 | 1.000 |

Cả hai dự kiến kết thúc với 237.868 mã bài hợp lệ và 238 bản ghi cách ly. [Bộ chia dữ liệu](../benchmark/roles/replay_inputs.py) chỉ thay đổi luồng đọc khi thử nghiệm, giữ nguyên các tệp W3 và W1. [Bộ đo](../benchmark/roles/replay_clock.py) yêu cầu xác nhận đã xử lý đến đúng offset trước khi tính độ trễ, kể cả khi bài đã có trong phiên bản cũ.

Đã kiểm tra trên dữ liệu nhỏ việc mở lại journal, phát lại offset cũ và đối chiếu lỗi từng bản ghi. [Phép kiểm chứng toàn bộ journal](../benchmark/roles/replay_ledger.py) đang chờ sau W5. Thời gian kiểm chứng tuần tự này không dùng để xếp hạng kiến trúc.

## P4 · Ba vòng W1 lúc 01h19

Đã hậu kiểm 9/15 lượt. [Kết quả vòng ba](../benchmark/results/p4_regular_r3_20261220.json) ghi nhận cùng 1.000 tin đã commit, 14 bài tai nạn, 8 sự kiện, 8 bài đã gắn và 6 bài chờ duyệt cho cả ba cấu hình ở batch và stream.

| Cấu hình | p95 journal (giây) | p95 dashboard (giây) | Lần xuất dashboard |
|---|---:|---:|---:|
| Kafka | 2,429 | 5,073 | 112 |
| Redis tối đa 512 tin | 2,721 | 6,582 | 109 |
| Redis từng tin | 1.602,022 | 1.604,370 | 1.001 |

Kafka có độ trễ thấp hơn Redis gom lô ở hai trong ba vòng. Chờ hai vòng còn lại trước khi ước tính chênh lệch theo cặp. Riêng W1 dự kiến xong lúc 02h51 theo trung vị thời gian chu kỳ đã quan sát.

## P6 · Chuẩn bị kiểm chứng W5

[Bài kiểm chứng](../benchmark/roles/replay_w5.py) đã xếp sau Elasticsearch. Ba cách phát lại cùng dùng phép ghép chỉ xét quá khứ trong 48 giờ. Batch đọc lại từ đầu, Lambda lấy mốc của nhánh lịch sử và áp dụng các tin sau mốc vào bản sao, Kappa tiếp tục từ phiên bản đã xuất và phát lại từ đầu khi đổi phiên bản thuật toán. Cả ba tái tạo Gold từ trạng thái bài đã hợp nhất. Phép thử này kiểm tra tính đúng của kết quả ở từng mốc. Thử nghiệm đồng thời với tải W3 và W1 còn ở phía sau.

Hai kiểm thử cục bộ đã xác nhận [cơ chế đổi phiên bản](../benchmark/roles/replay_generations.py) giữ bản sửa khi tin cũ đến sau, phát hiện thay đổi lịch sử và từ chối công bố phiên bản đã lỗi thời. Chưa có kết quả chạy toàn bộ W5 với mô hình thật.

## P4 · Hai vòng W1 lúc 00h32 giờ Việt Nam

Đã kiểm chứng 6/15 lượt của đợt 1.000 tin, tốc độ 5 tin/giây. Vòng ba đang chạy Redis từng tin. [Vòng một](../benchmark/results/p4_regular_r1_20261219.json) và [vòng hai](../benchmark/results/p4_regular_r2_20261220.json) có số liệu từng lượt. Các độ trễ trong bảng là p95 tính bằng giây.

| Cấu hình | Journal vòng 1 | Journal vòng 2 | Dashboard vòng 1 | Dashboard vòng 2 | Số lần xuất dashboard vòng 2 |
|---|---:|---:|---:|---:|---:|
| Kafka | 2,393 | 2,803 | 4,905 | 5,971 | 111 |
| Redis tối đa 512 tin | 2,487 | 2,474 | 5,115 | 5,086 | 114 |
| Redis từng tin | 1.451,262 | 1.536,386 | 1.453,798 | 1.539,235 | 1.001 |

Kafka có p95 thấp hơn Redis gom lô ở vòng một và cao hơn ở vòng hai. Cần đủ năm vòng để đánh giá chênh lệch. Redis từng tin xuất dashboard thường xuyên hơn nhiều, với tối đa 836 tin đã bắt đầu gửi và chưa ghi xong journal trong vòng hai. Độ trễ này bao gồm cả thời gian chờ xử lý trong luồng A2.

Cả ba cấu hình ở vòng hai đã commit 1.000 tin cùng mã băm dữ liệu đầu vào. Batch và stream cùng ghi nhận 14 bài tai nạn, 8 sự kiện, 8 bài đã gắn sự kiện và 6 bài chờ xét duyệt.

## Các bài kiểm chứng đã xếp hàng

Sau W1 và W2 10.000 tin là Cassandra, HBase, PrestoDB, [phục hồi Kafka](../benchmark/roles/kafka_recovery.py) và [Elasticsearch](../benchmark/roles/elastic_probe.py). Các hàng đợi sau phụ thuộc vào kết quả kiểm chứng của hàng đợi trước.

- Kafka thử dừng consumer trước và sau khi ghi journal, khởi động lại broker, đọc lại qua nhóm độc lập và gửi lại sau khi ứng dụng hết thời gian chờ. Phép thử cuối dùng thời gian chờ phía ứng dụng ngắn hơn thời gian producer gom tin.
- Elasticsearch đối chiếu tìm kiếm chuỗi con bằng tiếng Anh và tiếng Việt, phân trang, ký tự đặc biệt, tính nhất quán của phiên đọc và thời gian thấy thay đổi khi thêm, sửa, xóa bài. Chỉ lập chỉ mục riêng cho dữ liệu phục vụ tìm tiêu đề.

Các phép thử mới đã qua kiểm thử cục bộ. Chưa có kết quả chạy trên dịch vụ thật cho hai bài này. Xem thêm [báo cáo ngày 19/12](benchmark_progress_2026_12_19.md).
