# Tiến độ benchmark kiến trúc ngày 19/12/2026

## P4 · Mốc 23h54 giờ Việt Nam

Đã hậu kiểm 4/15 lượt W1. Lượt thứ năm dùng Redis xử lý từng tin, đã ghi nhận 203 bản dashboard trong lúc kiểm tra. Mỗi lượt gửi 1.000 tin với tốc độ 5 tin/giây. Các số bên dưới là p95 từng lượt, chưa đủ 5 vòng để xếp hạng.

| Cấu hình | Vòng | Từ lúc gửi đến journal (giây) | Đến khi thấy trên dashboard (giây) |
|---|---:|---:|---:|
| Kafka | 1 | 2,393 | 4,905 |
| Redis tối đa 512 tin | 1 | 2,487 | 5,115 |
| Redis từng tin | 1 | 1.451,262 | 1.453,798 |
| Redis tối đa 512 tin | 2 | 2,474 | 5,086 |

[Bộ ước tính](../benchmark/roles/broker_progress.py) dùng trung vị thời gian từng cấu hình từ lúc bắt đầu đến khi dừng broker, gồm cả đóng gói và hậu kiểm. Ước tính lúc 23h52 cho riêng W1 là khoảng 02h49 ngày 20/12. Kafka và Redis từng tin mới có một mẫu hoàn chỉnh cho mỗi cấu hình.

## P5 · Xếp lịch đối chiếu PrestoDB

Sau HBase, hàng đợi `p5_presto_w3_v1` sẽ chạy [bộ kiểm chứng PrestoDB](../benchmark/roles/presto_probe.py) trên dữ liệu Gold W3. Bộ kiểm chứng so toàn bộ dòng của bốn bảng với DuckDB, giữ cả số lần lặp, rồi so thứ tự và giá trị của 14 truy vấn trong hai lượt. Bộ nhớ của Presto lưu ngày và thời điểm UTC dưới dạng chuỗi ISO. Phép thử này chưa đánh giá kiểu ngày giờ gốc, độ bền dữ liệu hay tải đồng thời.

Ba kiểm thử cục bộ đã qua, gồm phân trang, xử lý lỗi, chuyển SQL và phát hiện sai thứ tự. Phần chuyển SQL được thử bằng DuckDB trên dữ liệu nhỏ. Chưa có kết quả từ dịch vụ PrestoDB thật.

## P3 · Chuẩn bị Cassandra và HBase

Đã xếp lịch `p3_cassandra_w3_v1` và `p3_hbase_w3_v1` sau hai đợt đo broker W1 và W2. Chưa có kết quả từ hai dịch vụ này. [Cassandra](../benchmark/roles/serving_cassandra.py) chạy một nút với hệ số sao chép 1. [HBase](../benchmark/roles/serving_hbase.py) dùng chế độ độc lập, ZooKeeper tích hợp và tệp cục bộ. Cả hai dùng ngân sách 1 CPU và 2,5 GiB cho dịch vụ, 1 CPU và 2,5 GiB cho worker.

[Bộ kiểm tra chung](../benchmark/roles/wide_facts.py) lưu dữ liệu gốc theo từng bảng hoặc khung nhìn rồi tạo bốn bản phục vụ truy vấn. Hai bảng sự kiện dùng ngày đăng đầu tiên theo giờ Việt Nam và cặp tỉnh–tháng. Hai bảng còn lại tra bài theo mã sự kiện và tra yêu cầu xét duyệt theo trạng thái. Kết quả được đối chiếu bằng SQL độc lập trên DuckDB. Hệ số tăng số dòng và số byte logic so với dữ liệu đầu vào bao gồm các khung nhìn đã có, chưa tính cơ chế lưu vật lý, chỉ mục nội bộ hoặc sao chép.

Ba [kiểm thử cục bộ](../tests/test_role_wide_facts.py) đã đạt trên dữ liệu mẫu. [Kịch bản chạy thật](../benchmark/roles/wide_probe.py) dừng tiến trình sau khi ghi bảng dữ liệu gốc và bảng theo ngày, kiểm tra phiên bản cũ vẫn đọc được, thử công bố bằng phiên bản lỗi thời, rồi kiểm tra lại hai nhánh Gold W3 sau khi khởi động lại dịch vụ.

## P2 · Hoàn thành 5 cặp phát lại trên 50.000 bài

[Kết quả đầy đủ](../benchmark/results/p2_layout_replay_50k_n5_20261219.json) đã qua kiểm tra nghiệp vụ, Gold, lớp phục vụ và giao diện. Cả 10 lượt đều có 690 bài vào matching ở mỗi nhánh, 353 bài gắn với 349 sự kiện và 337 bài chờ xét. Đọc lại 50.000 bản ghi cùng offset giữ nguyên kết quả. Các vòng dùng lại cùng tập đầu vào.

| Vòng | Cục bộ (giây) | HDFS (giây) | HDFS trừ cục bộ (giây) |
|---|---:|---:|---:|
| 1 | 585,49 | 599,60 | +14,11 |
| 2 | 589,83 | 591,93 | +2,10 |
| 3 | 598,71 | 586,02 | −12,69 |
| 4 | 588,89 | 587,91 | −0,99 |
| 5 | 578,80 | 596,93 | +18,13 |
| Trung vị từng cột | 588,89 | 591,93 | +2,10 |

Hai trung vị toàn luồng cách nhau 3,03 giây, tương đương khoảng 0,51% thời gian HDFS. Trung vị của năm chênh lệch theo cặp là 2,10 giây. Cục bộ nhanh hơn ở ba vòng và HDFS nhanh hơn ở hai vòng. Riêng khâu đọc và kiểm tra tệp có trung vị 0,40 giây trên ổ cục bộ và 1,88 giây trên HDFS. Bước kết nối lần lượt mất dưới 0,001 giây và 1,49 giây. Phần lớn thời gian nằm ở xử lý sau khi đọc.

**Tiếp tục dùng Parquet cục bộ làm đối chứng trên một máy.** Cách này giảm thời gian đọc, ghi và số dịch vụ phải vận hành. Kết quả toàn luồng chưa cho thấy lợi thế tốc độ ổn định, cũng chưa đo HDFS nhiều máy. Thử nghiệm dùng bản lưu riêng, chưa thay kho Bronze đang vận hành.

Lần kiểm tra Bronze cũ đầu tiên dừng trước khi đọc dữ liệu do kiểm tra dung lượng trên thư mục chưa tồn tại. Đã sửa thứ tự khởi tạo, bổ sung kiểm thử với thư mục cha chưa tồn tại và khởi chạy lại từ bước này. Các hàng đợi tiếp theo dùng hậu tố `v2` để giữ riêng dấu vết lần lỗi.

## P4 · Đang đo lặp độ trễ ghi journal

Lúc 22h59, [đợt đo W1](../benchmark/roles/broker_series.py) bắt đầu với 1.000 bài phát ở mức 5 bài/giây. Năm vòng gồm Kafka, Redis List tối đa 512 và Redis List từng bài. Mỗi lượt chạy một broker 1 CPU, 1 GiB và một worker 2 CPU, 5 GiB. [Bộ đo](../benchmark/roles/broker_timing.py) ghi thời điểm hàm lưu journal trả về sau COMMIT, độ trễ so với lịch phát và số bài đã gửi nhưng chưa ghi xong. Độ trễ đến lần công bố đầu tiên được báo riêng. Mỗi bản công bố cũ được lưu trong kho nén sau khi kết thúc đo và kiểm tra lại mã băm.

Đã chạy 200 kiểm thử bằng `python -m unittest discover -s tests -p "test_role*.py"`, tất cả đều đạt. Các kiểm thử này không thay thế hậu kiểm từng lượt thực tế.

[Vòng W1 đầu tiên](../benchmark/results/p4_regular_r1_20261219.json) đã qua hậu kiểm cả ba cấu hình. Đã tính lại phân vị từ mẫu thời gian theo từng bài và xác nhận mã băm thông điệp giống nhau. Cùng tập 1.000 bài có 14 bài vào matching, 8 bài gắn vào 8 sự kiện và 6 bài chờ xét ở mỗi nhánh. Mẫu W1 này khác tập 500 bài W0 đã chọn nhiều trường hợp tai nạn để kiểm tra chức năng.

| W1 vòng đầu | p95 gửi đến commit journal | p95 gửi đến công bố đầu tiên | Đỉnh số bài đã gửi nhưng chưa commit |
|---|---:|---:|---:|
| Kafka | 2,393 giây | 4,905 giây | 56 |
| Redis tối đa 512 | 2,487 giây | 5,115 giây | 60 |
| Redis từng bài | 1.451,262 giây | 1.453,798 giây | 835 |

Thời gian toàn luồng là 205,51 giây với Kafka, 204,27 giây với Redis tối đa 512 và 1.777,35 giây với Redis từng bài. A2 công bố dashboard lần lượt 118, 113 và 1.001 lần. Với Redis từng bài, sau khi producer gửi hết vẫn mất thêm 1.577,54 giây để xử lý xong. Trường hợp này phản ánh cả chính sách công bố và gom lô của A2. Hai cấu hình cùng giới hạn 512 mới là cặp so sánh chính. Chưa quyết định thay broker từ một vòng. Lúc 23h46 đang chạy vòng hai. Đã xếp lịch 15 lượt W2 trên 10.000 bài sau khi W1 hoàn thành các bước kiểm tra.

## P3 · Hoàn thành kiểm chứng DynamoDB Local

[Kết quả DynamoDB Local 2.5.2](../benchmark/results/p3_dynamo_kv_20261219.json) đã qua kiểm chứng trong môi trường riêng. [Bộ kiểm tra](../benchmark/roles/dynamo_probe.py) so từng khóa và giá trị với bảng DuckDB tương đương trên các bảng và khung nhìn Gold của cả hai nhánh W3. Cả 12.673 dòng batch và 12.717 dòng streaming khớp dữ liệu trước và sau khi khởi động lại dịch vụ. Tổng dòng bao gồm các khung nhìn đã được lưu thành bảng.

Sau ba [kiểm thử cục bộ](../tests/test_role_dynamo.py), lượt đầu gặp lỗi mở kết nối SDK. Đã sửa bằng cách đóng client qua `contextlib.closing` rồi chạy lại trong container mới. Tiến trình ghi dừng đột ngột sau một dòng mẫu. Tiến trình mới xác nhận bản dở vẫn ẩn, phiên bản cũ vẫn đọc được và thao tác công bố từ phiên bản lỗi thời bị từ chối. Với bốn bản ghi mẫu (sự kiện, liên kết, tổng hợp, xét duyệt), một điều kiện sai đã hủy toàn bộ giao dịch. [Tác vụ điều phối](../benchmark/roles/dynamo_lifecycle.py) sau đó khởi động lại dịch vụ có kiểm soát và kiểm tra lại hai bộ dữ liệu Gold. Thời gian ghi trong JSON là số đo chẩn đoán một lượt trên trình giả lập, chưa dùng để xếp hạng hoặc suy ra hiệu năng đám mây.

## P4 · Hoàn thành sáu lượt kiểm tra chức năng broker trong A2

[Kết quả W0](../benchmark/results/p4_runtime_w0_20261219.json) của `p4_runtime_w0_v2` đã qua kiểm tra dữ liệu, Gold, lớp phục vụ và giao diện. [Bộ chạy A2](../benchmark/roles/broker_runtime_trial.py) dùng chung 500 bài, Polars, journal, Silver và hai nhánh Gold. Sáu lượt có cùng mã băm thông điệp. Mỗi nhánh có 102 bài đưa vào matching, 53 bài gắn với 52 sự kiện và 49 bài chờ xét. Hai cấu hình Redis dùng cùng adapter đã sửa thứ tự phục hồi. Đối chứng Redis nguyên bản nằm ở bài thử riêng.

| Broker | Batch (giây) | Streaming 5 bài/giây (giây) | Số lần công bố khi streaming | p95 gửi đến công bố đầu tiên (giây) |
|---|---:|---:|---:|---:|
| Kafka, tối đa 512 | 34,29 | 104,97 | 43 | 10,08 |
| Redis List, tối đa 512 | 31,94 | 107,58 | 41 | 9,54 |
| Redis List, từng bài | 38,08 | 1.000,33 | 501 | 830,30 |

Mỗi ô là một lượt kiểm tra chức năng. Khi đọc từng bài, A2 phải xử lý lại và công bố dashboard sau mỗi bài. Sau khi producer gửi hết, cấu hình này còn cần 893,80 giây để hoàn thành. Chênh lệch bao gồm cả chi phí công bố và chính sách gom lô. Đợt đo lặp sẽ bổ sung p95 từ lúc gửi đến lúc ghi journal thành công, tách khỏi độ trễ đến dashboard.

[Bộ đọc Redis](../benchmark/roles/redis_watermark.py) giữ các bài đã đọc trong danh sách chờ cho tới khi A2 gọi commit. Khi chạy lịch sử, nhiều lần đọc cùng thuộc một lần xác nhận sau khi công bố. Khi chạy streaming, A2 xác nhận theo từng lượt xử lý. Kafka giữ bản tin để đọc lại. Với Redis, bài đã xác nhận cần được tạo lại từ tập đầu vào đóng băng và đối chiếu mã băm. Thời gian này được ghi riêng trong `redis_rebuild_s`. Redis bật AOF đồng bộ từng lần ghi, Kafka dùng một replica với acks=all. Hai cấu hình không có cùng bảo đảm khi máy mất điện.

Bốn [kiểm thử mô phỏng](../tests/test_role_watermark.py) và [bài thử Redis thật](../benchmark/roles/broker_watermark_probe.py) đã đạt. Cả hai cấu hình Redis khôi phục đúng thứ tự 1.031 bản ghi, gồm 1.025 bản ghi chưa xác nhận. Xác nhận lặp không gây lỗi và việc phát lại dữ liệu đã thay đổi bị từ chối. Bài thử này tạo lại đối tượng consumer, chưa thay thế kiểm tra dừng đột ngột tiến trình. Chưa có kết quả N5 để xếp hạng broker.

## P5 · Hoàn thành 45 lượt đo truy vấn khi bật và tắt cache

[Kết quả N5](../benchmark/results/p5_cache_n5_20261219.json) từ [lịch đo](../benchmark/roles/cache_series.py) `p5_cache_latency_n5_v2` gồm 3 cấu hình, 1/5/10 máy khách và 5 lần lặp theo thứ tự xáo trộn. Mỗi máy khách dùng kết nối mở sẵn, đọc 62 bộ × 8 truy vấn trên dữ liệu Gold batch đã chuẩn hóa. Tổng cộng 14.880 bộ, tương ứng 119.040 yêu cầu truy vấn, gồm cả yêu cầu trả về từ cache. Tất cả kết quả khớp với phiên bản DuckDB tương ứng.

[Bộ đo](../benchmark/roles/cache_latency.py) kiểm tra từng kết quả với DuckDB, tách lần đọc đầu, 25 lần đọc ấm, chuyển sang phiên bản có thêm sự kiện mẫu, 25 lần đọc ấm tiếp theo và 10 lần buộc đọc lại từ DuckDB bằng khóa riêng. Mức lạnh chỉ áp dụng cho khóa cache. Không xóa cache hệ điều hành. Phép đo chưa bao gồm trình duyệt và thời gian công bố Gold. Ngân sách mỗi cấu hình là 2 CPU và 5 GiB, chia cho worker và dịch vụ cache nếu có.

Năm [kiểm thử cục bộ](../tests/test_role_cache_latency.py) đã đạt. [Bộ tổng hợp](../benchmark/roles/cache_summary.py) tính lại phân vị từ mẫu thô trước khi lấy trung vị của 5 lượt. Bảng ghi p95 của cả bộ 8 truy vấn, đơn vị mili giây. Cột đầu và cột chuyển phiên bản chỉ có một mẫu mỗi máy khách trong mỗi lượt. Với các lượt này, p95 theo hạng gần nhất bằng giá trị lớn nhất.

| Cấu hình | Máy khách | Đọc đầu | Ấm trước cập nhật | Chuyển phiên bản | Ấm sau cập nhật | Khóa mới mỗi lần |
|---|---:|---:|---:|---:|---:|---:|
| DuckDB | 1 | 32,41 | 40,27 | 26,71 | 33,58 | 28,72 |
| Redis | 1 | 55,98 | 6,44 | 37,71 | 5,60 | 46,76 |
| Memcached | 1 | 42,86 | 6,80 | 35,52 | 4,63 | 45,79 |
| DuckDB | 5 | 116,69 | 245,92 | 131,42 | 240,73 | 237,34 |
| Redis | 5 | 317,26 | 121,73 | 321,98 | 141,15 | 476,98 |
| Memcached | 5 | 299,92 | 124,63 | 228,48 | 118,07 | 451,95 |
| DuckDB | 10 | 300,57 | 458,83 | 283,03 | 450,31 | 424,92 |
| Redis | 10 | 654,52 | 186,92 | 664,87 | 200,46 | 954,83 |
| Memcached | 10 | 656,95 | 192,52 | 665,42 | 190,24 | 982,00 |

Ở 10 máy khách, Memcached giảm khoảng 58% p95 khi đọc lặp sau cập nhật so với DuckDB trực tiếp. Redis giảm khoảng 55%. Khi mọi yêu cầu dùng khóa mới, cả hai mất hơn gấp đôi thời gian đọc trực tiếp. Mỗi worker dùng cache có 1 CPU, còn worker trực tiếp có 2 CPU. Tổng ngân sách cố định nên kết quả gồm cả chi phí chia tài nguyên và truyền dữ liệu. Cần đo tỷ lệ trúng cache và tần suất đổi phiên bản thực tế trước khi quyết định tích hợp.

## P2 · Kiểm tra tương thích với Bronze cũ

[Bộ kiểm tra](../benchmark/roles/legacy_bronze.py) gọi trực tiếp `publish_bronze` với checkpoint riêng. Nó dùng bộ tuần tự hóa của A2 và thu thông điệp tại máy, không kết nối Kafka. Mỗi khối tối đa 10.000 thông điệp được chia theo tháng UTC và lưu tối đa 2.048 dòng mỗi tệp Parquet. Cột ngày dùng để phân vùng. Nội dung đầy đủ được giữ dưới dạng JSON trong cột riêng. Kết quả chỉ kiểm chứng khả năng khôi phục thông điệp, không dùng để so tốc độ với bảng Parquet tách cột.

Hai [kiểm thử mẫu](../tests/test_role_legacy_bronze.py) đã đạt. Chúng bao gồm thư mục lịch sử lồng nhau, cập nhật cùng URL, giá trị null, danh sách, Unicode, thứ tự qua nhiều tháng, bỏ qua snapshot đã xử lý, tệp hỏng và xung đột tên.

[Kết quả trên dữ liệu thật](../benchmark/results/p2_legacy_bronze_20261219.json) xác nhận 39.644 thông điệp từ 409 snapshot của 36 nguồn, gồm 205 snapshot lịch sử. Đọc lại 4 khối khớp nội dung và thứ tự. Chạy lại với checkpoint riêng bỏ qua đúng 409 snapshot. Producer A2 sử dụng danh sách nguồn trong `RSS_SOURCES`, nên kết quả này chưa bao phủ `english` và `history_2026`.

[Bài kiểm tra bổ sung](../benchmark/roles/bronze_inventory.py) và [kiểm thử mẫu](../tests/test_role_bronze_inventory.py) đã đạt. [Kết quả kiểm kê](../benchmark/results/p2_bronze_inventory_20261219.json) bao phủ mọi tệp Parquet dưới `data/bronze` tại thời điểm đo. Đã đối chiếu thứ tự, tệp nguồn, số dòng và mã băm của nội dung tuần tự hóa thành JSON sau khi đọc lại từ Parquet phân vùng. Tệp nguồn không thay đổi. Bước này chạy cục bộ, không đưa toàn bộ kho qua Kafka và NLP.

| Loại bản ghi vật lý | Tệp | Dòng |
|---|---:|---:|
| Snapshot theo 36 nguồn A2 | 409 | 39.644 |
| URL phát hiện trong `english/expanded` | 275 | 931.869 |
| Thân bài trong `english/expanded` | 273 | 9.926 |
| RSS tiếng Anh | 485 | 20.648 |
| Tập nguồn tiếng Anh ban đầu | 1 | 393 |
| Lịch sử 2026 | 6.092 | 530.976 |
| Thân bài tai nạn bổ sung năm 2026 | 1.067 | 2.565 |
| **Tổng** | **8.602** | **1.536.021** |

Số dòng gồm cả URL, bản trùng, dòng thiếu ngày và các bản bổ sung thân bài. Không dùng tổng này làm số bài duy nhất hoặc số vụ tai nạn. Hai loại trong `english/expanded` được tách theo tên tệp `discovered.parquet` và `bodies.parquet` trong bản kê chi tiết.

## P2 · Phát lại từ các bản Parquet đã lưu

[Cặp đầu tiên trên 50.000 bài](../benchmark/results/p2_layout_replay_50k_r1_20261219.json) đã qua hậu kiểm lúc 20h02. Ở cả hai nơi lưu, mỗi nhánh batch và stream có 690 bài vào matching, 353 bài gắn với 349 sự kiện và 337 bài chờ xét. Phát lại đủ 50.000 bản ghi cùng offset không làm thay đổi kết quả.

| Nơi lưu | Kết nối (s) | Đọc và kiểm tra tệp (s) | Pipeline (s) | Tổng (s) |
|---|---:|---:|---:|---:|
| Cục bộ | 0,001 | 0,426 | 585,058 | 585,485 |
| HDFS | 1,202 | 1,857 | 596,536 | 599,596 |

Chỉ khoảng 2,63 giây trong chênh lệch 14,11 giây nằm ở khâu kết nối và đọc. Phần còn lại thuộc thời gian xử lý sau khi đọc.

[Cặp thứ hai](../benchmark/results/p2_layout_replay_50k_r2_20261219.json) đã qua hậu kiểm với cùng số liệu nghiệp vụ và không tạo thêm bản ghi khi phát lại. Tổng thời gian là 589,83 giây trên ổ cục bộ và 591,93 giây trên HDFS. Kết nối và đọc trên HDFS chậm hơn 3,50 giây, còn pipeline sau khi đọc nhanh hơn 1,40 giây. Chênh lệch toàn luồng còn 2,10 giây. Lúc 20h29 đang chạy lượt HDFS thứ ba.

Bốn lượt đầu đều ghi cảnh báo FastEmbed về kích thước tệp. Metadata chứa đường dẫn dùng dấu gạch chéo ngược của Windows trong khi worker chạy Linux. Khi tách đường dẫn theo quy tắc Windows, cả năm tệp đều khớp kích thước đã khai báo. Bước khởi động từng lượt cũng kiểm tra mã băm của bảy tệp theo bản kê đã đóng băng. Giữ nguyên cache trong suốt đợt đo.

[Cặp thứ ba](../benchmark/results/p2_layout_replay_50k_r3_20261219.json) đã qua hậu kiểm. HDFS mất 586,02 giây và ổ cục bộ mất 598,71 giây. HDFS mất thêm 2,97 giây để kết nối và đọc, rồi xử lý nhanh hơn 15,66 giây. Trung vị ba vòng là 589,83 giây trên ổ cục bộ và 591,93 giây trên HDFS. Kết quả đảo chiều ở vòng này cho thấy cần tách thời gian đọc khỏi biến động thời gian xử lý khi đánh giá kho lưu trữ. Vòng 4 và 5 chạy ổ cục bộ trước HDFS.

[Hai lượt kiểm tra 500 bài](../benchmark/results/p2_layout_replay_w0_20261219.json) đọc trực tiếp từ 15 tệp trên ổ cục bộ và 15 tệp trên HDFS đã tạo ở đợt thử trước. Bộ đọc kiểm tra checksum, phục hồi thứ tự và so mã băm từng tập trước khi gửi qua Kafka. Cả hai lượt qua kiểm tra nghiệp vụ, Gold, lớp phục vụ và giao diện. Trong cả hai nhánh batch và stream, 53 trong 102 bài được gắn vào 52 sự kiện và 49 bài chờ xét. Khi đọc lại cùng offset, số bản ghi chèn mới và cập nhật đều bằng 0.

Đã bắt đầu 5 cặp đo 50.000 bài trong hàng đợi `p2_layout_replay_v1`. Mỗi cặp sử dụng bản lưu của đúng vòng P2 tương ứng. Tổng thời gian gồm kết nối kho dữ liệu, kiểm tra checksum từng tệp, đọc và phục hồi thứ tự, khởi động luồng và xử lý đến khi công bố bản riêng. So sánh logic độc lập và đóng gói bằng chứng nằm ngoài khoảng đo. Đây là bản lưu của thí nghiệm, chưa kiểm tra toàn bộ định dạng snapshot Bronze cũ trong sản phẩm.

## P2 · Sqoop chuyển dữ liệu giữa PostgreSQL và HDFS

Đã chạy thử 500 bài rồi [đo 5 lượt với 50.000 bài](../benchmark/results/p2_sqoop_50k_20261219.json). Mỗi lượt dùng bảng nguồn, thư mục HDFS và bảng đích riêng. Cả 5 lượt đều khớp cấu trúc bảng, số dòng, giá trị từng trường và mã băm theo thứ tự ban đầu ở cả ba điểm.

| Chiều truyền | Trung vị thời gian | Số bài/giây | MB/giây theo dữ liệu HDFS |
|---|---:|---:|---:|
| PostgreSQL → HDFS | 7,05 giây | 7.096 | 7,39 |
| HDFS → PostgreSQL | 6,76 giây | 7.401 | 7,71 |

Sqoop 1.4.7 chạy MapReduce cục bộ với một mapper, PostgreSQL 16.6 và HDFS 3.5.0 một máy. Mỗi trường văn bản mã hóa riêng bằng Base64 có tiền tố để giữ Unicode, xuống dòng, tab và chuỗi rỗng. SQL NULL có ký hiệu riêng. Khóa số thứ tự cho phép khôi phục thứ tự khi đọc. HDFS chứa 52.068.538 byte mỗi lượt. Thời gian gồm khởi động Java và sinh mã. Chuẩn bị bảng, mã hóa, giải mã và đối chiếu được thực hiện ngoài khoảng đo. Không dùng số này để xếp hạng bộ xử lý hay so trực tiếp với thời gian ghi Parquet.

Lượt chẩn đoán đầu tiên gặp lỗi tương thích khi đọc tham số. Image Sqoop đã ghim Commons CLI 1.6.0 trong classpath riêng để không thay đổi image Hadoop đã đo.

## Mốc 19h20 · Hoàn thành 30 lượt đo kích thước tệp P2

[Số đo 5 vòng, mỗi vòng 6 cấu hình](../benchmark/results/p2_shard_limits_20261219.json) dùng cùng 50.000 bài, phân vùng theo tháng UTC. Giới hạn mỗi nhóm dòng Parquet cố định ở 2.048. Chỉ thay đổi giới hạn số dòng trong một tệp và nơi lưu. Bảng ghi trung vị thời gian theo giây. Đọc theo tháng lấy ba cột của 15.788 bài tháng 11/2026.

| Nơi lưu | Dòng tối đa mỗi tệp | Tổng tệp | Tệp mở theo tháng | Ghi | Đọc toàn bộ lần đầu | Đọc theo tháng | Đọc lại toàn bộ |
|---|---:|---:|---:|---:|---:|---:|---:|
| Cục bộ | 256 | 236 | 62 | 0,2796 | 0,2824 | 0,0464 | 0,3435 |
| Cục bộ | 2.048 | 66 | 8 | 0,1775 | 0,1634 | 0,0184 | 0,2487 |
| Cục bộ | 16.384 | 48 | 1 | 0,1595 | 0,3631 | 0,0161 | 0,2412 |
| HDFS | 256 | 236 | 62 | 64,3301 | 1,9925 | 0,3704 | 1,3358 |
| HDFS | 2.048 | 66 | 8 | 13,2813 | 0,7994 | 0,0943 | 0,6024 |
| HDFS | 16.384 | 48 | 1 | 11,1228 | 0,6673 | 0,0470 | 0,6487 |

Với HDFS một máy, ghi mức 256 dòng mất khoảng 5,8 lần thời gian ghi mức 16.384 dòng. Trên ổ cục bộ, giữ mức 2.048 làm đối chứng khi đo phát lại vì đọc toàn bộ lần đầu nhanh nhất. Mức 16.384 phù hợp để kiểm tra thêm khi ưu tiên ghi và truy vấn theo tháng. Các lần đọc không xóa cache hệ điều hành. Chưa thay cấu hình lưu trữ chính.

Đến mốc này, các hàng đợi đã lên lịch sau khi sửa lỗi Pig và thứ tự SQL đã chạy hết. Các phần còn thiếu gồm Sqoop, phát lại từ tầng lưu trữ qua toàn luồng, các kho NoSQL còn lại, đo broker và cache toàn luồng, so sánh Batch-only/Lambda/Kappa, kiểm chứng tổ hợp và triển khai thử có phương án quay lui.

## Mốc 19h01 · Các bài kiểm tra bổ sung

### P3 · MongoDB, Redis và Neo4j

[Ba bài kiểm tra kho dữ liệu](../benchmark/results/p3_mongo_redis_graph_20261219.json) đã hoàn thành trong môi trường riêng trên một máy.

- MongoDB khớp số bản ghi ở từng bảng và khung nhìn của hai nhánh Gold. Với giao dịch mẫu nhiều tài liệu, thay đổi chưa commit được giữ ẩn, thay đổi sau commit đọc được ở phiên mới và lỗi ràng buộc kích hoạt hoàn tác.
- Redis bật AOF với chế độ đồng bộ mỗi lần ghi. Dữ liệu đã xác nhận vẫn đọc đúng sau khi dừng đột ngột và khởi động lại cùng container. Lỗi thực thi một lệnh trong `EXEC` không hoàn tác các lệnh khác đã chạy. Cơ chế công bố theo phiên bản đã giữ ẩn dữ liệu ghi dở và từ chối công bố phiên bản lỗi thời.
- Neo4j khớp dữ liệu và kết quả truy vấn với SQL đối chứng. Kiểm tra hoàn tác giao dịch đạt. Cần đo lặp lại để đánh giá hiệu năng.

### P4 · Redis List và thứ tự phục hồi

[Bài kiểm tra broker](../benchmark/results/p4_p5_controls_20261219.json) ghi nhận **Redis List cũ không giữ được thứ tự sau phục hồi**. Tin 0 đang chờ xác nhận, hai tin 1 và 2 đến sau. Khi khôi phục tin 0, consumer nhận theo thứ tự 1, 2, 0. Dù đủ tin, cách cũ chưa đạt điều kiện FIFO khi phục hồi.

Phiên bản thử nghiệm ghi nhật ký và xác nhận sau commit đã xử lý 1.000 tin ở mỗi cỡ lô 1 và 512. Nhật ký khớp Kafka đối chứng. Các bài thử gồm consumer dừng trước và sau khi ghi nhật ký, producer mất phản hồi và Redis khởi động lại sau SIGKILL. Kết quả này chưa bao gồm so sánh tốc độ toàn luồng, kiểm tra lỗi tương đương phía Kafka hay cụm có bản sao.

### P5 · Cache và truy vấn

[Kiểm chứng cache và Spark SQL](../benchmark/results/p4_p5_controls_20261219.json) cho thấy Memcached và Redis đều trả kết quả đúng khi đổi phiên bản, kết quả cũ về muộn, khóa bị xóa và TTL hết hạn. Spark SQL khớp dữ liệu và cả 14 truy vấn đối chứng. Chưa có kết quả đo lặp so với dashboard không dùng cache.

## P3 · Dữ liệu Gold và truy vấn đồng thời

[PostgreSQL và CouchDB](../benchmark/results/p3_postgres_couchdb_20261219.json) đã đối chiếu dữ liệu Gold lịch sử với đối chứng DuckDB. Mỗi nhánh có 10 bảng và khung nhìn, 3.227 bài và lần lượt 1.495 sự kiện batch, 1.517 sự kiện stream. PostgreSQL hoàn tác lần nhập sai kiểu dữ liệu. CouchDB giữ phiên bản ghi dở ở trạng thái ẩn, từ chối công bố từ phiên bản đã cũ và vẫn đọc được phiên bản trước.

### Đo SQL khi có giao dịch ghi nền

[30 lượt đã kiểm chứng với 64.000 lần thực thi truy vấn](../benchmark/results/p3_sql_n5_20261219.json). Mỗi máy khách chạy 50 bộ gồm 8 truy vấn trong từng lượt. Mỗi bộ đọc một phiên bản nhất quán của dữ liệu batch đã chuẩn hóa. Tiến trình ghi luân phiên thêm và gỡ một sự kiện mẫu cùng bài và liên kết. Cả hai hệ dùng tổng ngân sách 2 CPU và 5 GiB RAM. PostgreSQL chia tài nguyên giữa máy khách và máy chủ. DuckDB chạy trong cùng tiến trình.

| Số máy khách | DuckDB (bộ/giây) | PostgreSQL (bộ/giây) | Truy vấn có p95 thấp hơn với PostgreSQL |
|---:|---:|---:|---:|
| 1 | 32,76 | 42,41 | 8/8 |
| 5 | 35,90 | 41,28 | 6/8 |
| 10 | 35,11 | 37,79 | 7/8 |

Thông lượng tính cả kiểm tra kết quả phía máy khách. Độ trễ dưới đây chỉ tính thời gian thực thi và nhận dữ liệu của từng lệnh SQL. Mỗi ô là trung vị p95 của 5 lượt, đơn vị mili giây.

| Truy vấn | DuckDB 1 | PostgreSQL 1 | DuckDB 5 | PostgreSQL 5 | DuckDB 10 | PostgreSQL 10 |
|---|---:|---:|---:|---:|---:|---:|
| Tổng quan | 1,78 | 1,52 | 28,77 | 21,68 | 59,63 | 42,68 |
| Theo ngày | 1,98 | 1,44 | 29,24 | 27,01 | 57,57 | 47,46 |
| Theo tháng | 1,60 | 0,90 | 26,07 | 21,97 | 67,62 | 43,63 |
| Quốc gia | 1,60 | 0,73 | 29,75 | 21,67 | 59,46 | 45,84 |
| Địa phương | 3,37 | 2,30 | 28,81 | 33,60 | 71,22 | 64,44 |
| Nguồn tin | 1,54 | 1,23 | 30,61 | 22,95 | 63,82 | 43,12 |
| Bài liên kết với sự kiện | 10,76 | 5,98 | 57,05 | 57,89 | 112,91 | 145,92 |
| Trạng thái chờ xét | 1,85 | 0,94 | 36,02 | 20,86 | 75,32 | 48,65 |

PostgreSQL có thông lượng cao hơn nhưng ở 10 máy khách, truy vấn liên kết bài với sự kiện có p95 cao hơn khoảng 29%. Cần đo thêm chi phí giao dịch ghi thật, độ mới sau công bố, xử lý lỗi và toàn bộ dashboard trước khi chọn kho phục vụ chính.

Đợt đầu dừng ở bước đối chứng do PostgreSQL dùng quy tắc sắp xếp `en_US.utf8`. Các dòng ở hai truy vấn địa phương và nguồn tin giống nhau nhưng khác thứ tự. Sau khi đặt `COLLATE "C"` trên cột văn bản của schema thử nghiệm, cả 8 truy vấn khớp cả thứ tự. Chỉ dùng 30 lượt chạy lại từ đầu trong bảng trên.

## P2 · Kết quả 5 vòng trên 50.000 bài lúc 18h31

[Cả 35 lượt kiểm tra thành phần đã đạt](../benchmark/results/p2_components_50k_n5_20261219.json). Các số sau là trung vị 5 lần đo, đơn vị giây. Các lần đọc đầu diễn ra sau khi ghi mà không xóa bộ nhớ đệm của hệ điều hành. Với 5 lần đo, p95 và p99 theo hạng gần nhất đều bằng giá trị lớn nhất.

| Định dạng trên ổ cục bộ, 25 tệp không nén | Ghi | Đọc toàn bộ lần đầu | Đọc lại toàn bộ | Đọc ba cột | Dung lượng (byte) |
|---|---:|---:|---:|---:|---:|
| Parquet | 0,0732 | 0,0461 | 0,0801 | 0,0296 | 39.320.534 |
| ORC | 0,1058 | 0,0612 | 0,2907 | 0,0143 | 38.512.833 |
| Avro | 0,5468 | 0,5614 | 0,6209 | 0,4376 | 38.793.076 |

Parquet nhanh nhất khi ghi và đọc toàn bộ. ORC nhỏ nhất và nhanh nhất khi đọc riêng ba cột nguồn, ngày đăng và liên kết. Thời gian đo gồm cả chuyển đổi qua thư viện đọc ghi đang dùng. Với Avro, chi phí này bao gồm chuyển đổi giữa đối tượng Python và Arrow.

| Parquet phân vùng theo tháng, 66 tệp | Ghi | Đọc toàn bộ lần đầu | Đọc lại toàn bộ | Đọc ba cột tháng 11/2026 |
|---|---:|---:|---:|---:|
| Ổ cục bộ Linux | 0,1824 | 0,1607 | 0,3751 | 0,0171 |
| HDFS một máy | 15,0412 | 0,7476 | 0,7249 | 0,0804 |

Hai nơi lưu cùng 39.503.589 byte dữ liệu Parquet, cùng giới hạn 2.048 dòng mỗi tệp và cùng 15.788 bài trong tháng được chọn. Thời gian ghi bao gồm tính checksum và lưu danh sách tệp. Cả 5 lần khởi động lại DataNode có kiểm soát đều đọc lại đúng dữ liệu và thứ tự. Lợi thế của ổ cục bộ áp dụng cho cấu hình một máy này.

Delta Lake giữ được các phiên bản cũ và không ghi trùng sau khi thử lại giao dịch ở cả 5 vòng. Trung vị ghi ban đầu là 11,22 giây, ghi thêm 8,14 giây, thử lại 3,28 giây, sửa mẫu 3,01 giây và xuất snapshot 1,94 giây. Đây là các thao tác trên bảng có giao dịch, khác phạm vi ghi tệp thô.

Tiếp tục dùng Parquet cục bộ làm đối chứng. Đã xếp lịch đo 3 giới hạn số dòng mỗi tệp trên cả hai nơi lưu. Còn thiếu thử nghiệm Sqoop, phát lại toàn luồng và kiểm chứng tích hợp với các snapshot Bronze cũ trước khi chốt P2.

## Cập nhật lúc 18h13 ngày 19/12

[Pig 0.18.0 đã qua kiểm tra ETL cục bộ](../benchmark/results/p1_pig_20261219.json). Khi tái hiện lỗi với log chi tiết, tác vụ sắp xếp thiếu lớp `CircularFifoBuffer`. Bản dựng mới thêm `commons-collections:3.2.2`. Đã kiểm tra đủ 500 bài sau khi đọc lại và đối chiếu số bài của từng nhóm trong 77 nhóm nguồn. Kết quả này chỉ xác nhận sắp xếp, giữ nguyên dữ liệu và đếm theo nguồn. Chưa đo NLP trên Pig.

Hàng đợi P2 sau đó chạy trên cùng tập 50.000 bài. Mỗi vòng kiểm tra 3 định dạng, 2 nơi lưu Parquet, khả năng đọc lại sau khi khởi động DataNode và lịch sử thay đổi của Delta Lake. Báo cáo [tổng hợp P2](../benchmark/roles/component_summary.py) dùng số vòng ở hàng đợi cha để ghép các lần đo, kiểm tra mã băm của từng tệp kết quả và đối chiếu các tệp thực sự được mở khi lọc theo tháng.

## Cập nhật lúc 10h10 ngày 19/12

Đợt đo bổ sung đã hoàn thành 130 bước lúc 08h33. Trong đó có 30 lượt W1 và 30 lượt W2, mỗi lượt có bước hậu kiểm riêng. Các bảng phía dưới ghi lại cả mốc trung gian. Tổng cộng hai đợt đã đo 70 lượt streaming và 80 lượt xử lý lịch sử chính. Polars là đối chứng trong cả hai đợt. Không gộp số đo hai đợt vì chương trình điều phối và thời điểm chạy khác nhau.

| Bộ xử lý đợt bổ sung | p95 lạnh (giây) | p95 ấm (giây) | 10.000 bài (giây) | 50.000 bài (giây) |
|---|---:|---:|---:|---:|
| Polars | 5,07 | 4,55 | 112,37 | 521,45 |
| Kafka Streams | 29,40 | 27,88 | 126,50 | 540,71 |
| Storm | 52,17 | 49,91 | 139,17 | 555,31 |

Mỗi ô là trung vị 5 lượt. [Cả 30 lượt streaming](../benchmark/results/p1_sdk_w1_n5_20261219.json) đạt p95 ≤ 60 giây, dù Storm ở chế độ lạnh có 49 tin riêng lẻ vượt ngưỡng. Đã đối chiếu kết quả [10.000 bài](../benchmark/results/p1_sdk_w2_10000_n5_20261219.json) và [50.000 bài](../benchmark/results/p1_sdk_w2_50000_n5_20261219.json) với tệp xác nhận xử lý của từng bộ xử lý. Polars tiếp tục dẫn đầu trong đợt này.

- P2 đã qua thử nghiệm chức năng trên 500 bài với Parquet, Avro, ORC, lưu cục bộ, HDFS, đọc lại sau khởi động DataNode có kiểm soát và Delta. Đo lặp 50.000 bài vẫn đang chờ.
- P3 đã kiểm tra xuất và đọc lại dữ liệu Gold lịch sử ở cả hai chế độ. Chưa có kết quả so sánh hiệu năng các hệ quản trị.
- Lúc 08h38, Pig chạy cục bộ lỗi ở `PigServer.store` với thông báo `Couldn't retrieve job`. Các bước phụ thuộc dừng theo cơ chế điều phối. Lúc kiểm tra không có tiến trình benchmark còn chạy và Docker Desktop không hoạt động. Chưa xác định nguyên nhân gốc của lỗi Pig.

## P1 · Kết quả streaming W1 của bốn bộ xử lý

**Giữ Polars làm đối chứng cho các bài thử tiếp theo.** Trong 40 lượt đã kiểm chứng, Polars có trung vị độ trễ p95 thấp nhất ở cả hai chế độ. Chưa có ứng viên nào giảm được 15% độ trễ so với Polars. Cả ba ứng viên còn lại cũng vượt giới hạn tăng 10% đối với CPU và bộ nhớ. Vòng chọn bộ xử lý vẫn còn Storm, Kafka Streams và các bài kiểm chứng tích hợp.

Mỗi lượt phát lại cùng 1.000 tin lịch sử qua Kafka với tốc độ 5 tin/giây. Độ trễ tính từ lúc phát tin đến lần đầu kết quả phân loại xuất hiện trong bản công bố riêng của benchmark. Phạm vi đo không bao gồm crawl và trình duyệt. Chế độ ấm nạp mô hình trước khi đo. Mỗi ô thời gian và bộ nhớ là trung vị của 5 lượt. Cột đạt đếm số lượt có p95 ≤ 60 giây. Cột tin trễ đếm từng tin vượt 60 giây trong cả 5 lượt.

| Chế độ | Bộ xử lý | p95 (giây) | CPU (giây) | Đỉnh RAM (MiB) | Chờ sau tin cuối (giây) | Đạt | Tin trễ |
|---|---|---:|---:|---:|---:|---:|---:|
| Lạnh | Polars | 9,30 | 165,38 | 2.055 | 4,30 | 5/5 | 0 |
| Lạnh | Spark | 12,43 | 212,49 | 2.740 | 5,19 | 5/5 | 0 |
| Lạnh | Spark Structured Streaming | 13,01 | 246,63 | 2.870 | 4,92 | 5/5 | 0 |
| Lạnh | Flink | 38,99 | 260,31 | 2.516 | 19,08 | 5/5 | 0 |
| Ấm | Polars | 5,06 | 166,84 | 2.097 | 4,34 | 5/5 | 0 |
| Ấm | Spark | 7,96 | 222,99 | 2.737 | 4,55 | 5/5 | 0 |
| Ấm | Spark Structured Streaming | 13,46 | 235,63 | 2.783 | 5,40 | 4/5 | 115 |
| Ấm | Flink | 39,28 | 263,70 | 2.544 | 23,68 | 5/5 | 0 |

CPU và RAM đo trên worker. Đỉnh RAM được ghi nhận trong vòng đời container, bao gồm khâu chuẩn bị. Cột chờ sau tin cuối đo khoảng thời gian từ khi gửi xong đến khi kết quả hiển thị đầy đủ.

## Kiểm tra đầu ra và các lượt trễ

- **40/40 lượt** đã ghi nhận đủ 1.000 tin tại Kafka và qua kiểm tra nghiệp vụ, Gold, dữ liệu phục vụ và giao diện. Ở từng lượt, mỗi nhánh batch và stream có 14 bài, 8 sự kiện, 8 bài đã gắn và 6 bài chờ xét. Cùng tập tin được phát lại 40 lần nên không cộng dồn số sự kiện.
- **39/40 lượt** đạt mục tiêu p95. Spark Structured Streaming chế độ ấm có 7 tin trễ ở vòng 2 và 108 tin trễ ở vòng 3. Chỉ vòng 3 vượt ngưỡng p95 với 71,43 giây. Ở vòng 5, tin chậm nhất mất 19,06 giây.
- Flink công bố 12–15 lần mỗi lượt, Spark Structured Streaming công bố 21–81 lần. Nhịp công bố có thể ảnh hưởng thời gian chờ. Chưa tách riêng tác động của bộ xử lý và nhịp công bố.
- Các lần đo bị gián đoạn giữa các ngày. Khoảng bootstrap 95% của mức cải thiện p95 so với Polars chứa 0 ở cả hai chế độ của Spark và Spark Structured Streaming. Cần đo lại các ứng viên vào vòng cuối trong cùng điều kiện trước khi quyết định thay đổi luồng chính.

## P1 · Kiểm tra Silver với Storm và Kafka Streams

[Cả hai bộ xử lý đều khớp 45 trường trên 500 bài](../benchmark/results/p1_sdk_silver_20261219.json) khi xử lý lần đầu và khi đọc lại cache với đầu vào đảo thứ tự. Mỗi bộ xử lý xác nhận kết quả của 2 phân vùng. Bài thử này kiểm tra tính đúng của Silver, chưa dùng để xếp hạng hiệu năng.

Ở lần đầu, Storm LocalCluster đã đóng nhưng một luồng nền vẫn chờ việc khiến JVM không thoát. Lượt này bị dừng và giữ trạng thái thất bại trong `p1_additional_sdk_v9`. Sau khi sửa điểm thoát của chương trình Java chạy riêng, cả 4 bước dựng và kiểm tra trong `p1_additional_sdk_v9_j1` đều đạt. Với Kafka Streams, giao dịch chỉ bao phủ bản ghi Kafka. Tệp trung gian và tiến trình Python nằm ngoài giao dịch đó.

## P1 · Chạy toàn luồng trên W0

[Polars, Storm và Kafka Streams](../benchmark/results/p1_sdk_w0_20261219.json) đều đạt kiểm tra toàn luồng với cùng 500 bài W0. Cả hai nhánh batch và stream của từng bộ xử lý đều có 102 bài đầu vào ghép sự kiện. Trong đó, 53 bài gắn vào 52 sự kiện và 49 bài chờ xét. W0 và W1 dùng hai tập đầu vào khác nhau. Mỗi bộ xử lý chỉ chạy một lượt W0 để kiểm tra tính đúng.

## P1 · Hadoop 3.5.0, HDFS và YARN

[Tác vụ MapReduce đếm từ](../benchmark/results/p1_yarn_20261219.json) chạy trên một NodeManager và kết thúc với trạng thái `SUCCEEDED`. Kết quả đọc từ HDFS khớp cả 6 từ phân biệt trong mẫu Việt và Anh. Sau thử nghiệm, các dịch vụ Hadoop đã dừng, mã nghiệp vụ và con trỏ dữ liệu dashboard giữ nguyên.

Ba lỗi môi trường đã được xử lý trước lượt đạt. YARN cần hàng đợi `root.default`, phép kiểm tra NameNode cần kết nối tới `namenode:8020` và thư viện HDFS cần phiên bản C++ mới hơn bản đi kèm Debian 12. Image Hadoop có thư viện riêng và kiểm tra nạp `libhdfs` ngay khi dựng. Bài này xác nhận khả năng chạy tác vụ trên YARN. Hiệu năng xử lý tin tai nạn và khả năng chịu lỗi của cụm nhiều máy vẫn cần kiểm tra riêng.

## P1 · Cập nhật và phục hồi của 7 bộ xử lý

[Kết quả đối chiếu các tệp lưu sau thử nghiệm](../benchmark/results/p1_recovery_7_20261219.json) bao gồm Polars, Spark, Spark Structured Streaming, Flink, Hadoop, Storm và Kafka Streams. Hai bộ xử lý mới được đối chiếu với cùng kết quả Polars đã lưu của đợt trước.

- Cả 7 bộ xử lý khớp các khóa bài đã xác nhận, số sự kiện, phiên bản và vị trí đã đọc ở 7 tình huống. Các tình huống gồm tạo bài, sửa cùng URL, tin đến muộn, rút bài, bản thu thập cũ, phát lại cùng offset và dựng lại khi phiên bản xử lý cũ.
- Mỗi bộ xử lý có một lượt đối chứng và 4 lần dừng đột ngột tiến trình điều phối sau khi ghi nhật ký, sau Silver, trước công bố và sau công bố. Cả 28 lần phục hồi đều đọc lại 500 tin, chèn mới 0, cách ly 0 và kết thúc tại offset 500. Mỗi lượt giữ nguyên 500 bài và 500 bản ghi nhật ký. Kết quả Gold của cả hai nhánh khớp đối chứng trong từng bài thử.
- Với Storm và Kafka Streams, khi lỗi xuất hiện ngay trước hoặc sau công bố, tiến trình mới dùng lại Silver đã lưu. Cả hai bộ xử lý đều có bằng chứng thực thi trước khi dừng. Tất cả các lượt đều có báo cáo giám sát xác nhận đã dọn hết tiến trình con được theo dõi.
- Phạm vi lỗi là tiến trình điều phối trên một máy. Chưa kiểm chứng sự cố broker, mất điện hay hỏng checkpoint độc lập bên trong từng bộ xử lý.

Có thể đối chiếu lại các tệp gốc bằng lệnh sau với đường dẫn đầu ra mới.

```powershell
python benchmark/roles/recovery_audit.py --experiment data_artifacts/architecture_benchmark/roles_20261201_v3 --control-queue p1_recovery_gates_v6 --sdk-queue p1_sdk_full_flow_v9_j1_y1_c1 --output recovery_verified.json
```

## P1 · Vòng đầu xử lý lịch sử 10.000 bài

[Ba lượt W2 đầu tiên](../benchmark/results/p1_sdk_w2_10k_r1_20261219.json) dùng cùng đầu vào và chương trình điều phối. Polars mất 116,81 giây, Kafka Streams 133,68 giây và Storm 142,31 giây. Số đo bao gồm khởi động bộ xử lý, đưa tin vào hàng đợi, xử lý và công bố kết quả. Thời gian đóng gói và kiểm chứng đầu ra được tính riêng.

Cả ba lượt bảo toàn khóa đầu vào và không gán một bài vào nhiều sự kiện. Cả batch và stream đều ghi nhận 140 bài đưa vào ghép, 70 bài gắn với 70 sự kiện và 70 bài chờ xét. Đây là số đo của lần lặp đầu tiên trên 10.000 bài. Cần hoàn thành các lần lặp và tập 50.000 bài trước khi đánh giá hiệu năng xử lý lịch sử của nhóm này.

## Bằng chứng

[Kết quả 40 lượt và đối chiếu theo chế độ](../benchmark/results/w1_rounds_1_5.json) gồm mã lượt, thời điểm, số tin, thông số tài nguyên, mã băm bằng chứng và khoảng bootstrap. Bản tổng hợp gốc nằm trong thư mục thí nghiệm `roles_20261201_v3/summaries/20261218T184034128713Z` theo giờ UTC.

Chạy từ thư mục gốc với môi trường Python của benchmark và một đường dẫn đầu ra mới để kiểm tra lại.

```powershell
python benchmark/roles/export_w1.py --experiment data_artifacts/architecture_benchmark/roles_20261201_v3 --queue p1_live_comparison_v8 --rounds 5 --output w1_verified.json
```
