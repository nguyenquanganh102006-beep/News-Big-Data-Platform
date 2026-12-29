# Phase 1 — Lưu trữ cho A2

**Cấu hình đã chốt cho Phase 1** gồm HDFS với một NameNode, ba DataNode, RF2, ORC Snappy và WebHDFS thử lại có loại trừ node lỗi. Bronze ghi theo đợt, sau đó gộp lịch sử theo ngày UTC. Silver Streaming chia theo ngày và giờ UTC, Silver Batch chia theo ngày UTC.

**Kết quả xác nhận.** Mỗi tầng đọc đủ 17.151 dòng đúng SHA-256 ở cả hai lượt, kể cả khi dừng một DataNode và sử dụng retry. Gộp Bronze từ 12 còn 5 tệp mất trung bình 9,939 giây gồm xác minh. Silver Streaming quét 5 tệp cho cửa sổ 4 giờ trong 0,278 giây. Silver Batch quét 15 tệp cho cửa sổ 72 giờ trong 2,653 giây. Đây là phép đo bố cục trên schema chung Phase 1, chưa chạy xử lý nghiệp vụ Silver.

Xem [kết quả đo xác nhận hai lượt](phase_1_final/report.md) và [hướng dẫn tái lập](phase_1_final/README.md). Các phần dưới lưu lại quá trình khảo sát ban đầu. Khuyến nghị trước khi chốt được giữ làm lịch sử, không thay cho cấu hình cuối cùng. Chưa thay đổi pipeline A2 đang vận hành.

[Hướng dẫn tái lập](phase_1/README.md) · [Dữ liệu từng lượt](phase_1/raw) · [Trung bình và chênh lệch tuyệt đối](phase_1/summary.csv) · [Nhật ký NameNode rút gọn](phase_1/failure_timeline.csv)

## 1. Phạm vi thực nghiệm

Theo [Phase 0.1](../../phase_00_data_analysis/reports/phase_0_1_data_and_system_analysis.md), Bronze có 46.081 tệp Parquet, trung vị chỉ 28.932 byte. Kho có 1,42 triệu URL nhưng số thay đổi ước tính trong 5 phút RSS hoạt động có trung vị 295, đỉnh 5.134. Lượt đo này tập trung vào chi phí lưu, mở và đọc dữ liệu cho các cửa sổ ghép vụ. Không đo Kafka, thuật toán matching, toàn bộ quá trình crawl hay dashboard.

- Dùng [manifest Phase 0.2](../../phase_00_data_analysis/reports/phase_0_2/manifest.json) với **13.940 dòng lịch sử và 3.211 dòng mới**, gồm cả bản thu lặp. Cố định mốc cuối 00h ngày 18/10/2026 giờ Việt Nam. Đọc 4 giờ cuối có 409 dòng, 72 giờ cuối có 12.487 dòng. Tập stress 5.148 dòng thuộc kịch bản khác của Phase 0.2.
- Ghi lịch sử một lần vào kho trống, sau đó ghi thêm 10 nhóm 300 dòng và một nhóm 211 dòng. Không sửa lại tệp đã commit. Lưu riêng thời gian ghi lịch sử và ghi thêm. Sau commit, liệt kê, mở lại để đọc toàn bộ, 4 giờ, 72 giờ rồi mở từng tệp đọc một byte. Nhóm theo ngày UTC và nguồn, tra 10 khóa đầu trên các dòng đã giải mã. Bước đó đo trong bộ nhớ, chưa đo chỉ mục tra cứu trên đĩa.
- Dùng cùng [schema 13 trường chuỗi](../scripts/phase1_codec.py) gồm 6 trường định danh/thời gian/ngôn ngữ, 6 trường bài chính và metadata JSON giữ phần dư, phân biệt null với thiếu khóa. So hash toàn bộ đa tập bản ghi logic và từng cửa sổ, giữ số lần lặp. Đổi định dạng không được đổi nội dung.
- Một cấu hình tham chiếu dùng chung cho ba nhóm là Local + gộp theo đợt + Parquet Snappy. Có 10 cấu hình khác nhau. Mỗi cấu hình chạy hai lượt bằng [framework Phase 0.2](../../phase_00_data_analysis/scripts/phase02_metrics.py). Khởi tạo, chuẩn bị, khôi phục sau lỗi và kiểm tra đầu ra cuối tách khỏi thời gian xử lý. Thời gian từng thao tác đọc không tính băm kiểm chứng. Thông lượng báo cáo là trung bình của hai tỷ số riêng, không chia số byte cho thời gian trung bình.
- Máy Windows, 16 CPU logic, khoảng 16,87 GB RAM, Docker Desktop chạy Linux. Mỗi node được cấp tối đa 1 CPU và 640 MiB. Cùng một client tuần tự. Local ghi vào thư mục tạm, flush và fsync từng tệp. HDFS dùng WebHDFS trên loopback, đợi trả lời ghi thành công, kiểm tra đủ bản sao trước thử lỗi. Hai cơ chế không bảo đảm tương đương khi mất điện. Các DataNode chia sẻ máy, ổ và môi trường ảo hóa. Tăng số node cũng tăng tổng hạn mức CPU và RAM của cụm.
- Tạm dừng crawler ở 889.610 bài. Không tải thêm bài trong khi đo. Dùng đường dẫn mới, làm nóng codec bằng một dòng. Không xóa cache hệ điều hành hoặc JVM. Lượt đọc toàn bộ đi trước hai lượt đọc cửa sổ nên kết quả phản ánh đọc sau ghi có cache. Không suy diễn tốc độ đĩa nguội hoặc hiệu năng cụm nhiều máy từ các số này.


## 2. Local và HDFS

Cố định 12 tệp Parquet Snappy gồm 1 tệp lịch sử và 11 tệp gia tăng. Tổng 26.059.872 byte logic ở mọi cấu hình. Bảng dùng MB thập phân và giây, P95 tính theo độ trễ hoàn tất nhóm ghi gán cho các dòng trong nhóm.

| Cấu hình | Ghi lịch sử MB/s | Ghi thêm MB/s | P95 ghi ms | Đọc hết MB/s | Đọc 4h (s) | Đọc 72h (s) | MB gồm bản sao |
|---|---:|---:|---:|---:|---:|---:|---:|
| Local | 10,54 | 6,21 | 129 | 30,50 | 0,372 | 0,337 | 26,06 |
| 1 DN RF1 | 10,72 | 4,01 | 458 | 23,55 | 0,970 | 0,973 | 26,06 |
| 3 DN RF1 | 18,54 | 2,07 | 1.453 | 21,81 | 0,850 | 0,871 | 26,06 |
| 3 DN RF2 | 20,76 | 4,34 | 322 | 25,71 | 0,887 | 0,944 | 52,12 |
| 3 DN RF3 | 10,71 | 3,64 | 252 | 12,72 | 1,726 | 1,930 | 78,18 |

![Hệ thống tệp](phase_1/filesystems.png)

**Số node.** Ở RF1, ba DN ghi tệp lịch sử lớn nhanh hơn một DN trong hai lượt này nhưng không tăng thông lượng ghi gia tăng. Client ghi tuần tự và một tệp lịch sử chỉ chiếm một block. Mỗi lệnh WebHDFS phải liên hệ NameNode rồi đi qua cổng chuyển tiếp của Docker tới DataNode. Không có bằng chứng rằng thêm node sẽ tăng tốc một client tuần tự. Chi phí mở 12 tệp để đọc một byte/tệp trung bình khoảng 1,2 ms trên local và 409 ms trên HDFS một DN.

**Biến động.** Ở ba DN RF1, 11 lần ghi thêm mất 5,052 và 1,732 giây, chênh 3,32 giây. RF2 mất 1,538 và 1,027 giây. Không suy ra ghi thêm bản sao giúp tăng tốc. Thứ tự chạy cố định, JVM đã được làm nóng khác nhau, lượng tài nguyên dùng chung và lịch cấp CPU có thể ảnh hưởng kết quả. Với hai mẫu, chênh lệch nhỏ chưa đủ để xếp hạng ổn định.

### Tài nguyên khi cụm hoạt động bình thường

| Cụm | CPU cụm (giây CPU) | RAM cụm cuối lượt (MB) | Nhận qua mạng cụm (MB) | Ghi block I/O Docker (MB) |
|---|---:|---:|---:|---:|
| 1 DN RF1 | 6,33 | 502 | 26,46 | 18,32 |
| 3 DN RF1 | 7,89 | 837 | 26,48 | 22,32 |
| 3 DN RF2 | 6,54 | 890 | 52,89 | 24,66 |
| 3 DN RF3 | 7,12 | 932 | 79,31 | 48,86 |

Bản sao làm tăng rõ nhất dung lượng và lưu lượng nhận. Bộ đếm ghi đĩa có thể nhỏ hơn lượng dữ liệu tạo vì cache và thời điểm hệ điều hành ghi xuống đĩa. Local dùng trung bình 2,67 giây CPU phía client, đỉnh RSS trung bình 626 MB. Với HDFS còn phải cộng chi phí client bên ngoài cụm. Các bộ đếm I/O máy và client được ghi trong bảng CSV. Dung lượng HDFS đo bằng spaceConsumed và kiểm tra số vị trí từng block trước lỗi. Local dùng số byte do Windows báo cho tệp. Chưa tính metadata filesystem, checksum phụ, dung lượng image hay độ phình của đĩa ảo WSL.

## 3. Điều gì xảy ra khi dừng một DataNode?

> **Cập nhật sau khi đo lại với 3 DataNode.** Cả RF2 và RF3 đều trả đủ 17.151 dòng, đúng SHA-256 trong 2/2 lượt có retry loại trừ node lỗi, và 2/2 lượt đọc sau khi xác nhận từ log NameNode. Cả hai vẫn gặp lỗi khi đọc ngay không retry. Kết quả RF2 chỉ đọc được 2.911 dòng dưới đây phản ánh phép thử cũ, không chứng minh mất dữ liệu. Xem [phân tích mới và log failover](phase_1_fault/report.md). Bảng cũ được giữ để đối chiếu.

### Phép đo ban đầu, đọc một lần khi số DataNode sống giảm

Mỗi lượt chọn DataNode được WebHDFS chỉ định cho tệp lịch sử. Dừng container và chờ NumLiveDataNodes giảm một đơn vị. Đọc từng tệp đúng một lần, sau đó khởi động lại cùng container giữ nguyên ổ đĩa. Tệp không đọc được ở lần đầu không được tự động thử sang bản sao khác. Số dòng khi lỗi được tính từ các tệp thực sự đọc và giải mã được. Mốc phục hồi bắt đầu lúc gọi start, kết thúc khi đã kiểm tra hash đủ 17.151 dòng.

| Cấu hình | Dòng đọc khi lỗi lượt 1 | Lượt 2 | Phát hiện sau stop (s) | Node đăng ký lại (s) | Khôi phục và kiểm tra (s) |
|---|---:|---:|---:|---:|---:|
| 1 DN RF1 | 0 | 0 | 11,26 | 6,77 | 10,42 |
| 3 DN RF1 | 2.400 | 2.700 | 10,69 | 6,53 | 10,01 |
| 3 DN RF2 | 2.911 | 2.911 | 11,03 | 7,36 | 11,11 |
| 3 DN RF3 | 17.151 | 17.151 | 11,38 | 7,41 | 11,61 |

**Cả 8 lượt đều khớp hash sau khôi phục.** Tệp lịch sử giữ 13.940 dòng nên riêng việc không mở được tệp này đã làm giảm 81% số dòng có thể đọc. Đây là phép thử có chủ đích với một node quan trọng, không phải ước lượng xác suất mất bài.

- **RF1** chỉ giữ một bản. Ba node giúp phân bố tệp nhưng không có bản sao thay thế khi một block không truy cập được. Chỉ phù hợp khi có thể tạo lại dữ liệu hoặc chấp nhận gián đoạn.
- **RF2** đã xác minh hai vị trí mỗi block trước lỗi. [Log rút gọn](phase_1/failure_timeline.csv) cho thấy cả hai yêu cầu OPEN đầu tiên đến sớm hơn log removeDeadDatanode khoảng 2 giây. Mã HTTP 307 chỉ xác nhận NameNode đã chuyển hướng. Chưa ghi đủ đích chuyển hướng và mã lỗi từ mọi DataNode để khẳng định nguyên nhân từng lần đọc hụt. Hai bản sao tạo điều kiện chịu lỗi một node, nhưng client đang dùng chưa bảo đảm đọc liên tục trong lúc chuyển trạng thái. Cần kiểm chứng retry loại trừ node lỗi trước khi chọn RF2 cho dịch vụ yêu cầu luôn sẵn sàng.
- **RF3** cho kết quả đọc lần đầu tốt nhất trong phép thử này. Yêu cầu OPEN đầu tiên rơi vào cùng giây hoặc sau log loại node chết. Vì cả thời điểm chuyển trạng thái lẫn số bản sao đều ảnh hưởng đến kết quả, không thể quy toàn bộ chênh lệch cho RF. Đổi lại cần thêm 50% dung lượng so với RF2. Khi chỉ còn hai node sống, không thể duy trì ba bản trên ba node riêng biệt cho tới khi bổ sung hoặc khởi động lại node.

Các mốc phát hiện khoảng 11 giây là kết quả của heartbeat được rút ngắn cho thử nghiệm. Chưa thử mất ổ vĩnh viễn, tái tạo bản sao trên ổ mới, hỏng NameNode, hỏng máy chủ hay sự cố mạng giữa các máy. Một NameNode vẫn là điểm lỗi chung. Ba container trên cùng máy không thay thế sao lưu ngoài máy.


## 4. Tổ chức dữ liệu trên Local Parquet

Mỗi lần ghi có thư mục riêng. Phương án tệp nhỏ nhóm theo tệp Bronze gốc trong từng đợt, tái hiện hiện tượng phân mảnh theo nguồn. Không sao chép chính xác mọi kích thước tệp của toàn kho. Phương án gộp tạo một tệp mỗi lần ghi. Phương án ngày và giờ nhóm theo thời điểm đăng UTC trong cùng lần ghi. Cả bốn đều liệt kê kho trước khi chọn tệp, chỉ bỏ qua tệp nếu đường dẫn phân vùng cho phép loại chắc chắn.

![Tệp và cửa sổ](phase_1/layouts.png)

| Tổ chức | Tệp | MB | Đọc toàn bộ (s) | Quét 4h (MB) | Đọc 4h (s) | Đọc 72h (s) |
|---|---:|---:|---:|---:|---:|---:|
| Theo tệp gốc | 2.030 | 47,19 | 39,537 | 47,19 | 5,571 | 5,063 |
| Gộp theo đợt | 12 | 26,06 | 0,887 | 26,06 | 0,372 | 0,337 |
| Theo ngày | 16 | 26,05 | 0,968 | 3,97 | 0,060 | 0,299 |
| Theo ngày và giờ | 106 | 27,62 | 2,655 | 0,82 | 0,012 | 0,293 |

**Tệp nhỏ.** Chỉ gộp theo đợt đã giảm khoảng 45% dung lượng và 99,4% số tệp. Tệp nhỏ có trung vị 16.897 byte. Mỗi tệp phát sinh thao tác mở, metadata và giải mã. Từ 2.030 tệp xuống 12, thời gian liệt kê trung bình giảm từ 702 ms xuống 3,7 ms và thời gian mở từng tệp đọc một byte giảm từ 620 ms xuống 1,2 ms.

**Đọc chọn lọc.** Ngày UTC của 409 dòng trong cửa sổ 4 giờ giúp bỏ qua khoảng 85% số byte so với gộp theo đợt. Chia tiếp theo giờ chỉ còn quét khoảng 3% số byte. Tuy nhiên, so với chia ngày, giờ phát sinh 90 tệp mới và thời gian đọc hết tăng 2,7 lần. Cửa sổ 72 giờ cần phần lớn lịch sử, chênh lệch thời gian ngày và giờ chỉ khoảng 6 ms. Không đủ cơ sở để tăng độ phức tạp của mọi partition cho nhu cầu này.

**Gián đoạn.** Lượt small đầu tiên dừng sau 836 tệp lịch sử. Đã đối chiếu toàn bộ các dòng trong tiền tố với tập cố định rồi tiếp tục ghi các tệp còn lại. Phần ghi thêm và tất cả lần đọc chỉ diễn ra sau khi có đủ lịch sử. Hai lượt có đủ số đo các bước này. Riêng tốc độ ghi hàng loạt, CPU, I/O và thời gian tổng của lượt 1 không đủ dữ liệu. Trong JSON gốc của framework, các số tổng ở lượt này chỉ tính phần tiếp tục. Bảng tổng hợp loại các số thiếu khỏi trung bình. Không chạy lượt thứ ba.

## 5. Định dạng trên Local với 12 tệp

![Định dạng](phase_1/formats.png)

| Định dạng | Codec | MB | Ghi lịch sử (s) | Ghi thêm (s) | Đọc hết (s) | Đọc 4h (s) | Đọc 72h (s) |
|---|---|---:|---:|---:|---:|---:|---:|
| JSONL | Không nén | 51,54 | 0,527 | 0,154 | 0,730 | 0,560 | 0,524 |
| Parquet | Snappy | 26,06 | 2,031 | 0,863 | 0,887 | 0,372 | 0,337 |
| ORC | Snappy | 25,99 | 0,337 | 0,167 | 0,490 | 0,342 | 0,288 |

Snappy trong hai writer không có mức nén tùy chọn. JSONL dùng UTF-8 gọn và không có mức nén. Vì vậy chênh lệch JSONL so với hai định dạng cột bao gồm cả codec. ORC nhỏ hơn Parquet khoảng 0,27%, nhưng có thời gian đọc toàn bộ tốt nhất và ghi lịch sử nhanh nhất trong nhóm. JSONL ghi thêm nhanh, đổi lại gần gấp đôi dung lượng.

**Lý do đề xuất Parquet ở lần khảo sát ban đầu.** Kết quả cho thấy ORC đáng cân nhắc khi ưu tiên đọc toàn bộ, nhưng bài thử này giải mã mọi cột, chưa đánh giá đọc chọn cột hay chi phí chuyển hệ sinh thái A2. Local Parquet gộp theo đợt được chạy đầu tiên và có thời gian ghi cao bất thường so với cùng codec chia theo ngày. Không thể tách ảnh hưởng của thứ tự chạy, cache và tải nền bằng hai mẫu. Lúc đó chưa thử ORC chia ngày nên không thể suy ra hiệu năng tổ hợp đó. Lợi ích dung lượng ORC quá nhỏ để tự nó biện minh cho chuyển đổi Producer, Silver và các công cụ phục hồi hiện có.


## 6. Đề xuất ban đầu trước khi chốt cấu hình

| Tầng | Khuyến nghị cho máy hiện tại | Cách bảo toàn nghiệp vụ |
|---|---|---|
| Bronze | Local, Parquet Snappy, ghi ngay theo đợt và gộp các tệp đã đóng theo ngày UTC trong vùng lịch sử | Giữ đường dẫn và ID nguồn của từng quan sát. Chỉ gộp sau khi Producer xác nhận và có manifest đối chiếu. Không đưa cả bản cũ lẫn bản gộp vào vùng quét của Producer |
| Silver Streaming | Giữ phân vùng ngày UTC, cân nhắc phân vùng giờ cho ngày có lưu lượng lớn | Bảo toàn article_key, fingerprint và processing_version. Đọc đủ các partition giao với 4 giờ, kể cả qua nửa đêm |
| Silver Batch | Giữ phân vùng ngày UTC, ghi phiên bản nhất quán sau đối soát | Tra đúng khoảng 72 giờ và các ngày lịch sử cần xử lý. Không đồng nhất chu kỳ Batch 24 giờ với khoảng đọc |
| Bảo vệ dữ liệu | Sao lưu độc lập ngoài máy, thử phục hồi định kỳ | Ưu tiên Bronze và trạng thái không thể tái tạo. Bản sao cùng máy không bảo vệ trước hỏng máy hoặc xóa nhầm |

Tại tải hiện tại, ngay cả tốc độ ghi gia tăng thấp nhất trong nhóm hệ thống tệp cũng cao hơn mức đề xuất 18 thay đổi/giây của Phase 0.1. Đây chỉ là phần ghi. Tốc độ xử lý nội dung và ghép vụ có thể thấp hơn nhiều. Mô hình lưu trữ của Phase 0.1 dự kiến tăng khoảng 20–91 GB/năm tùy độ phủ cho nhiều tầng. Chỉ nhân RF với phần thực sự đặt trên HDFS. Không nhân toàn bộ dự báo của dự án với RF.

Chỉ nên đánh giá chuyển sang HDFS khi cần nhiều máy cùng đọc ghi, vượt dung lượng một máy hoặc có yêu cầu duy trì dịch vụ khi hỏng máy. Khi đó cần thử lại trên nhiều ổ và máy độc lập, có chính sách HA cho NameNode, thử mất ổ và kiểm tra đường đọc lại bản sao. RF2 tiết kiệm tài nguyên hơn RF3 nếu chấp nhận mức dự phòng một node và đã kiểm chứng retry. RF3 là ứng viên ưu tiên nếu dữ liệu quan trọng và cần dư địa khi thêm một bản sao gặp sự cố. Cần tính cả chi phí JVM, mạng, vận hành và giám sát.

## 7. Kiểm tra chéo và giới hạn

Bảng sau là thời gian từng lượt, đơn vị giây. Độ lệch tuyệt đối cho mọi phép đo có trong [CSV](phase_1/summary.csv). Cột ghi thêm chỉ tính 3.211 dòng mới, cột đọc hết tính cả lịch sử.

| Cấu hình | Ghi thêm lần 1 | Ghi thêm lần 2 | Đọc hết lần 1 | Đọc hết lần 2 |
|---|---:|---:|---:|---:|
| [local](phase_1/raw/local.json) | 0,808 | 0,918 | 1,057 | 0,717 |
| [small](phase_1/raw/small.json) | 7,507 | 8,429 | 31,671 | 47,403 |
| [day](phase_1/raw/day.json) | 0,147 | 0,121 | 0,985 | 0,952 |
| [hour](phase_1/raw/hour.json) | 0,180 | 0,173 | 2,720 | 2,589 |
| [jsonl](phase_1/raw/jsonl.json) | 0,153 | 0,155 | 0,688 | 0,772 |
| [orc](phase_1/raw/orc.json) | 0,202 | 0,132 | 0,485 | 0,495 |
| [hdfs-1-rf1](phase_1/raw/hdfs-1-rf1.json) | 1,254 | 1,421 | 1,652 | 0,832 |
| [hdfs-3-rf1](phase_1/raw/hdfs-3-rf1.json) | 5,052 | 1,732 | 1,296 | 1,109 |
| [hdfs-3-rf2](phase_1/raw/hdfs-3-rf2.json) | 1,538 | 1,027 | 1,090 | 0,947 |
| [hdfs-3-rf3](phase_1/raw/hdfs-3-rf3.json) | 1,627 | 1,337 | 2,326 | 1,831 |

Tất cả 20 đầu ra có 17.151 dòng và cùng SHA-256 logic `3dc89415d85a4ce1f44d1b20bcff077dfc9eeae5825550bc2b5846e19dea7971`. Hai cửa sổ đều đối chiếu đúng nội dung trong mỗi lượt. Không có lượt xử lý liền mạch nào vượt 600 giây, không giảm dataset. Lượt small gián đoạn không có thời gian tổng đáng tin cậy. Thứ tự thực tế là local, bắt đầu small, day, hour, jsonl, orc, bốn cụm HDFS theo thứ tự trong bảng, tiếp tục small rồi chạy small lần 2. Tải nền có thể thay đổi giữa các giai đoạn. Lượt local diễn ra gần lúc Docker vừa khởi động và hoàn tất chuẩn bị môi trường. Bộ đo không cô lập được toàn bộ I/O hoặc cache.

Kết quả áp dụng cho dữ liệu bài báo đã chuẩn hóa schema lưu trữ của phép thử, chưa phải phép đo riêng trên toàn bộ schema Silver sản xuất. Việc gộp tệp được đo bằng cách tạo trực tiếp bố cục đích, chưa tính chi phí công việc đọc lại và gộp tệp đang tồn tại. Chưa có thay đổi nào đối với luồng A2 chính thức.
