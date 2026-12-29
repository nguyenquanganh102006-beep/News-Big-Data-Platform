# Phase 7.7.3 · ORC và HDFS

V2 dùng ORC Snappy với [schema PyArrow](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/phase7/orc_v2.py) riêng cho Bronze, Silver Stream, Silver Batch và Gold. Khóa, nguồn, ngôn ngữ, thời điểm UTC, tiêu đề và nội dung là các cột riêng. Silver có nhãn, trạng thái trùng, địa điểm, thương vong, version, fingerprint và evidence. Bronze giữ payload gốc. Các giá trị ngoài kiểu dự kiến, trường mở rộng và null tường minh được giữ để phát lại. Thời gian nguồn gốc vẫn được lưu khi phép chuyển UTC không khả thi. Đọc lại toàn dòng Bronze vẫn dùng payload để bảo toàn dữ liệu. Chưa có phép đo riêng về predicate pushdown.

V1 dùng row_json vẫn đọc được. Tên shard v2 thêm phiên bản vào đầu vào hàm băm. Không ghi đè bản cũ. Mỗi đợt Flink giới hạn số bài, byte và thời gian chờ. Worker gom các key khác nhau theo giờ UTC, ghi ORC rồi công bố manifest bằng rename trước khi commit Gold. Các phiên bản trùng khóa chạy ở nhóm kế tiếp. Khi đọc lại một manifest chung, tìm duy nhất một thành viên theo khóa hoặc message ID. Batch vẫn phân vùng theo ngày.

## Kết quả thực nghiệm

| Pilot 32 bài | [Trước](phase77/scope01.json) | [Sau](phase77/orc01.json) |
|---|---:|---:|
| Shard Silver | 32 | 11 |
| Byte ORC Silver trước replication | 244.294 | 166.640 |
| Commit/s | 1,577 | 1,886 |
| P95 đến API (s) | 21,68 | 18,72 |

Hai lượt cùng cấu hình 4/2/16/250 và cùng digest nghiệp vụ. Không tách ảnh hưởng của schema khỏi gộp ghi. Đây là pilot, chưa phải số liệu chính thức của workload lớn.

## Bảo trì

Sau khi đối soát ngày hoặc chạy bù, scheduler tạo bản gộp nếu có ít nhất 8 shard nhỏ trong phân vùng. Giữ bản gốc cho truy cập theo provenance. Khi đọc toàn phân vùng bằng read_partition, bản gộp chỉ thay thế việc mở ORC gốc nếu manifest nguồn và checksum còn khớp. Tệp mới tới muộn vẫn đọc được. Bản gộp làm tăng dung lượng lưu trữ. Phần giảm số file vật lý đến từ gom ngay khi ghi.

[Thử nghiệm trên HDFS](phase77/compaction.json) dùng ngưỡng 3 để thử trên mẫu nhỏ. Tập cũ gồm 32 shard, có 24 shard được gộp và số lần mở ORC còn 13. Tập mới có 11 shard, không đủ 3 trong cùng một giờ nên vẫn mở 11. Đã so khớp cả 32 dòng, thứ tự, manifest và dữ liệu nguồn của từng lượt.

Dùng `python -m phase7.check_compaction --isolated --min-shards 3` trong namespace pilot. Lệnh `python -m phase7.compact silver/stream 2026-11-29/06` mặc định chỉ liệt kê staging. Chỉ dùng `--remove-staging` khi đã tạm dừng writer. Kiểm tra lại chủ sở hữu, fileId, mtime và kích thước của đúng tệp staging quá 24 giờ trước khi xóa.
