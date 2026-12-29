# Phase 5 · Phương pháp đo tầng truyền tin

[Bối cảnh A2 và dataset](phase5_broker_design.md) · [Lệnh chạy](../phase5/README.md) · [Trạng thái](phase5_broker_report.md)

## Hợp đồng đo

Mỗi bản tin là một khóa bài, một ID tăng dần 8 byte và JSON A2 gốc. CRC32 của khóa modulo số shard chọn đường đi. Mỗi shard có một producer và một consumer sở hữu tại một thời điểm. Bảo toàn thứ tự theo khóa. Không yêu cầu thứ tự toàn cục giữa các shard. Định tuyến tĩnh cho phép đo song song trong cùng tiến trình, chưa đo tái cân bằng động hay scale ngang qua nhiều máy.

Đồng hồ đơn điệu của client ghi hạn phát, lúc gọi gửi, callback hoặc phản hồi xác nhận, lúc ứng dụng nhận, lúc hoàn tất ACK sau deserialize và kiểm tra SHA-256. Phản hồi Redis tính tại thời điểm pipeline trả về. Producer buffer chưa phải ACK. Thời điểm riêng broker tiếp nhận hay hoàn tất fsync và số retry nội bộ không quan sát được ghi N/A. Chính sách lưu bền là thuộc tính cấu hình. Chỉ thử lỗi tiến trình trên một máy. Chưa chứng minh khả năng chịu mất điện, mất ổ đĩa hay exactly-once.

## Công nghệ và độ bền

| Broker | Chính sách | Lưu, đọc lại và checkpoint |
|---|---|---|
| Kafka RF1 | acks all, idempotence. Baseline flush theo hệ thống, durable flush.messages 1 | Log 24 giờ, segment 64 MiB, offset group commit đồng bộ |
| Redpanda RF1 | acks all, tắt write caching, số shard CPU theo quota | Cùng client librdkafka, API A2 được kiểm tra riêng bằng kafka-python |
| RabbitMQ Streams một replica | Native publisher confirmation, mỗi shard một stream | Segment 64 MiB, credit theo fetch, ghi offset rồi đọc kiểm tra, không trim trong lượt |
| Redis Streams một node | XADD với AOF everysec hoặc always, noeviction | XREADGROUP, XACK, kiểm tra PEL và XAUTOCLAIM khi đổi chủ, không trim |

Tách từng profile trong báo cáo. Nhãn durable không đảm bảo bốn broker có cùng ranh giới ghi bền. Redis everysec có rủi ro mất phần chưa fsync. Kafka RF1 không có bản sao dự phòng. RabbitMQ xác nhận offset đọc được vẫn cần kiểm tra khi restart. Bất cứ mất dữ liệu nào sau ACK đều phải được công bố.

## Ma trận gọn

| Phép thử | Đầu vào, cách đo | Lượt mỗi profile |
|---|---|---:|
| Smoke | 100 tin, Q0 | 1 |
| Pilot | 1.000 tin, Q0, trace, stress, phát tối đa ở 3 cách chia CPU | 12 |
| Q0 | S, M, L đủ 10k, 50k, 100k. Kiểm tra từng ID, key, payload, shard, ACK, restart, replay và bản lặp có chủ ý | 3 |
| Q1 | 1k gửi lẻ, 10k theo lô, 50k với 4 producer trên 8 shard. Đọc kiểm chứng ngoài thời gian phát | 12 |
| Q2 | Prefill trước, đọc lẻ 1k và theo lô 10k. Đọc song song dùng kết quả Q5 | 8 |
| Q3 | 1k theo trace, 100 ở 10/s, 1k ở 100/s, 10k ở 1.000/s, 100k tải thích ứng | 20 |
| Q4 | 10 giây mỗi pha ở 10, 100 và 10 tin/s. Trong pha giữa một consumer nghỉ 50 ms mỗi tin, tối đa 20/s | 4 |
| Q5 | 10k checkpoint sau 25%, mở lại cùng group, đọc đoạn cũ từ đầu rồi đọc toàn bộ. 50k trên 8 shard với 1, 2, 4, 8 consumer | 20 |
| Q6 | 100 tin, 6 kiểu lỗi, mỗi kiểu 2 lần | 12 |

Mỗi profile có 16 ca hiệu năng × (1 khởi động + 3 đo) và 12 lượt phục hồi. Sáu profile có 456 lượt chính thức gồm 96 lượt khởi động, 288 lượt đo hiệu năng và 72 lượt phục hồi. Thêm 18 Q0 trên S/M/L, 72 pilot và 6 smoke thành **552 lượt**. Không nhân chéo mọi kích thước với mọi cấu hình. Lệnh init độc lập không tính vào ma trận.

Trace lấy chênh lệch thời gian thu thực tế của 1.000 tin đầu, hệ số thời gian 1. Hạn phát các mức cố định được lập trước, không dời theo ACK. Nếu chậm, các tin đến hạn tiếp tục tích lũy. Saturation bắt đầu 1.000/s, mỗi 10k tin tăng gấp đôi nếu lag dưới 500 và thời gian vượt lịch dưới 100 ms, ngược lại giảm một nửa đến sàn 500/s. Ghi từng mức, không coi mức cao nhất là công suất bền vững.

Q6 kết thúc cưỡng bức client trước ACK, sau ACK, khi gửi, hoặc sau khi đọc một nhóm pending lớn hơn để thử reclaim. Khi producer chết, 10 tin đã được xác nhận, ID 10 còn bất định được gửi lại cùng phần còn lại. Chỉ cho phép trùng ID bất định ở kịch bản này. Hai ca còn lại dùng SIGKILL broker sau ACK phát hoặc khi consumer đã commit 25%. Kiểm tra lại toàn bộ bằng group mới. Redis còn có phép thử riêng trong Q0, tạm hạ trần bộ nhớ dưới lượng đã dùng, yêu cầu từ chối ghi rõ ràng và xác minh 32 tin cũ còn nguyên sau khi khôi phục trần. Đây là phép thử chính sách khi đầy bộ nhớ, chưa đo chi phí duy trì bộ dữ liệu lớn gần trần RAM.

## Chọn cấu hình và kiểm soát

- Ngân sách tổng 8 CPU và 5 GiB gồm cả client. Broker 3 GiB, client 2 GiB. Smoke và init dùng tổng 2 CPU và 2 GiB. Không cấp swap. Máy chủ kiểm tra tiến trình, RAM, CPU, swap và ổ đĩa. Từ phiên msg2, bộ đệm bản tin giữ tối đa 384 MiB gồm cả ID, ghi phần vượt ngưỡng vào tệp tạm và chỉ đọc khi phát từng lô. Chi phí ghi tệp nằm trong prepare_s, đọc lại nằm trong thời gian phát. Ghi nhận lượng dữ liệu tạm qua spilled_bytes. Giới hạn 7,5 MB mỗi tin vẫn áp dụng.
- [Ba cấu hình pilot](../phase5/plans.py) ghép CPU broker/client 2/6, 4/4, 6/2 với 1, 4, 8 shard và 1, 2, 4 producer/consumer. Batch theo broker. Kafka và Redpanda thử lần lượt không nén, LZ4 và Zstd. Cách ghép này đánh giá cấu hình tổng thể, không tách quan hệ nhân quả của từng tham số.
- Chỉ xét pilot vượt cả bốn kiểm tra. Điểm nội bộ mỗi profile dùng 20% throughput tối đa, 20% throughput stress, 35% P99 ACK xấu hơn giữa stress và trace, 15% CPU và 10% RAM. Chỉ số càng lớn càng tốt chia cho cực đại, chỉ số chi phí lấy cực tiểu chia cho giá trị đo. Khóa trước official bằng checksum mã, fixture, image, client, máy và cấu hình. Ước lượng thời gian truyền theo capacity pilot và thời lượng tối thiểu mỗi trace, chưa tính khởi động, prefill, replay hay thời gian chờ phục hồi.
- Mỗi lượt có namespace riêng, không xóa volume để ép cache lạnh. Ghi rõ chi phí khởi động dịch vụ, chuẩn bị dữ liệu và prefill. Application throughput đo đến ACK cuối. CPU, RAM, mạng và I/O lấy mẫu theo cgroup bao gồm kiểm tra cuối luồng. Khi bộ đếm bị reset do restart, để trống phần không đo liên tục được. Dung lượng dùng du trước và sau, có thể gồm tác vụ nền và xóa segment bất đồng bộ.
- Throughput theo tin/s và MB/s của JSON. Độ trễ P50, P95, P99, max tính bằng ms từ lịch phát và từ lúc gọi gửi. Q2 đo từ đầu đọc. Backlog là số tin đến hạn chưa được ACK. Lag là số tin đã xác nhận phát nhưng chưa commit. Thời gian chờ phát cộng dồn theo tin, không phải thời gian CPU bị chặn. Tỷ số tăng tốc lấy throughput ACK trung bình chia cho mức một consumer. Hiệu suất bằng tỷ số đó chia số consumer. Jain đo độ cân bằng số tin giữa các consumer.
- Báo cáo giữ từng lần thử, mean, median, min, max và độ lệch chuẩn mẫu khi đủ lượt. Thiếu Q0, thiếu warm-up hay lượt lỗi thì không tổng hợp ca đó. Khi lựa chọn, ưu tiên đúng dữ liệu, độ tin cậy, phục hồi, xử lý tải thật và burst, latency, tài nguyên, tích hợp A2 rồi vận hành. Tách ứng viên tốt nhất theo từng tiêu chí. So chi phí chuyển đổi với lợi ích thực tế khi Kafka cũng đáp ứng tải.
