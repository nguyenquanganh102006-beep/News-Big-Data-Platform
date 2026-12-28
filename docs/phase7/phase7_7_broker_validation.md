# Phase 7.7.4 · Quyết định về RabbitMQ

**Quyết định** — Giữ hàng đợi AMQP bền vững trong hệ thống tích hợp. Cần kiểm chứng lại việc khởi động broker khi đang có micro-batch chứa bài tai nạn ở B6 trước khi nghiệm thu phục hồi.

Phase 5 dùng [adapter RabbitMQ Streams](../../phase5/adapters/rabbitmq_streams.py). Tên cấu hình `rabbitmq-durable` ở đó chỉ một stream cho mỗi shard. Phase 7 dùng [RabbitMQ 4.1 trên một máy](../../infra/phase7/compose.yaml), [relay Pika](../../phase7/relay.py) và [Flink Java](../../phase7/flink/src/main/java/org/newsplatform/Phase7Stream.java). Relay khai báo hàng đợi `a2.phase7.articles` bền vững, không chỉ định kiểu bằng `x-queue-type`. Không suy ra khả năng nhân bản của queue từ RF2 của HDFS.

## So sánh theo triển khai thực tế

| Tiêu chí | RabbitMQ Streams ở Phase 5 | AMQP durable queue ở Phase 7.7 |
|---|---|---|
| Publisher confirmation | Gửi theo lô, chờ callback xác nhận theo publishing ID. | Gửi từng tin với `mandatory=True`, chờ confirm đồng bộ. Chỉ ghi receipt sau khi gửi xong manifest. |
| Cách tiêu thụ | Đăng ký nhận theo shard, broker gửi theo credit. | Một nguồn Flink dùng `basicGet` thủ công, rồi chia theo khóa bài. |
| Offset và ACK | Lưu offset cuối của dãy liên tiếp đã xử lý, xác minh bằng truy vấn lại. Tiếp tục ở offset cộng một. | Delivery tag chỉ có hiệu lực trong channel. ACK nhiều tag đến mốc của checkpoint hoàn tất. |
| Phát lại | Đọc từ offset còn lưu hoặc từ bản ghi đầu còn giữ. | Mất kết nối thì tin chưa ACK được giao lại. Muốn đọc lại tin đã ACK phải phát từ Bronze với manifest và thứ tự dòng ban đầu. |
| Retention | Đọc xong vẫn còn trong log. Segment 64 MiB, adapter không đặt thời hạn xóa. | Tin đã ACK rời hàng đợi. Relay không đặt TTL, phải theo dõi đĩa khi backlog tăng. |
| Điều tiết tải | Credit tính theo chunk. Kích thước fetch chỉ là gợi ý. | Tối đa 64 tin chưa ACK. Khi bật gom lô, nguồn ngừng lấy thêm ở 16 MiB, có thể vượt tối đa một tin. HTTP gửi tối đa 16 MiB mỗi lần. |
| Checkpoint | Adapter lưu offset theo shard. Muốn dùng với Flink cần đồng bộ offset với checkpoint, bao gồm phục hồi và thứ tự giữa các shard. | Barrier đồng bộ buộc gửi hết phần còn chờ trước khi hoàn tất checkpoint. Nếu thiếu số thứ tự hoặc HTTP thất bại thì không xác nhận phần chưa hoàn thành. |
| Độ bền | Phase 5 tạo stream với một replica ban đầu, dùng volume. | Volume broker, hàng đợi durable và message persistent. HDFS giữ bản gốc. Mất cả volume broker vẫn cần đối chiếu receipt và phát bù từ Bronze. |
| CPU và RAM | Phải tính chi phí giữ log, credit và client theo shard. [Phương pháp Phase 5](../phase5_benchmark_methodology.md) đo workload riêng. | Đo riêng container RabbitMQ trong luồng tích hợp ở bảng dưới. Hai workload khác nhau nên chưa thể kết luận giao thức nào ít tốn tài nguyên hơn. |

## Đo trong hệ thống tích hợp

Lượt `d8b4990cf8eb44e7b8f67811e6d9d3b8` chạy mã `5ea0e33` trước tối ưu, hàng đợi trống, 1.000 bài RSS, chưa bật micro-batch. [Cách chạy lại](phase7_7_benchmark_methodology.md) · [JSON](phase77/baseline01/run.json) · [Trace](phase77/baseline01/stages.jsonl.gz) · [Tài nguyên](phase77/baseline01/resources.jsonl.gz).

| Chỉ số | Kết quả | Cách tính |
|---|---:|---|
| Relay gửi có xác nhận | 21,09 tin/s | 1.000 lần gửi trong 47,409 giây từ lúc bắt đầu lần gửi đầu đến khi xác nhận lần cuối, gồm khoảng nghỉ giữa các lần gửi |
| Flink nhận từ hàng đợi | 1,33 tin/s | 1.000 lần nhận thành công trong 752,257 giây tính tương tự với `rabbit_basic_get`, gồm thời gian dừng lấy tin |
| Ghi Gold | 1,254 tin/s | Từ đầu đợt Bronze đến timestamp commit cuối |
| Độ trễ P95 | 69,11 ms gửi và xác nhận, 3,27 ms lấy tin | Chỉ tính thời gian từng lời gọi thành công. Pika gộp gửi và chờ confirm |
| Backlog | Đỉnh quan sát 908 tin sẵn sàng, P95 chờ 642,49 giây | Trường `ready` khi lấy tin, thời gian từ trước khi relay gửi đến lúc nguồn nhận |
| Thời gian đến khi hàng đợi rỗng | 807,179 giây | Từ lúc bắt đầu ghi Bronze đến khi quan sát cả ready và unacked bằng 0 |
| ACK và giao lại | 1.000 ACK, 0 redelivery | Tổng `acked` của 111 callback checkpoint, gồm checkpoint rỗng. 1.000 commit, 1.000 khóa hiện qua API |
| Container RabbitMQ | 0,388 lõi trung bình, đỉnh working set 258,70 MiB | 313,009 CPU-giây trong 806,225 giây giữa mẫu đầu và cuối của 162 mẫu. Giới hạn 0,75 lõi và 768 MiB |

Tổng thời gian trong 1.000 lời gọi gửi có confirm là 8,155 giây. Worker mất 781,41 giây trong tiến trình khác. Hai khoảng có thể chồng nhau. Chênh lệch tốc độ gửi và nhận phù hợp với hiện tượng dồn hàng khi phía sau xử lý tuần tự. Số liệu này chưa xác định thông lượng tối đa của RabbitMQ. Việc chuyển sang Streams chỉ đáng xem xét lại khi cần nhiều nhóm đọc độc lập cùng lịch sử hoặc khi đo được broker giới hạn thông lượng sau tối ưu.

## Giao lại và ranh giới phục hồi

Tin hợp lệ nhận HTTP 204 sau công bố Silver và commit Gold hoặc xác minh thao tác đã ghi. Tin lỗi phải lưu bằng chứng và cách ly. Nếu lỗi giữa commit và ACK, [worker](../../phase7/stream.py) kiểm tra message ID và hash payload khi phát lại. Một manifest gửi dở cũng có thể làm trùng tin. Cơ chế này cho phép giao ít nhất một lần và kiểm soát ghi trùng tại đích. Receipt ở MongoDB có thể khiến relay bỏ qua manifest đã gửi, nên khi mất volume phải kiểm kê message ID đã commit trước khi phát bù.

[Thử lỗi Phase 7.5](phase7_5_recovery.md) dừng RabbitMQ khi còn tin chờ, thu đủ 24/24 tin thường. Từ yêu cầu dừng đến khi quan sát commit trở lại mất 20,33 giây và đến khi hàng đợi rỗng kèm checkpoint mới mất 40,45 giây. [Kết quả gốc](faults.json) thuộc phiên bản trước tối ưu. Lượt baseline mới có `recovery.status = not_run`.

**B6 còn cần xác minh** — Dừng broker khi lô có bài tai nạn đã được xác nhận gửi nhưng chưa ACK. Lưu tập ID, revision, checkpoint trước lỗi và thời điểm gián đoạn. Khi phục hồi, đối chiếu từng ID, fingerprint, membership, thương vong, provenance và ChangeSet với lượt không gây lỗi. Ghi số bản tin được giao lại, số thao tác trùng, số tin đã confirm bị mất, thời gian đến commit đầu tiên và đến checkpoint mới khi hàng đợi trống và DuckDB đã đồng bộ. Chưa dùng kết quả 24 tin thường để kết luận về đường xử lý mới.
