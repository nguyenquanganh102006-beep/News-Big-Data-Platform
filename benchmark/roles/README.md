# Benchmark theo vai trò

Kế hoạch: `plan/benchmark_kien_truc_theo_vai_tro.md`.

### P4 Redis List và đối chứng Kafka trên W1

Chạy `simple_service_lifecycle.py --candidate redis-broker --experiment <experiment> --origin W1-1000-s20261201-representative-v1`
trong chuỗi benchmark. Bài thử dùng Redis riêng, AOF đồng bộ mỗi lần ghi,
không loại key khi đầy bộ nhớ. Mỗi lượt có một producer và một consumer
độc quyền. Queue, kho cache và kho Gold dùng các service riêng.

Hai cấu hình của adapter thử nghiệm nhận tối đa 1 hoặc 512 tin mỗi lần.
Cả hai cùng gán offset theo thứ tự Bronze và lưu dấu vân tay để phát hiện
gửi lại. Khi ACK, Redis bỏ nội dung tin nhưng giữ dấu vân tay. Chi phí bộ
nhớ này tăng theo số tin. Replay toàn bộ cần nguồn Bronze.

Đối chứng thứ ba dùng trực tiếp `ArticleQueue.take/ack/recover` cũ. Đầu vào
được LPUSH dưới dạng chuỗi UTF-8 để giữ nguyên bytes của W1 khi đọc lại.
Producer cũ chuẩn hóa bài trước khi gửi nên không dùng ở phép đối chiếu này.
Số thứ tự do bài thử gán sau khi kiểm tra bytes. Redis List cũ không lưu
offset. Báo cáo tách kết quả journal bình thường khỏi `legacy_recovery_order_gate`.
Trong kiểm thử mô phỏng, tin 0 đang xử lý được xếp sau tin 1 và 2 khi
khôi phục. Cần đọc kết quả native trong báo cáo trước khi kết luận về server.

1. Dùng [CLIENT REPLY SKIP](https://redis.io/docs/latest/commands/client-reply/)
   trên kết nối riêng để bỏ phản hồi của lệnh gửi đầu tiên. Sau timeout,
   kiểm tra bytes qua kết nối khác rồi gửi lại cùng offset và nội dung.
2. Cho tiến trình consumer thoát đột ngột trước khi ghi journal. Gửi thêm
   tin và kiểm tra consumer mới lấy lại các tin cũ theo đúng thứ tự.
3. Cho consumer thoát sau khi DuckDB commit và trước ACK. Mở lại journal,
   kiểm tra offset đã xử lý và xác nhận phát lại không tạo thêm bài.
4. So từng offset, fingerprint, trạng thái và dữ liệu bài với journal
   Kafka đã lưu của lượt Polars W1. Đối chiếu này chỉ kiểm tra tính đúng.
   Đo tốc độ cần cùng điều kiện phát và ngân sách tài nguyên.

Bằng chứng nằm trong `broker_checks/<trial>/broker_validation.json`.
Sau bước này, `broker_restart.py` chuẩn bị hai hàng đợi riêng. Mỗi hàng
đã ACK tin đầu, đã commit journal nhưng chưa ACK 1 hoặc 512 tin tiếp,
còn 998 hoặc 487 tin chờ nhận. Worker đóng client và journal trước khi
lifecycle gửi SIGKILL tới ID đã kiểm tra của riêng container `broker-redis`.
Sau khi khởi động lại cùng container, worker mới kiểm tra Redis run ID,
số lượng từng nhóm, thứ tự, khả năng nhận diện retry và dữ liệu journal
cuối cùng so với Kafka. Hai tệp `restart_stage.json` và
`restart_validation.json` nằm cạnh báo cáo broker. Kết quả chỉ được tính
khi lifecycle xác nhận đủ hai giai đoạn, cùng container và mã thoát 137.

Phạm vi này chưa bao gồm mất điện, lỗi giữa các lệnh trong Lua, Silver,
Gold hay dashboard. Báo cáo
[24 nhật ký Kafka](../results/w1_journal_audit_rounds_1_3.json) chỉ ghi
kết quả đối chiếu Kafka của ba vòng streaming.

### P3 CouchDB — bài thử đã chuẩn bị, chưa chạy dịch vụ thật

`serving_couchdb.py`, `couchdb_fact_probe.py`, `couchdb_fact_lifecycle.py` và `compose_couchdb.yaml` chuẩn bị kiểm toàn bộ typed facts của cả hai Gold trên CouchDB 3.4.2 riêng, một node, không mở host port. Mỗi hàng thành một document có trường mang type tag để giữ SQL NULL/JSON null, Unicode, số và hàng trùng. Đây là control bảo toàn dữ liệu; chưa phải mô hình document tối ưu truy vấn hay thay thế event writer.

Generation chỉ được công bố qua document `current` sau khi đối chiếu đủ mọi hàng; cập nhật pointer dùng `_rev` để từ chối writer cũ. Probe sẽ thử bulk có một document conflict và một document thành công, generation thiếu manifest không được công bố, cùng reader giữ generation cũ sau khi đổi pointer. Không coi bulk là giao dịch nhiều document; theo [CouchDB bulk API](https://docs.couchdb.org/en/stable/api/database/bulk-api.html), phải kiểm từng phản hồi. CAS theo [document API](https://docs.couchdb.org/en/stable/api/document/common.html). Năm unit test của adapter đạt trên mô hình HTTP giả lập, gồm từ chối manifest đã đổi sau publish; chưa chứng minh CouchDB thật, W6 hay độ bền sau crash. Lượt dịch vụ thật được xếp sau PostgreSQL, không dựng song song với phép đo processor.

### P3 SQL concurrency — đã chuẩn bị, chưa có số đo PostgreSQL thật

`query_postgres.py` mở rộng `query_trial.py` cho private PostgreSQL 16.6. `sql_query_lifecycle.py` xếp 30 lượt: DuckDB/PostgreSQL × 1/5/10 client × N5, thứ tự xen kẽ với seed cố định, có ghi nền một event/article/link tổng hợp trong giao dịch. Bộ fact dùng cùng dữ liệu dashboard canonical đã chuẩn hóa; mọi hàng nhập PostgreSQL được so typed hash trước commit và từ reader mới sau commit, rồi toàn bộ query ở hai trạng thái được đối chiếu với DuckDB độc lập. PostgreSQL dùng [Repeatable Read](https://www.postgresql.org/docs/16/transaction-iso.html), không dùng Read Committed cho nhiều truy vấn cần cùng snapshot. `SUM(bigint)` có thể trả [NUMERIC](https://www.postgresql.org/docs/16/functions-aggregate.html); chỉ chuyển Decimal nguyên chính xác sang int, không qua float và không đổi NULL thành 0.

Ngân sách vai trò bằng nhau: DuckDB worker 2 CPU/5 GiB; PostgreSQL worker 1 CPU/4 GiB cộng server 1 CPU/1 GiB, kiểm cả cgroup trong worker và cấu hình server. Server dừng trước lượt DuckDB. Đây là query-core với schema/facts chuẩn hóa, cache lặp lại, transaction ở client/server; chưa phải toàn bộ Gold writer, truy vấn dashboard thật hay cold OS cache. Không chọn store thắng từ riêng các lượt này. Năm test chuẩn hóa/kết nối đã đạt; Compose và Python đã kiểm cú pháp. Lượt server thật được xếp sau CouchDB, chưa chạy.

### P3 MongoDB — đã chuẩn bị, chưa build/chạy server thật

`Dockerfile.mongo`/`mongo_image_build.py` chuẩn bị image riêng thêm [PyMongo 4.11.3](https://pypi.org/project/pymongo/4.11.3/), giữ nguyên image baseline. `serving_mongodb.py` giữ mọi typed fact của cả hai Gold trong document có type tag, kể cả timestamp microsecond, số nguyên lớn, hàng trùng và SQL NULL/JSON null. Năm unit test với collection giả lập đạt; đây chưa phải kiểm chứng BSON/server thật, truy vấn native hay mô hình writer hoàn chỉnh.

`mongo_fact_lifecycle.py`/`mongo_fact_probe.py` sẽ khởi động MongoDB 7.0.16 riêng, replica set một member, không host port. Probe nhập/đọc lại toàn bộ facts và thử [giao dịch native](https://www.mongodb.com/docs/languages/python/pymongo-driver/current/crud/transactions/) cập nhật event/link/review: reader ngoài transaction chưa thấy dữ liệu dở, snapshot mới thấy commit, lỗi duplicate key phải rollback cả ba collection. Cấu hình `majority` + journal được đọc lại từ driver; một member không chứng minh HA/failover hay replication nhiều node. Worker 1 CPU/3,5 GiB cộng server 1 CPU/1,5 GiB, dừng server sau probe và giữ volume bằng chứng. Build và service probe xếp sau SQL concurrency; chưa có kết quả MongoDB thực tế.

### P3 Redis serving — đã chuẩn bị, chưa chạy server thật

`serving_redis.py` lưu typed facts theo generation bất biến, chỉ công bố pointer sau đối chiếu toàn bộ hàng; WATCH/CAS từ chối publisher cũ hoặc writer cạnh tranh. Bảy test mô hình KV/WATCH đạt, gồm giữ hàng trùng/NULL/Unicode, snapshot thay đổi vẫn đọc được bản cũ, dữ liệu ghi dở và nguồn bị sửa. Chưa chứng minh API hay persistence của Redis thật.

`redis_fact_lifecycle.py`/`redis_fact_probe.py`/`compose_redis_serving.yaml` sẽ thử Redis 7.4.2 riêng, không host port, AOF `appendfsync always`, không bỏ fsync trong rewrite, không eviction. Sau khi ACK toàn bộ hai Gold và fixture tổng hợp, coordinator SIGKILL đúng container rồi khởi động lại cùng volume/container, dùng client mới so mọi giá trị và pointer. Phạm vi là process restart sau ACK, chưa phải mất điện, replication hay lỗi giữa một write đang chạy. Theo [Redis transactions](https://redis.io/docs/latest/develop/using-commands/transactions/), EXEC có lỗi runtime không rollback các lệnh khác; probe phải ghi nhận giới hạn này thay vì đánh dấu hỗ trợ rollback. Các key cố ý sai chỉ thuộc fixture không công bố; generation chứa Gold không bị cập nhật dở. [AOF](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/) được kiểm bằng cấu hình đọc lại và readback thực sau restart, không suy từ tên file. Worker/server cộng 2 CPU/5 GiB. Lượt thật xếp sau MongoDB, chưa chạy; không phải thử broker P4 hay chọn store thắng.

### P3 Neo4j — đã chuẩn bị, chưa chạy server thật

`neo4j_graph.py`/`neo4j_graph_probe.py` dựng graph bài–sự kiện–địa danh được ghi nhận từ canonical query facts trên Gold thật. Giữ cả bài chưa gắn sự kiện và cạnh trùng nếu có; kiểm toàn bộ thuộc tính/cạnh của mô hình trước khi đánh dấu run sẵn sàng. Địa danh hoàn toàn thiếu có ID riêng theo event, không suy ra các vụ đó ở cùng nơi. Địa danh trùng chuỗi chỉ là cùng giá trị được báo cáo, không phải thuật toán matching mới. Thương vong NULL giữ NULL trong tổng hợp, không thay bằng 0.

Ba truy vấn Cypher đối chiếu với SQL tương đương; native transaction phải rollback cả update/create trước lỗi uniqueness. Neo4j 5.26.0 Community riêng dùng transactional HTTP API đã deprecated trong bản này để làm control chức năng; không coi timing HTTP N1 là Bolt benchmark hay kết luận hơn SQL. Theo [Neo4j error handling](https://neo4j.com/docs/http-api/current/error-handling/), phải kiểm danh sách `errors` trong body, không suy thành công từ HTTP 200. Bốn test codec/model đạt; Python/Compose đã kiểm cú pháp, server chưa chạy. `simple_service_lifecycle.py` chỉ cho chọn service trong allowlist, giữ 2 CPU/5 GiB tổng worker/server, không host port, dừng riêng service sau probe. Bài thật xếp sau Redis serving; không thay event store hay gọi là đủ mọi trường Gold.

P0 hiện có công cụ đóng băng code/dataset và adapter A2 nghiệp vụ đầy đủ dùng Kafka thật. Experiment `roles_20261201_v2` đã có 5 lượt W1 cold qua Silver/UI và Gold reference. Spark hybrid đã qua W0 Silver và một lượt Runtime backfill 500 bài, cùng đầy đủ post-validation như Polars. Đây là bằng chứng chức năng, chưa đủ chọn processor thắng. Các ứng viên còn lại trong `inventory.yaml` vẫn chờ triển khai/đo.

Fault test v2 sau Silver phát hiện review payload/fingerprint đổi chỉ vì hai cột metadata rỗng xuất hiện khi mở cache. Đã ổn định hai cột này ngay từ prepare lần đầu, kiểm tra lại schema/payload/fingerprint và tạo `roles_20261201_v3`. Dữ liệu, review annotations, mô hình, MatchConfig và quy tắc đo được giữ nguyên; không gộp số đo v2 với v3.

`p0_queue.py` chờ container fault cụ thể kết thúc và yêu cầu đủ năm case (control + bốn điểm lỗi) đạt. Sau đó chạy lại functional gates, tạo fixture lớn, 5 cold + 5 warm và Gold reference. Trạng thái ở `p0_queue.json`, log riêng từng attempt. Hoàn tất hàng đợi này chưa có nghĩa đã hoàn thành toàn bộ P0/P1–P8. Khi resume, không chạy lại lúc controller hoặc worker cũ còn sống; evidence đã chấp nhận phải còn đúng SHA256.

`post_baseline.py` quan sát PID/creation time của controller đang sống, yêu cầu baseline hoàn tất rồi mới chạy gate Structured Streaming, một lượt W3 đầy đủ và loạt W2 Polars/Spark. Lượt W3 ghi riêng 238 bản ghi lỗi đầu vào trong fixture v3; đối chứng phải tái hiện đúng từng lỗi, không bỏ qua một prefix dữ liệu. Bảng so sánh kiểm tra từng dòng; tối đa 100 ví dụ lỗi được lưu nhưng tổng số dòng sai vẫn đếm đầy đủ.

### Processor đang chuẩn bị

`processors/partition.py` giữ chung hợp đồng global dedup, cache và schema. Spark RDD, Structured Streaming và Flink chỉ thay phần dispatch row NLP. Structured Streaming dùng query tồn tại trong phiên owner, handoff file và Python executor; gate buộc chạy thêm một microbatch cập nhật tổng hợp ngoài bộ raw bất biến. Journal, matching và publication vẫn thuộc Runtime; không coi đây là native Kafka/checkpoint của từng framework.

Flink ở `java/` và `processors/flink.py` mới là prototype chưa build/benchmark: job DataStream hữu hạn cho mỗi frame, map task gọi Python child và trả PID để kiểm tra nơi NLP chạy. Mã dùng API [fromData](https://nightlies.apache.org/flink/flink-docs-release-2.0/api/java/org/apache/flink/streaming/api/environment/StreamExecutionEnvironment.html) và [RichFunction.open](https://nightlies.apache.org/flink/flink-docs-release-2.0/api/java/org/apache/flink/api/common/functions/RichFunction.html), pin Flink 2.0.0 trong POM. Không mô tả prototype này là cluster hay job Kafka liên tục.

`build_java.py` build bằng Maven/JDK đã chọn, lưu log, source SHA và jar SHA dưới `architecture_benchmark/tools/<build_id>`. Script từ chối build khi controller/worker đo còn chạy. Sau build, truyền `ROLE_FLINK_JAR=/project/data_artifacts/architecture_benchmark/tools/<build_id>/flink-row-processor.jar` vào worker và chạy `processor_check.py --processor flink`. Build thành công vẫn chưa phải functional pass.

## Runner hiện tại

`live_trial.py` gọi `a2.runtime.Runtime` thật với producer phát theo lịch, Kafka riêng, journal/Silver/Gold trên Linux volume và publication dashboard riêng. Nó khác smoke hữu hạn `baseline.py` bên dưới. Cả hai đều không thay pointer dashboard production.

`suite.py` chạy tuần tự 5 lượt cold hoặc warm và kiểm tra Silver đối chứng, dữ liệu địa lý phục vụ và dashboard AppTest sau từng lượt. `eligibility.json` chỉ xác nhận các gate hiện có; chưa đủ để chọn kiến trúc thắng hoặc chứng minh phục hồi lỗi.

`gold_reference.py` bổ sung đối chiếu Gold cuối cùng từ Silver đối chứng: tập thành viên, tổng hợp, quyết định gán và review. Bỏ qua ID sinh ra, thời điểm chạy và đường dẫn vật lý của review đã có article_key; giữ nguyên null, thương vong, phiên bản, điểm matching và payload. Chạy gate này ngoài khoảng đo hiệu năng.

Transport-bypass reference phải sắp input theo `article_key`, giống SQL `State.frame()`, trước fit TF-IDF. Trên W3, thứ tự khác tạo sai lệch khoảng 1e-14 ở hai cột cosine dù toàn bộ trường khác khớp; không làm tròn hoặc nới tolerance để cho qua fingerprint. Lưu lần lỗi trước sửa trong `failures/order01`; chạy lại đối chiếu đầy đủ với đúng hợp đồng thứ tự của journal.

`processor_check.py --processor spark` kiểm tra đầy đủ trường Silver trên Spark thật và kiểm tra lần chạy cache với thứ tự đảo ngược. Adapter chia NLP theo partition nhưng khử trùng toàn cục và matching vẫn ở driver; đây là cấu hình hybrid. Chế độ `inline` chỉ kiểm tra biên serialize Python, không phải bằng chứng Spark hoạt động. Chưa xếp hạng Spark khi gate và benchmark toàn luồng chưa hoàn tất.

`continue_p0.py --controller-pid <PID>` chỉ nhận PID của controller cold đang sống, chờ tiến trình đó kết thúc rồi yêu cầu suite hoàn thành thành công. Sau đó chạy lần lượt Gold gates, Spark W0 và 5 lượt baseline warm. Một lỗi sẽ dừng hàng đợi và giữ log; không tự khởi động lại controller cũ. Theo dõi `continuation.json`; file lock không tự chứng minh tiến trình còn sống.

Ví dụ trong worker (chạy tuần tự, tránh tải benchmark song song):

```text
python benchmark/roles/processor_check.py --experiment /project/data_artifacts/architecture_benchmark/<experiment_id> --processor spark
python benchmark/roles/gold_reference.py /project/data_artifacts/architecture_benchmark/<experiment_id>/runs/<trial_id>
```

Các bộ lớn W2/W3, lỗi/restart W5, truy vấn W6 và các vòng P1–P8 còn phải thực hiện. Kết quả gate hiện tại không thay thế các yêu cầu đó.

Các runner mới cần chạy gate chức năng trước khi xếp hạng:

- `workloads.py`: tạo fixture bất biến W1 lớn, W2, W3 hoặc W4. W3 giữ bản ghi lỗi đầu vào trong raw và ghi số cần quarantine riêng; không dùng runner mặc định coi mọi dòng đều hợp lệ cho fixture này.
- `bulk_trial.py`: producer Kafka thật → Runtime drain theo watermark đóng → Silver → hai nhánh Gold → private publication → replay. Tách thời gian enqueue, drain, setup và CPU cgroup của cả worker (bao gồm JVM); chưa bao gồm CPU broker trong số này. Dùng `--processor polars|spark`; Spark vẫn là hybrid.
- `fault_trial.py`: control không lỗi và bốn điểm owner process chết đột ngột (`os._exit`, không chạy finally): sau journal, sau Silver, trước/sau publication. Restart bằng process mới, kiểm tra Kafka commit, số khóa và Gold đối chứng. Đây không phải bằng chứng chịu mất điện/fsync hay lỗi broker. W5 còn các bài cập nhật, đến muộn và thay version.
- `baseline_summary.py`: báo cáo riêng cold/warm, từng lượt và phân phối p95; chỉ tính khoảng bootstrap từ 5 lượt trở lên. Ghi riêng Gold gate chưa chạy, không suy ra kiến trúc thắng từ baseline.
- `validate_one.py <trial> [<trial> ...]`: chạy tuần tự reference, geography serving, dashboard AppTest và Gold reference; lưu từng attempt dưới `checks/<id>` đủ ngắn cho tên file tạm Windows. Một lượt full-business functional pass vẫn không thay cho đủ repetition, resource/fault gate và benchmark.

Trong Gold reference, hai cột `body_fetch_status`/`body_fetch_url` có thể vắng ở prepare lần đầu và tồn tại với toàn null sau cache. Gate kiểm tra toàn null trước khi thêm cột rỗng vào reference; các trường còn lại vẫn đối chiếu đầy đủ. Không bỏ qua fingerprint khác một cách tổng quát.

Chạy ở repo root, Python environment của dự án, `PYTHONPATH=src`, `PYTHONUTF8=1`, `POLARS_MAX_THREADS=2`, `OMP_NUM_THREADS=2`:

```powershell
.venv/Scripts/python.exe benchmark/roles/experiment.py init --name <experiment_id>
.venv/Scripts/python.exe benchmark/roles/experiment.py dataset
.venv/Scripts/python.exe benchmark/roles/auxiliary.py
docker compose -f benchmark/roles/compose.yaml up -d --wait kafka
.venv/Scripts/python.exe benchmark/roles/baseline.py
.venv/Scripts/python.exe benchmark/roles/experiment.py status
.venv/Scripts/python.exe benchmark/roles/report.py
```

`init` không ghi đè experiment đã có. `dataset` tạo bộ 500 bài hợp lệ, seed cố định, tăng tỷ lệ bài tai nạn để kiểm tra nghiệp vụ. Bài thiếu ngày vẫn ở catalog đóng băng và có fixture chỉ mục riêng. Không dùng bộ này như mẫu đại diện tốc độ production.

`baseline.py` dùng cổng Kafka 39092, topic/group riêng và journal trong từng trial; gọi logic chuẩn hóa/lọc/trích xuất/embedding/matching thật. Nội dung đã lưu được phát lại, không truy cập mạng lấy thân bài trong thời gian đo. Producer không nhận nhãn Silver. Một manifest phục vụ riêng được tạo trong trial; không gọi `a2.publish` hoặc thay pointer dashboard thật.

Host-native smoke là bài chẩn đoán chức năng và profiling, chưa dùng để xếp hạng với Spark/Linux-volume. Experiment v3 đã có baseline 5 cold/5 warm, full-history Native, fault publication và late/update/version fixtures. P0 vẫn còn matching-only, tải live 10K và concurrency qua publication thật; các gate query-core hay static reader hiện có chưa thay thế những bài này.

Kết quả: `data_artifacts/architecture_benchmark/<experiment_id>/`. Lượt lỗi giữ nguyên cùng log và kết quả, lượt thử lại có ID mới. Không xóa hoặc thay các kết quả 28 lượt benchmark cũ.

## Các gate bổ sung sau baseline

- `update_trial.py --experiment <experiment>`: W5 tổng hợp qua Kafka/Runtime thật, kiểm tra cùng URL đổi nội dung, bài đến muộn, ảnh chụp cũ, replay offset và dựng lại cache khác version. Chỉ dữ liệu riêng; chưa được coi đạt cho đến khi có `update_validation.json` trạng thái passed.
- `matching_trial.py --experiment <experiment>`: W4 từ Silver đóng băng, chạy cả hai projection. Timer này không có Kafka/lọc/trích xuất/publication. Mode thứ hai có thể dùng lại vector của mode đầu, nên không dùng hai timer này để xếp hạng batch so với stream.
- `query_trial.py <trial> --clients 1|5|10 [--writes]`: W6 truy vấn trên bản sao facts đã chuẩn hóa, kiểm tra snapshot nhất quán khi thêm/xóa một sự kiện tổng hợp. Tách thời gian chuẩn bị; reviews chỉ gồm pending giống dashboard reader. Chưa phải cold-cache, browser hoặc đường publication A2 đa process.
- `live_trial.py ... --read-clients 1|5|10`: thêm các client đọc bằng dashboard database reader trực tiếp trên snapshot riêng trong lúc Runtime đang xuất thế hệ mới. Mỗi request ghim một manifest; kiểm tra counts, khóa/link và revision không lùi. Lưu `publication_reads.json`; gate yêu cầu mọi client có đọc và quan sát ít nhất hai generation. Đây là bài tải khác baseline không có reader; không trộn số đo hai profile.
- `live_trial.py ... --processor polars|spark|structured|flink`: chọn processor cho live W1. Mặc định Polars; adapter khác giữ nguyên owner/journal/matching và chỉ thay NLP theo partition. Engine khởi động trước khi phát tin, còn chi phí Python task/microbatch khi nhận tin nằm trong latency. Lưu startup, CPU, source adapter và scope riêng. CLI mới chưa phải bằng chứng các lựa chọn đã qua gate toàn luồng hoặc đủ repetition.
- `validate_worker.py <trial>`: kiểm tra reference → serving → AppTest → Gold trong worker Linux cố định. Hydrate archive trên host trước khi gọi. Không đồng thời chạy validator với lượt đo khác.
- Sau cả bốn gate, validator thu hồi bản tạm Linux bằng `release_work.py`: yêu cầu archive đúng SHA, host đã hydrate, result/catalog và bốn report khớp hash; chỉ xóa chính xác các thư mục benchmark được kiểm tra trong `/work/<experiment>`. Giữ archive đầy đủ, bản hydrate, catalog đối chứng và hash Gold đối chứng. Lượt lỗi không được thu hồi. Việc này nằm ngoài timer và hoàn tất trước lượt đo tiếp theo; không tác động Bronze/Silver/Gold chính.
- `bulk_trial.py` kiểm tra dự phòng dung lượng host trước khi đo: ít nhất 8 GiB hoặc 64 KiB/bản ghi, lấy mức lớn hơn. Đây là guard vận hành để giữ trọn bằng chứng, không phải metric chọn engine. Dung lượng trống của Linux VHDX không được coi là dung lượng vật lý độc lập của ổ Windows. `maintenance_check.py` đã có bài thử file giả cho việc từ chối validation lỗi, archive hỏng, symlink ngoài phạm vi, giữ archive và gọi lại an toàn; không phải bằng chứng NLP/hiệu năng.
- `report.py <experiment>`: tổng hợp result và gate có thật, đọc phase hàng đợi và dẫn tới baseline summary. Phase chỉ là trạng thái ghi nhận; dùng PID/container để xác minh công việc còn chạy.
- `bulk_summary.py --experiment <experiment>`: tách lượt diagnostic và main, chỉ tổng hợp main đã qua bốn gate có SHA khớp; không gộp cohort khác dữ liệu, cache, runtime, nguồn driver hoặc protocol. Báo median, toàn bộ giá trị và bootstrap từ tối thiểu 5 lượt; không tự chọn kiến trúc. Wall/CPU/memory có phạm vi khác nhau được ghi riêng, không coi CPU worker là CPU toàn combo.
- `followup_queue.py --experiment <experiment> --observed-owner <PID>`: chỉ nhận PID `post_baseline.py` đang sống, chờ đúng owner đó kết thúc thành công rồi chạy tuần tự W5, sáu gate query-core W6, Structured toàn luồng W0 và build/gate Silver Flink. Dừng ở lỗi đầu tiên và giữ bằng chứng. Đây chỉ là hàng đợi tiếp theo; không thay các yêu cầu cold-cache, benchmark đủ repetition và các vòng còn lại.
- `resume_capacity.py --experiment <experiment>`: tiếp tục lịch đã đóng băng sau lỗi bộ đối chứng W3, chỉ khi quan sát được process sửa kiểm chứng đang sống và process đó kết thúc với bốn gate có hash khớp. Lưu `resumed_capacity.json`, không sửa controller lỗi cũ, không chạy lại W3 hay đổi thứ tự W2. `followup_queue.py --resume-wait` chỉ thay một hàng đợi chờ chưa chạy bước nào, có lưu bản cũ và xác minh owner cũ đã chết.
- `finish_capacity.py --experiment <experiment>`: xử lý riêng lần controller mất kết nối ở bulk-20. Chỉ nhận đúng một worker result hoàn chỉnh của lượt đó, xác minh archive và watermark Kafka được giữ sau phục hồi, chạy đầy đủ đối chiếu rồi mới chạy bulk-21. Không suy ra nguyên nhân ngắt từ file trạng thái và không ghi đè controller/log cũ. Lưu `capacity_finish.json`; các hàng đợi quan sát controller này bằng PID và thời điểm tạo process.
- `gate_queue.py --experiment <experiment> --plan <frozen-plan.json>`: hàng đợi tuần tự từ command có cấu trúc, lưu từng attempt/log và hash output. `--resume` yêu cầu owner cũ đã chết và không còn worker/build đang chạy; không nhận một report xanh cũ chưa thay đổi làm kết quả attempt mới. Output hoàn chỉnh còn giữ có thể được nhận lại sau mất controller; `--retry-failed` là bước sửa được ghi nhận, không ghi đè lần lỗi. Queue hoàn tất không có nghĩa toàn bộ P0–P8 đã xong.

Các harness mới cần qua gate thật trước khi đưa vào kết luận. Lưu cả kết quả lỗi, không sửa report thành passed khi chưa kiểm chứng.

`host_resources.py --experiment <experiment> --observed-owner <PID post_baseline>` lấy mẫu Docker Engine API của worker và Kafka riêng mỗi 2 giây. Dùng counter CPU tích lũy, chỉ lấy chênh lệch của cùng container ID; ghi cả RAM, network và block I/O. Công thức/endpoint theo [Docker Engine API](https://docs.docker.com/reference/api/engine/version/v1.49/). File JSONL nằm trong `resource_observations/`. Lượt nào observer bắt đầu giữa chừng phải ghi thiếu coverage; khoảng quan sát có thể bao gồm setup/export/validator, không tự trộn vào timer xử lý. Peak working set là peak mẫu; cgroup `memory.peak` trong `resources.json` của worker là bằng chứng riêng. Observer chỉ đọc API, không cài SDK hay sửa container.

`build_java.py --engine hadoop` và `--processor hadoop` dùng MapReduce map-only local. Mapper chạy Python kernel thật; khử trùng toàn cục/matching/journal ở owner. Trong experiment `roles_20261201_v3`, JAR đã build, gate Silver và full Runtime W0 đã đạt; Hadoop 10K repetition 1 cũng đã đạt bốn validator. Các lượt W2 còn lại đang được đo; chưa chọn thắng P1. Chưa có YARN, HDFS hay cluster trong profile này. Chọn Hadoop 3.5.0 để dùng Java 17 theo [release chính thức](https://hadoop.apache.org/docs/r3.5.0/); bài MapReduce dựa trên [API setup/map/cleanup của Apache](https://hadoop.apache.org/docs/r3.4.1/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html). JAR được ghim bằng hash và truyền bằng `ROLE_HADOOP_JAR`, tương tự `ROLE_FLINK_JAR`.

## Prototype kế tiếp và sửa Flink collect

`java_storm/` dùng Storm 2.7.1 `LocalCluster`, spout có message ID/ack/fail và bolt gọi Python kernel thật. Đây là mô phỏng local trong một JVM, chưa build/gate; chưa có bằng chứng cluster hay khôi phục worker. Tham chiếu [local mode](https://storm.apache.org/releases/2.7.1/Local-mode.html) và [ack/fail](https://storm.apache.org/releases/2.7.1/Guaranteeing-message-processing.html).

`java_kafkastreams/` dùng Kafka Streams 3.9.1, hai topic phụ riêng cho từng invocation, hai task gọi Python và `read_committed` để thu kết quả. Topic chỉ mang đường dẫn file private; chi phí serialize/file I/O, khởi tạo app và Kafka phụ thuộc profile này. Journal, khử trùng toàn cục và matching vẫn ở owner. `exactly_once_v2` áp dụng cho Kafka record; file/Python ngoài Kafka chưa có transaction nguyên tử. Mã chưa build/gate và chưa tích hợp runner. API: [processValues](https://kafka.apache.org/39/javadoc/org/apache/kafka/streams/kstream/KStream.html).

Flink bản đầu đạt W0 nhưng lỗi W2 10K vì một response partition khoảng 11 MB vượt collect sink mặc định 2 MB. Bản sửa ghi response vào file private cùng volume và chỉ collect đường dẫn; không đổi thuật toán NLP hay ngưỡng so sánh. JAR sửa `d7937644fddec322e7a632439e6de8a2402730db3e0569d671e246d4b9fa11ae` đã build và W2 10K repetition 1 đạt bốn gate độc lập. Queue `p1_more_processors_repaired.json` giữ lại Hadoop repetition 1 đã đạt, chạy tiếp 29 trial còn lại; queue và failed attempt gốc vẫn nguyên vẹn.

`file_formats.py` / `format_trial.py` chuẩn bị P2 Parquet/ORC/Avro trên cùng raw schema UTF-8 nullable, profile không nén đồng nhất. Kiểm tra hash toàn bộ giá trị có thứ tự, null khác chuỗi rỗng, Unicode, projection, full read và warm read riêng. Avro đọc toàn record trước projection; chi phí đó nằm trong read timer. Component này chưa đo workload thật, chưa có HDFS/Delta, pruning hay full replay integration. Host unit test đã kiểm tra Parquet/ORC; Avro cần `fastavro` trước khi có bằng chứng tương ứng. Chưa dùng component này để kết luận toàn luồng nhanh hơn.

`after_queue.py --experiment <experiment> --plan <plan>` chờ đúng PID/thời điểm tạo controller đang chạy rồi mới xét queue phụ thuộc. Controller thoát chưa đủ: phase phải hoàn tất, owner chưa bị thay và plan hash giữ nguyên; `gate_queue.py` tiếp tục xác minh mọi output hash. Không tự khởi động lại worker hay biến queue lỗi thành hoàn tất. Queue chờ `p0_remaining_functional` gồm matching-only W4, 1/5/10 publication readers và live 10K ở 50/200 bài/giây; đó là lượt chẩn đoán đầu, chưa phải N5 để chọn kiến trúc.

`--owner-state <deferred-marker.json>` cho phép chờ một supervisor đang sống khi queue phụ thuộc chưa được tạo. Cả supervisor phải kết thúc thành công lẫn queue con phải đạt đủ gate/hash. Chuỗi hiện được xếp tuần tự: `p1_more_processors_repaired` → `p0_remaining_functional` → `p1_recovery_gates` → `p1_live_comparison`. Bước lỗi sẽ chặn các bước sau; trạng thái waiting chưa phải đã chạy.

`update_trial.py --processor ...` tái sử dụng cùng bảy fixture cập nhật/đến muộn/version qua processor được chọn; ghi calls/JAR/proof thực tế. `fault_trial.py --processor ...` khởi động lại owner sau abrupt exit, có supervisor dừng process group và các descendant đã quan sát (kiểm tra PID/thời điểm tạo) trước khi thay owner. Điều này ngăn JVM/Python daemon cũ chạy cạnh lần phục hồi. Đây là supervised process-tree recovery, chưa chứng minh checkpoint/task recovery riêng của engine hoặc fsync/broker HA. `process_tree_probe.py` phải đạt với detached child riêng trước khi queue chạy các fault gate mới; hiện các gate này đang chờ.

`p1_live_comparison_plan.json`: seed 20261203, 4 processor tương thích stream hiện có × 5 cold/5 warm, xen kẽ theo từng repetition, mỗi lượt có bốn hậu kiểm. Đây là 40 trial mới trên W1 1K ở 5 bài/giây, có Polars đo lại trong cùng đợt; không gộp baseline trước đó, tải pressure hay concurrency readers. `live_comparison_summary.py` chỉ nhận trial thuộc queue này, kiểm tra hash đủ bốn gate và tính lại p95 từ toàn bộ message visibility. Cold/warm tách cohort. Chi phí CPU/RAM worker và broker có phạm vi riêng; chưa tự chốt thắng P1.

`role_screen.py` phân tích backfill đã qua gate với ngưỡng lấy từ comparison protocol đóng băng. Bootstrap hai chuỗi độc lập chỉ mô tả độ dao động; chưa loại ảnh hưởng thời điểm/tải nền. Polars 50K repetition 5 được chạy sau gián đoạn; giữ nguyên lượt đó và ghi giới hạn. Mọi finalist vẫn cần một đợt đo xen kẽ mới với baseline và đủ các gate còn lại.

## Chuẩn bị raw layout và Hadoop utilities

`raw_layout.py` dùng cùng Parquet/Arrow filesystem API cho local và HDFS. Manifest giữ ordinal gốc để đọc phân vùng không làm đổi thứ tự replay. Tháng tính theo UTC; ngày thiếu/sai/không có timezone vẫn được giữ trong `undated`. Reader chỉ mở file thuộc tháng chọn, kiểm tra cardinality và có tùy chọn kiểm checksum byte. Unit test local đã kiểm tra null/Unicode, pruning, replay order và từ chối manifest trỏ ra ngoài root. Đây chưa phải bằng chứng HDFS.

`layout_trial.py` chuẩn bị phép đo write/full read/month projection/nhiều file nhỏ trên raw đóng băng. Cả hai backend dùng Parquet không nén, không dictionary, row group 2048. Write timer gồm data, checksum và manifest; partition planning nằm ngoài timer. Check logic nằm ngoài read timer. HDFS dùng replication 1 và block 64 MiB, không suy ra HA. Chưa chạy workload thật hoặc full pipeline qua layout này.

`Dockerfile.hadoop` tạo tag riêng `roles-hdfs-v1`, giữ nguyên `roles-v1`. Bản [Hadoop 3.5.0](https://downloads.apache.org/hadoop/common/hadoop-3.5.0/) được kiểm bằng [SHA512 công bố](https://downloads.apache.org/hadoop/common/hadoop-3.5.0/hadoop-3.5.0.tar.gz.sha512), cộng fastavro 1.12.1. Builder kiểm image ID baseline, source hash và dung lượng host trước khi chạy. `libhdfs`/classpath theo [Arrow filesystem API](https://arrow.apache.org/docs/python/filesystems.html). Image chưa build nên chưa có kết quả Avro/HDFS/YARN.

`compose_hadoop.yaml` chỉ khai báo các dịch vụ thử riêng, không mở host port; volume NameNode/DataNode/YARN tách biệt dữ liệu dự án. Chưa bật chúng. Cấu hình NameNode format một lần khi chưa có VERSION, không dùng force. Giới hạn service được lưu trong lifecycle proof; chưa gộp các phép đo này với baseline combo NLP.

Queue chờ `p1_additional_sdk` build Storm/Kafka Streams và chạy fresh/cache/reordered Silver W0. Sau đó `p1_hadoop_utilities` mới build image Hadoop và chạy lifecycle chức năng. `yarn_probe.py` yêu cầu application ID thật, ResourceManager báo MAPREDUCE/SUCCEEDED và word counts Anh/Việt từ HDFS đúng hoàn toàn theo fixture. Điều đó chưa phải benchmark lọc/trích xuất tai nạn. `hadoop_utility_lifecycle.py` luôn stop đúng bốn dịch vụ Hadoop của benchmark sau probe; giữ nguyên volume, baseline image và dashboard pointer. Các bước này đang waiting, chưa đạt gate thực tế. YARN API dựa trên [ResourceManager REST](https://hadoop.apache.org/docs/r3.5.0/hadoop-yarn/hadoop-yarn-site/ResourceManagerRest.html).

## SDK toàn luồng — cohort riêng

`processor_backfill_trial.py` và `processor_live_trial.py` mở rộng engine bằng SDK registry, giữ đường Runtime/normalization/Silver/Gold/publication/replay và ranh giới timer của runner gốc. Metadata ghi SHA runner gốc, tên driver mới và toàn bộ source thực dùng. Backfill driver mới cũng lưu bằng chứng cleanup lỗi trước khi trả mã lỗi. Không sửa `bulk_trial.py` đang đo. `bulk_summary.py` tách driver/registry hash thành cohort riêng; chưa trộn những số đo mới với đợt cũ.

`p1_sdk_full_flow` được xếp sau utility lifecycle, gồm 130 bước: W0 toàn luồng Native/Storm/Kafka Streams cùng bốn hậu kiểm; cập nhật và supervised owner recovery của hai SDK; 30 trial W2 10K/50K; 30 trial W1 cold/warm; cùng các validator. Native được đo xen kẽ lại trong đợt đó. Seed backfill 20261205, live 20261206. Các bước đang waiting, không phải kết quả đã đo. P1 vẫn còn các yêu cầu khác trong plan, kể cả thử Pig, finalist full history, tương tác và quyết định có bằng chứng.

JAR có thể được lấy qua `jar_from_queue` từ queue build đã hoàn tất. Resolver kiểm core, trạng thái mọi gate, hash report, đúng engine và hash binary trong tools; không nhận một tên file JAR đang có như bằng chứng đã build/test.

Các driver SDK ghi `primary_wall_window` để ghép với quan sát dịch vụ bên ngoài; duration vẫn lấy từ monotonic clock. CPU/RAM worker chưa tự đại diện cả combo. Observer phiên bản mới chỉ đọc tất cả container mang đúng project label của benchmark, kể cả backend, lưu image ID/source hash và bỏ các project khác. Nó không thay đổi observer cũ đang chạy; mọi khoảng thiếu coverage vẫn phải công bố. `live_comparison_summary.py --queue p1_sdk_full_flow` chỉ nhận các main live trial trong queue này, tách khỏi backfill/fixture và driver cũ.

## Sửa framing Unicode và đối chứng được chứng nhận

Hadoop 50K repetition 1 lần đầu lỗi đọc JSON sau map job. Corpus có một thân bài `metro.co.uk` chứa U+2029, còn nguyên sau clean_article. Reader chung dùng `str.splitlines()`, tách U+0085/U+2028/U+2029 hợp lệ bên trong JSON string thành record mới. Đã chuyển sang đọc physical lines từ file, không xóa/thay ký tự thân bài. Unit protocol và roundtrip thật Hadoop/Flink với fixture Unicode đều đạt; full 50K retry vẫn phải đạt hậu kiểm. Bằng chứng trong `failures/unicode_jsonl_20261202/`; output tạm của lần lỗi đã bị TemporaryDirectory tự thu hồi, nên chẩn đoán dựa trên source/corpus và tái hiện framing, không giả có bản byte của dòng lỗi.

Queue `p1_processors_unicode_repair` giữ nguyên 28 bước 10K đã đạt của queue trước (cộng Hadoop 10K repetition 1 được giữ từ queue đầu), thêm hai Unicode gate rồi tiếp tục 15 trial 50K và validator. Các queue sau được sao thành `_v2`, không sửa plan/state thất bại cũ. Một lỗi fixture do local import che khuất hàm signature đã sửa; attempt/log vẫn giữ. Observer lấy PID Python thật từ state thay vì PID launcher của venv Windows, kiểm tra ancestry/thời điểm tạo. Waiter cũ chỉ được thay khi đang chờ, chưa có child work; audit được lưu riêng.

`reference_cache.py` chuẩn bị cache kết quả chuẩn sau khi đủ bốn gate đạt. Khóa gồm raw/core/model-review/input-validation hashes, code validator, runtime/threads và schema thực tế. Cache giữ catalog độc lập, hai Gold control và bản sao bốn report gốc được đóng hash. Cache hit vẫn so mọi giá trị Silver và toàn bộ facts/members/assignments/reviews của hai Gold, đồng thời vẫn chạy serving/UI mới. Không lấy số hàng thay đối chiếu, không nới tolerance và không cache primary pipeline. Chỉ dựng lại kết quả chuẩn được tránh lặp; report nói rõ normalization/NLP không chạy lại ở lượt cache hit. Cache hỏng hoặc đổi identity bị từ chối. Unit integrity đã đạt; cần xác minh tạo/hit thật qua các validator tiếp theo trước khi kết luận đã hoạt động ổn định.

`delta_probe.py` là smoke chưa chạy cho P2, dùng Delta 3.3.2/Spark 3.5.6 đã ghim: append, retry cùng transaction ID/version, cập nhật một row ordinal tổng hợp, đọc lại version cũ và export Parquet. Nó kiểm từng giá trị raw và không vacuum, chưa đo concurrency/crash hay chọn table format. API dựa trên [Delta batch writes/time travel](https://docs.delta.io/delta-batch/) và [DeltaTable](https://docs.delta.io/api/latest/python/spark/index.html); binary thực tế vẫn phải qua gate theo phiên bản đã ghim.

Cập nhật thực chạy: retry Hadoop 50K `P1-bulk-hadoop-061716-2ea829` đạt primary/replay và đủ reference/serving/UI/Gold, khoảng 638,208 giây primary gồm setup. Cache đối chứng đầu tiên đã được tạo từ lượt này sau bốn gate; chưa có lượt cache hit được xác minh tại thời điểm ghi chú. Queue đã chuyển sang Structured 50K. Lượt lỗi trước và toàn bộ 10K đã đạt được giữ nguyên. Code/source nghiệp vụ và dashboard pointer không đổi.

Lượt dùng cache đầu tiên đã được xác minh: Structured 50K `P1-bulk-structured-063522-59ec30`, primary khoảng 572,942 giây, replay và đủ bốn hậu kiểm đều đạt, scratch release hoàn tất. Control có identity `b635600a1c23b5cadf5db83349307553173bf15554d782bade1b0f498d33c632`. Silver và hai Gold vẫn được so đầy đủ; serving/UI được chạy mới. Queue chuyển sang Flink 50K repetition 1, chưa chốt thắng từ các lượt N1 này.

Flink 50K `P1-bulk-flink-064856-eed8bd` sau đó lỗi Java heap tại `JsonNode.toString()` trong map task. Không tăng heap 1536 MiB, worker 5 GiB hay 2 CPU: JAR mới `02679dd6bcb98c580e6870a1471eba7b605b79670748c6ffaf177357ec106985` chỉ truyền descriptor nhỏ trong DataStream và dùng `row_file_server.py` cho input/output file riêng của frame. Python vẫn gọi đúng `spark_exec.process_partition`/production prepare; global dedup và matching ở owner. CLI script cũ chỉ là đường dẫn để Java tìm sibling `row_file_server.py`; đây là adapter local có shared volume, chưa phải native cluster/Kafka source. `row_server.py` và `flink.py` không sửa ở lần này để giữ mode Hadoop inline ổn định.

JAR mới đã build, roundtrip Unicode thực tế và full Runtime W0 cùng đủ bốn hậu kiểm đã đạt. Lượt 50K mới đang chạy; chưa kết luận đã xử lý xong tải lớn. Queue `p1_flink_file_rpc_repair` giữ 6 bước đã đạt của queue trước, thêm ba gate rồi tiếp tục 13 trial 50K còn lại. Các queue sau sao sang `_v3`; plan/log thất bại cũ vẫn giữ. Evidence: `failures/flink_java_heap_20261202/`.

## Chuẩn bị hợp đồng dữ liệu cho serving store

`serving_snapshot.py` xuất đầy đủ mọi cột/hàng của bảng Gold và facts từ các view. Scalar có tag để không đánh đồng null/false/0/0.0/chuỗi rỗng; SQL NULL khác JSON null. JSON object bỏ khác biệt thứ tự key, giữ thứ tự array; VARCHAR không tự parse thành JSON. Timestamp aware được chuẩn hóa cùng instant UTC, timestamp naive vẫn là naive. Hash rows là multiset: không phụ thuộc thứ tự SQL nhưng vẫn phát hiện mất/thêm hàng trùng. Metadata giữ kiểu SQL, nullable, primary-key flag và default; đây chưa phải bộ chuyển DDL/index/transaction cho backend khác.

Unit fixture DuckDB nhỏ đã kiểm tra base/view, JSON, URL list, timestamp, Unicode U+2029, không sửa source và từ chối payload bị đổi. `prepare_serving_fixture.py <qualified-trial>` còn kiểm đủ bốn gate và đối chiếu file Gold với archive primary trước khi tạo fixture hai mode. Chưa chạy fixture thật hoặc store thay thế, không tính đây là P3 hoàn tất hay benchmark PostgreSQL/NoSQL.

`serving_duckdb.py` bổ sung control nhập lại facts vào DuckDB mới và so toàn bộ kiểu/giá trị bằng logical multiset hash. Hai unit test đã đạt: bảo toàn NULL so với 0/JSON null, timestamp, URL arrays, Unicode và view facts; từ chối input hỏng trước khi tạo target và phát hiện target bị đổi. View được materialize, chưa tái tạo SQL view, constraints, index hoặc writer transaction. Chưa chạy trên fixture thật; đây là kiểm tra hợp đồng nhập dữ liệu cho P3, không phải phép đo hiệu năng hay event-store adapter hoàn chỉnh.

Lượt Flink file-RPC 50K đầu tiên `P1-bulk-flink-071100-1bdcdc` đã hoàn tất primary/replay, đủ bốn gate đều `passed: true` và scratch release. Như vậy sửa lỗi Java heap đã qua tải 50K và đối chiếu dữ liệu thật ở repetition 1, chưa đủ N5 để lựa chọn processor. Queue tự chuyển sang Hadoop 50K repetition 2; các attempt Flink lỗi trước vẫn được giữ riêng.

`p2_component_lifecycle.py` chuẩn bị chuỗi smoke trên cùng image Hadoop đã build: Parquet/Avro/ORC, layout local/HDFS, clean DataNode restart và Delta append/update/time travel. Nó kiểm build proof/image identity, chặn queue đo khác, giữ HDFS hoạt động cho cả hai layout, chạy tuần tự và dừng riêng NameNode/DataNode trong `finally`; giữ nguyên volumes. Queue `p2_component_smoke_v1` được đặt chờ sau `p1_sdk_full_flow_v3`, qua deferred owner đã xác minh PID/thời điểm tạo. Chưa chạy bảy probe thật, chưa có kết quả P2. Đây không thay thế N5, replay tích hợp hay nghiệm thu lựa chọn processor P1.

Bốn test lifecycle với Docker mô phỏng đã đạt: bảy report đủ và quan sát restart mới pass; probe lỗi được lưu và vẫn stop HDFS; startup lỗi vẫn cleanup và không chạy probe; stop trả mã 0 nhưng node còn chạy bị từ chối. Mỗi report còn phải đúng dataset/core đã yêu cầu. `hdfs_recovery_probe.py` dùng client mới đọc chính layout đã ghi trước restart, so manifest, từng checksum và mọi giá trị/null/thứ tự raw. Đây là clean stop/start DataNode, không phải abrupt failure trong khi ghi hoặc HA. Các test mô phỏng chỉ kiểm điều phối và nhánh lỗi, không phải bằng chứng Avro/HDFS/Delta hoạt động.

`serving_roundtrip_trial.py` và queue `p3_fact_control_v1` đặt sau smoke P2, chuẩn bị kiểm control trên Gold thật của full-history `P1-bulk-polars-182129-908b15`. Script kiểm bốn gate nguồn, archive hash và fixture manifest, nhập cả canonical/provisional rồi so từng giá trị; kết quả mới lưu riêng trong `serving_checks`. Deferred owner đã xác minh còn sống. Chưa chạy lượt này; không tính đây là P2 đã nghiệm thu hoặc P3 đã benchmark. Timing nếu có bao gồm import và validation, chỉ diagnostic, không đưa vào bảng chọn database.

Hadoop 50K repetition 2 `P1-bulk-hadoop-072533-62ddcb` đã đạt primary/replay, đủ reference/serving/UI/Gold và scratch release hoàn tất. Archive SHA256 `bcf57be746ab5169e35ba65ff43b1fc417f9d395b813844217a29bb1cff9d6f4`. Queue chuyển sang Structured 50K repetition 2; vẫn cần các lượt còn lại, chưa đủ bằng chứng chọn processor cuối.

Mục P1 Pig còn thiếu được chuẩn bị bằng `java_pig/`, `pig_build.py`, `pig_probe.py` và queue `p1_pig_functional_v1`, chờ sau control facts P3 để không tranh các phép đo đã xếp lịch. Pig 0.18.0 + Hadoop 3.5.0/Java 17 là tổ hợp sẽ thử, chưa xác nhận tương thích. POM dựa trên [artifact Apache Pig](https://repo.maven.apache.org/maven2/org/apache/pig/pig/0.18.0/pig-0.18.0.pom); chế độ local theo [Apache Pig Getting Started](https://pig.apache.org/docs/r0.18.0/start.html). Bài thử ORDER và GROUP/COUNT thực qua Pig, dùng ordinal/Base64 JSON/source tag để giữ nguyên raw có tabs, newline, Unicode, null và chuỗi rỗng. Python đối chiếu mọi payload và aggregate. Không coi đây là pipeline NLP Pig hoặc tốc độ thay Polars; không thay matching bằng phép đếm. Hiện mới kiểm cú pháp Python/POM và xác minh deferred owner, chưa build/chạy SDK. Nếu không tương thích, phải giữ lỗi thực tế rồi xử lý, không tự ghi `functional_pass`.

`evict_journal_copies.py` chỉ chạy khi không còn queue, deferred continuation, worker hoặc build hoạt động. Mặc định chỉ liệt kê; `--apply` bỏ riêng bản sao host `runs/<trial>/journal.duckdb` sau khi đủ bốn gate có hash, scratch release hoàn tất và byte SHA khớp entry trong archive SHA đã kiểm. Archive, Gold, Silver, Bronze và các attempt lỗi giữ nguyên. Marker hydration được đổi tên trước khi bỏ copy để `hydrate_evidence` thực sự khôi phục lại file sau này; audit lưu riêng từng lần. Bốn unit test đã đạt: restore đúng byte, từ chối archive/copy bị đổi, đường dẫn ngoài trial và deferred continuation còn sống. Đợt maintenance 02/12 đã bỏ 49 bản sao journal benchmark (khoảng 4,03 GiB logical), giữ archive đã kiểm của từng file. Đây không phải xóa dữ liệu nguồn hay mất evidence; cần hydrate trước khi đọc lại journal đã bỏ copy.

Queue `p2_repeated_components_v1` chuẩn bị năm lượt trên raw 50K sau queue Pig, mỗi lượt đủ format/layout/restart/Delta. Format và local/HDFS được đổi thứ tự bằng seed 20261207 + repetition, luôn restart sau khi layout HDFS đã ghi xong. Repetition được truyền vào đúng format/layout report, không truyền option không hỗ trợ vào Delta/recovery. Lượt Delta liên kết qua report parent; từng phép đo vẫn là component, không phải NLP tích hợp hay lựa chọn P2. Có kiểm dung lượng trước từng component. Năm test lifecycle đã đạt, gồm kiểm repetition và nhánh lỗi/cleanup; deferred owner được xác minh, nhưng các lượt N5 thật chưa chạy. Dữ liệu trên Linux volume được giữ; không tự bỏ output để làm đẹp số đo dung lượng.

`compact_gold_copies.py` nén NTFS riêng hai bản sao Gold của trial đã đủ bốn gate và release, khi mọi queue/deferred/worker/build đã dừng. Không rewrite DuckDB; kiểm SHA và logical size trước/sau, ghi physical allocated bytes bằng Win32 để không nhầm logical bytes với chỗ trống thực tế. Archive và mọi dữ liệu gốc giữ nguyên. Mặc định chỉ liệt kê. Hai test mock đã đạt, gồm từ chối kết quả làm đổi logical bytes dù lệnh trả mã 0. Đợt maintenance 02/12 đã xử lý 98 file Gold benchmark, tất cả giữ nguyên SHA. Hai lỗi gọi ban đầu (đường dẫn audit dài và compact.exe từ chối prefix extended-length) dừng trước thao tác nén; audit lỗi vẫn giữ. Ghi audit dùng native path, compact.exe dùng literal basename trong cwd trial đã kiểm.

Đợt khôi phục dung lượng sau Structured 50K repetition 3: đủ bốn gate và release đã đạt nhưng runner dừng trước lượt tiếp theo vì còn dưới 8 GiB. Sau khi xác minh không còn controller/deferred/worker, mới thực hiện maintenance ở trên; free host tăng lên khoảng 15,69 GiB. Root được resume nguyên plan tại Flink 50K repetition 4, không chạy lại trial đã đạt. Chuỗi P0/P1 `_v3` được giữ nguyên failure và sao sang `_v4`; các queue smoke/control/Pig/component-series chuyển `v1` sang `v2` cùng dependency/build-proof reference đã cập nhật. Cả mười deferred owner mới được xác minh PID, creation time và ancestry. Audit: `capacity_repair_20261202_0853.json` và `capacity_repair_20261202_0853_dispatch.json`. Việc vượt disk guard không được tính là engine thất bại hoặc loại các kết quả cũ.

`serving_postgres.py`, `postgres_fact_probe.py`, `postgres_fact_lifecycle.py` và `compose_serving.yaml` chuẩn bị control P3 đầy đủ hơn bảng rút gọn của benchmark cũ: nhập mọi cột/hàng của cả hai Gold vào schema PostgreSQL mới riêng từng mode; view được materialize. JSON lấy qua `::text` để không gộp SQL NULL với JSON null; so multiset hash của mọi typed value. Một transaction bao toàn bộ DDL/insert/validation, connection autocommit bên ngoài; không ghi đè schema có sẵn. Probe sẽ kiểm null/0/JSON null/URL array/Unicode/timestamp, đọc từ connection thứ hai sau commit, cố ý lỗi kiểu integer ở bảng thứ hai rồi kiểm không còn schema dở dang, sau đó kiểm cả Gold thật. Cơ sở API: [Psycopg transaction contexts](https://www.psycopg.org/psycopg3/docs/basic/transactions.html), [PostgreSQL JSON types](https://www.postgresql.org/docs/16/datatype-json.html).

Queue `p3_postgres_facts_v1` chờ sau `p2_repeated_components_v2`, deferred PID/creation/ancestry đã xác minh. PostgreSQL 16.6 dùng service/volume riêng thuộc news-role-benchmark, không publish port host, service stop trong finally và giữ volume. Chưa khởi động DB; mới kiểm cú pháp Python và Compose config, chưa có functional pass. Đây chưa phải live event-writer, constraints/index-equivalence, W6 concurrency, fault durability hoặc benchmark chọn P3; các phần đó vẫn cần thực hiện.

Đợt capacity thứ hai (audit `capacity_repair_20261202_1114.json`): root đã xong Structured 50K repetition 5 cùng đủ gate/release, dừng trước Flink repetition 5 vì dưới 8 GiB. Thêm bốn journal copy mới được xác minh archive rồi bỏ copy. Snapshot dashboard RIÊNG trong từng trial cũng có Gold trùng byte với Gold top-level; nén một phần giải phóng chỗ, một lệnh compact báo Out of memory nhưng kiểm SHA sau lệnh vẫn nguyên byte và audit lỗi được giữ.

`link_publication_copies.py` tiếp đó dùng hard link cho 106 cặp Gold giống hệt nhau trong cùng trial, giải phóng khoảng 4,01 GiB duplicate allocation mà cả hai đường dẫn vẫn đọc được cùng byte. Chỉ trial đủ bốn gate/release; khác byte hoặc link có sẵn thì skip, không link chéo trial. File đích được rename backup trước tạo link, so SHA/samefile xong mới bỏ backup; lỗi thì khôi phục. Ba test thực trên file tạm đã đạt, gồm rollback khi os.link lỗi và từ chối payload/đường dẫn khác. Những trial này là immutable evidence; không được sửa nội dung một alias của hard link. Mọi archive vẫn giữ đủ bản gốc.

Host free sau maintenance khoảng 17,42 GiB; resume root cùng plan tại Flink 50K repetition 5. Chuỗi P0/P1 `_v4` giữ failure, thay bằng `_v5`; các queue component/fact/Pig chuyển v2 sang v3, PostgreSQL control v1 sang v2 và cập nhật dependency tương ứng. Mười một owner mới đã xác minh PID/creation/ancestry; dispatch và observer lưu cùng prefix audit. Không đụng dữ liệu gốc, dashboard chính hay các container CVAT/production.

Lưu ý tiến độ: root tạo step state khi bắt đầu duyệt job, nên danh sách state pending không liệt kê đủ các job nằm sau đó. Plan gốc vẫn còn Hadoop 50K repetition 5 sau Flink repetition 5; resume tiếp toàn bộ plan, không kết thúc tại Flink. Không đánh dấu Hadoop đủ N5 trước lượt này. Phát biểu trước đó chỉ còn Flink đã được đính chính theo danh sách jobs đầy đủ.

Interruption sau đó: controller/deferred Python và Docker Desktop đều không còn chạy; pipe engine không tồn tại, service Docker stopped. Không quy nguyên nhân cho engine hoặc coi đây là fault/durability gate đã đạt. Bật lại Docker Desktop, kiểm worker image vẫn `d19ad229...`, khởi động riêng Kafka benchmark và chờ healthy. Read-only audit volume tìm thấy `/work/roles_20261201_v3/P1-bulk-hadoop-112912-b2cfeb` có config nhưng chưa có result, không có archive primary hoàn tất; giữ nguyên thư mục dở dang và host log attempt 1. Root resume cùng plan, retry riêng Hadoop repetition 5 trong attempt 2; các trial đã đạt không chạy lại.

Audit `runtime_interruption_20261202_1200.json` và dispatch tương ứng ghi các owner thật. Chuỗi P0/P1 `_v5` giữ nguyên state bị gián đoạn và chuyển sang `_v6`; component/fact/Pig v3 sang v4, PostgreSQL control v2 sang v3, đủ 11 waiter mới đã xác minh PID/creation/ancestry. Observer mới gắn đúng root PID 3180. Kết quả incomplete không được đưa vào median hay gán thời gian bằng 0; runtime/host sau restart phải được ghi nhận như một điều kiện thí nghiệm, chưa có quyết định chọn kiến trúc.

Mốc backfill đã hoàn tất: Hadoop retry `P1-bulk-hadoop-120315-c7ae84` đủ primary/replay, reference/serving/UI/Gold và release; root `p1_flink_file_rpc_repair` kết thúc toàn bộ jobs. Summary `summaries/20261202T121543975726Z/bulk_summary.json` có hai cohort 10K/50K, mỗi cohort đủ 5 trial cho từng Polars, Spark batch, Structured, Flink, Hadoop; adapter source ổn định trong từng candidate/cohort. Tổng 50 main backfill trial qua gate. Median 50K wall gồm setup/enqueue/drain/publish: Polars 560,322 s; Spark 575,467 s; Structured 579,931 s; Flink 584,906 s; Hadoop 606,239 s. Không tự chọn người thắng: còn W1 so sánh, các SDK bổ sung, matching/phục hồi và full-history finalists. Những lần host/disk/Docker gián đoạn được giữ audit và không đưa vào median như trial bằng 0. Queue đã chuyển sang `p0_remaining_functional_v6`, thực chạy matching-only W4 trước các reader/pressure gates.

W4 `P0-matching-121511-ee37ed` đã đạt trên frozen qualified Silver 3.228 bài, không đổi source/pointer chính. Stream chạy trước khoảng 464,609 s, batch sau khoảng 67,068 s; encoder/dense cache được chia sẻ trong process, nên không dùng hai thời gian này để kết luận tốc độ batch so với stream. Đây là diagnostic matching-only N1, không có Kafka/NLP/publish trong timer.

Reader-concurrency N1 đầu tiên `P0-A2-live-122422-ad0cc8` đã đạt primary 1.000 message ở 5/s, 112 publication, đủ bốn hậu kiểm hash-linked và release. `publication_reads.json` giữ 672 lượt đọc snapshot của một client, errors rỗng. Đây là client đọc facts qua snapshot dashboard trong khi writer hoạt động, không phải đo HTTP/browser latency hay SLA production. Queue tiếp tục mức 5 rồi 10 client trước các pressure gate; chưa suy rộng từ N1 thành kết quả xếp hạng.

Mức 5 client `P0-A2-live-122913-f7bc73` cũng đã đạt đủ bốn gate hash-linked và release. Reader report có 973 lần đọc, client ID 0–4 đều có quan sát, errors rỗng. Đây là consistency diagnostic N1 cùng workload 1K, không phải chứng minh throughput tăng tuyến tính hay p95 browser đạt SLA. Queue đã chuyển sang mức 10 client.

Mức 10 client `P0-A2-live-123336-5ce07a` đã đạt đủ bốn gate hash-linked và release: 1.271 lượt đọc, đủ client 0–9, errors rỗng. Như vậy ba diagnostic reader levels 1/5/10 đã qua kiểm nhất quán trong các lượt này; chưa phải N5 performance comparison hoặc browser SLA. Queue chuyển sang pressure 10K ở 50 message/s, tiếp theo 200 message/s, cùng frozen raw dataset.

Pressure 50/s `P0-A2-live-123811-2026e6` đã đạt đủ bốn gate/release cho 10K message. Visibility timestamps cho thấy producer thực phát khoảng 50,002/s, p95 tới first-classified publication 91,097 s, drain sau last send 103,844 s, đỉnh sent-but-not-visible 2.908, trung bình first-send tới last-visible khoảng 32,915 bài/s. Đây không phải giới hạn steady-state hay Kafka consumer lag; data correctness pass không đồng nghĩa theo kịp lịch phát hoặc đạt SLA. Queue đã chuyển sang 200/s.

`visibility_metrics.py` tính rate thực/p50-p95-p99/drain/đỉnh chờ từ timestamp, gộp các event cùng timestamp để không tạo backlog giả; từ chối duplicate key, số không finite, latency sai hoặc thiếu mẫu. Ba test đã đạt và đã đối chiếu trên dữ liệu pressure 50/s thật. `pressure_summary.py` sẽ chỉ nhận trial đủ bốn gate/release, kiểm SHA archive và entry visibility rồi mới đưa vào báo cáo diagnostic; không gán winner hay suy throughput tối đa từ nominal rate. Cú pháp đã kiểm; summary đầy đủ hai rate còn chờ case 200/s kết thúc.

Pressure 200/s `P0-A2-live-124556-7cdc5b` đã đạt đủ bốn gate/release. Summary thật `summaries/20261202T125158638234Z/pressure_summary.json` kiểm lại SHA toàn archive, entry visibility và p50/p95 của cả hai rate, không có trial bị loại. 200/s thực phát khoảng 200,008/s; p95 first-classified publication 197,162 s; drain sau last send 211,198 s; đỉnh sent-but-not-visible 8.331; trung bình first-send tới last-visible 38,286/s. N1 finite workload có startup/processing/publish/drain, không phải sustainable maximum capacity hay broker lag. Data correctness pass không đổi kết luận có waiting visibility ở tải này. Queue `p0_remaining_functional_v6` đã hoàn tất 11 job; `p1_recovery_gates_v6` đã chạy thật process-tree supervision gate (passed), tiếp các fixture update/recovery theo processor. Chưa có kết luận native engine checkpoint, broker restart/power-loss hay whole-plan completion.
# Cache kết quả truy vấn Memcached (P5)

`query_cache.py`, `memcached_probe.py` và `compose_memcached.yaml` bổ sung bài thử
chức năng riêng, chưa phải benchmark N5 hoặc cache production. Memcached dùng
image `1.6.33-alpine`, không publish cổng; worker 1 CPU/4 GiB và service
1 CPU/1 GiB. Lifecycle chung chỉ khởi động service của bài thử và stop trong
`finally`. Không chạy đồng thời với lượt đo processor.

Bài thử lấy Gold đã qua bốn gate, materialize đầy đủ bộ tám truy vấn chuẩn hóa
vào clone riêng; kiểm cache miss/hit khớp mọi kết quả, giữ NULL/0/Unicode/số
nguyên lớn. Một generation mới thêm **sự kiện giả lập được ghi rõ** trong clone
để kiểm đổi phiên bản và old fill đến muộn. Key chứa SHA256 generation bất biến
và định danh toàn bộ query/parameters. Phiên bản do caller lấy từ snapshot đã
mở, không lấy từ Memcached. Không áp dụng cách này cho mutable DB với version
đọc rời transaction rồi tuyên bố snapshot consistency.

Kiểm native TTL bằng item riêng; explicit delete mô phỏng cache item bị mất,
không gọi đó là kiểm memory-pressure eviction. Mất kết nối trả về kết quả tính
lại; item lớn bỏ qua cache, không cắt nội dung; sai provenance/hash làm fail
gate. Không dùng `flush_all`. Client basic-text có giới hạn byte/line và kiểm
ack, một TCP connection mỗi operation; chưa dùng latency này để xếp hạng.
Tham chiếu: [Memcached basic text protocol](https://docs.memcached.org/protocols/basic/).

```powershell
python benchmark/roles/simple_service_lifecycle.py --experiment <experiment> --origin <checked-trial> --candidate memcached
python -m unittest discover -s tests -p test_role_query_cache.py
```

Bảy unit test đã đạt, gồm old fill bị giữ lại trong lúc generation mới được
cache, corruption, NULL/số nguyên lớn, eviction/fallback, oversize, protocol
injection và frame TCP bị thiếu. Đây chưa phải bằng chứng server thật đã đạt;
chỉ report `cache_validation.json` native hoàn chỉnh mới chứng minh lượt đó.
