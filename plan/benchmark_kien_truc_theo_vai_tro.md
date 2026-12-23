# Kế hoạch thử nghiệm và lựa chọn kiến trúc theo từng vai trò

Ngày lập: 01/12/2026. Dự án: News Big Data Platform.

[Theo dõi tiến độ benchmark và thời gian từng lượt P6](tien_do_benchmark.md)

## 1. Mục tiêu và kết quả cần đạt

Thử các phương án trong bộ slide theo từng vai trò, thay một thành phần mỗi vòng; chọn ứng viên dựa trên số đo và nhu cầu của dự án. Sau mỗi vòng, kiểm chứng toàn luồng trước khi dùng cấu hình thắng làm baseline vòng tiếp theo. Cuối cùng, kiểm tra tương tác giữa các thành phần và so với A2 ban đầu.

Kết quả gồm:

1. Danh mục công nghệ đã thử, chưa chạy được và lý do; phân biệt thử chức năng, benchmark và triển khai nghiệp vụ.
2. Kết quả đúng dữ liệu, hiệu năng và phục hồi của từng ứng viên.
3. Quyết định giữ/thay cho mỗi vai trò, có bằng chứng và cấu hình quay lại.
4. Combo cuối chạy từ Bronze đến dashboard, kiểm chứng cả lịch sử và tin mới.
5. Báo cáo giới hạn: single-host hay cluster, emulator hay dịch vụ thật, xử lý rút gọn hay đầy đủ NLP.

Đây là tìm cấu hình phù hợp trong tập ứng viên và tài nguyên đã thử; không chứng minh tối ưu toàn cục.

## 2. Điểm xuất phát và bằng chứng có sẵn

| Mã | Combo | Bằng chứng hiện có | Cách sử dụng trong đợt mới |
|---|---|---|---|
| B0 | Redis + Python/Polars + DuckDB | Code queue, consumer cũ và 7 lượt benchmark | Đối chứng; bổ sung Redis gom batch để so broker công bằng |
| A2 | Kafka + Python/Polars + DuckDB | Code luồng chính, kiểm chứng nghiệp vụ và 7 lượt benchmark | Baseline ban đầu phải đo lại với dữ liệu, phiên bản hiện tại |
| A4 | Kafka + Spark Structured Streaming + PostgreSQL | 7 lượt benchmark | Tái sử dụng adapter, tách tác động Spark khỏi PostgreSQL |
| A5 | Kafka + Spark Structured Streaming + Delta + snapshot cho DuckDB | 7 lượt benchmark | Tái sử dụng, tách tác động xử lý, ghi Delta và xuất snapshot |

Tham chiếu: `docs/so_sanh_va_lua_chon_kien_truc.md`, `docs/a2_live_pipeline.md`, `docs/a2_migration_result.md`, `benchmark/results/runs.csv`.

Benchmark cũ là broker → transform chung rút gọn → storage. Không dùng số đo đó thay cho hiệu năng lọc, trích xuất, embedding và matching. Không so B0 commit từng bài với A2 gom 512 bài rồi quy toàn bộ chênh lệch cho Redis/Kafka.

Snapshot dashboard hiện tại có thể là kết quả replay offline. Baseline A2 mới phải chạy thật qua Kafka và lưu bằng chứng offset/commit, không suy ra từ việc có file Gold hay tên `streaming`.

## 3. Phạm vi thử nghiệm

### 3.1. Những vòng tuyển chọn chính

| Vòng | Vai trò | Ứng viên | Kết quả mong đợi |
|---|---|---|---|
| P1 | Xử lý | Python/Polars; Spark batch/Structured Streaming; Flink; Storm; Hadoop MapReduce; Kafka Streams | Chọn processor hoặc cặp batch/stream phù hợp, ghi rõ adapter Python và phần thực sự phân tán |
| P2 | Kho dữ liệu gốc/trung gian và định dạng | Filesystem + Parquet; HDFS + Parquet; đối chứng Avro/ORC; Delta Lake | Chọn nền lưu trữ/định dạng/table format theo nhu cầu replay, cập nhật, scan |
| P3 | Kho phục vụ kết quả | DuckDB; PostgreSQL; MongoDB; Cassandra; HBase; Redis | Chọn kho chính cho sự kiện và dashboard; không bắt các kho có semantics khác nhau giả vờ tương đương |
| P4 | Queue/broker | Redis List hiện có; Redis List gom batch; Kafka | Chọn broker với cùng chính sách xử lý, batch và độ bền được công bố |
| P5 | Truy vấn phân tích | DuckDB; PrestoDB; Spark SQL; Hive; Impala khi nguồn lưu trữ tương thích | Chọn engine cho bộ truy vấn phân tích; tính cả chi phí chuyển/copy dữ liệu bắt buộc |
| P6 | Tổ chức toàn hệ thống | Batch-only đối chứng; hai nhánh theo hướng Lambda; một đường replay theo hướng Kappa | Chọn cách tổ chức luồng theo độ mới dữ liệu, sửa sai, vận hành và tài nguyên |

P1 có thể chọn một processor cho batch và một cho stream. Không ép MapReduce batch tham gia cuộc đua độ trễ từng tin hoặc coi hai chế độ Spark là hai lần đo cùng semantics.

P2 gồm ba câu hỏi riêng: filesystem/HDFS là nền lưu trữ; Parquet/Avro/ORC là định dạng; Delta là table format với log giao dịch. Thay lần lượt từng trục, không đổi cả ba rồi kết luận một thành phần thắng.

P3/P5 phải có ranh giới rõ: PostgreSQL/DuckDB được đo khả năng lưu và phục vụ kết quả ở P3; P5 so truy vấn đọc trên dữ liệu tương đương. Presto không được gọi là database, không được so ghi dữ liệu như PostgreSQL.

### 3.2. Các công nghệ cần bài thử đúng chức năng, không mặc định thay luồng chính

| Nhóm trong slide | Bài thử và vị trí trong kế hoạch |
|---|---|
| Dynamo/DynamoDB | P3: thử API key–value bằng DynamoDB Local; muốn kết luận dịch vụ AWS phải có đợt dịch vụ thật riêng. Emulator không chứng minh replication, quorum hay độ sẵn sàng AWS |
| Neo4j | P3: mô hình đồ thị bài–sự kiện–địa điểm; đo truy vấn duyệt quan hệ so với SQL join trên cùng đồ thị. Chỉ chọn bổ sung nếu có nhu cầu truy vấn này |
| CouchDB | P3: thử document store, cập nhật và truy vấn cần cho dashboard; báo cáo giới hạn aggregation |
| Memcached | P5: thử cache kết quả truy vấn, hit/miss, invalidation và stale reads; không dùng làm kho bền vững |
| Riak | P3: thử key–value, replication/quorum trong môi trường cài được; tách kiểm chứng cơ chế và độ phù hợp với dashboard |
| Bigtable | P3: thử API bằng emulator nếu khả dụng; HBase làm thí nghiệm wide-column riêng. Không đánh đồng HBase/emulator với benchmark Google Cloud Bigtable |
| Pig | P1: bài ETL/batch trên cùng dữ liệu, cùng với Hadoop; không thay matching bằng logic giả |
| Sqoop | P2: bài chuyển dữ liệu PostgreSQL ↔ HDFS, kiểm tra schema/count/digest và tốc độ nhập/xuất |
| YARN | P1: triển khai và đo phân bổ tài nguyên/job khi dùng Hadoop; không gọi là engine thay Polars |
| Oozie | P6: bài điều phối DAG, retry và resume của pipeline Hadoop; đối chiếu độ phức tạp với runner hiện tại |
| ZooKeeper | Bài hạ tầng với HBase/Hadoop khi cần; kiểm tra mất một node, khôi phục cấu hình. Kafka baseline hiện dùng KRaft, không thêm ZooKeeper chỉ để đủ tên |
| Elasticsearch / Druid | P5: thử serving/tìm kiếm hoặc aggregation có nhu cầu thực tế; đánh giá như kho phục vụ bổ sung, tính chi phí đồng bộ và indexing |

Mỗi mục phải có trạng thái cuối: `functional_pass`, `benchmarked`, `selected`, `not_suitable`, `unsupported` hoặc `external_service_pending`, kèm lý do và bằng chứng. Không gọi một ứng viên là đã benchmark khi chỉ có file compose hoặc chạy emulator.

Các ví dụ nhắc đến trong slide như Oracle/SQL Server, Tableau/Matlab và nền tảng đám mây không tự động trở thành ứng viên thay toàn bộ luồng. Nếu cần bao phủ các sản phẩm này, tạo bài thử riêng với quyền sử dụng/tài nguyên thực tế. Không tự mở dịch vụ trả phí hoặc suy số đo cloud từ máy local.

## 4. Thứ tự thực hiện và quản lý baseline

```text
P0: đóng băng baseline, dữ liệu, adapter, metric và giới hạn tài nguyên
 ↓
P1: chọn xử lý
 ↓ full pipeline + kiểm tra phục hồi
P2: chọn lưu trữ/định dạng/table format
 ↓ full pipeline + kiểm tra phục hồi
P3: chọn kho phục vụ kết quả
 ↓ full pipeline + kiểm tra phục hồi
P4: chọn broker
 ↓ full pipeline + kiểm tra phục hồi
P5: chọn lớp truy vấn/cache
 ↓ full pipeline + kiểm tra phục hồi
P6: so batch-only / Lambda / Kappa
 ↓
P7: kiểm tra tương tác, đối chứng A2 gốc và ứng viên đứng nhì
 ↓
P8: canary → chuyển luồng chính → theo dõi và sẵn sàng rollback
```

Lý do: đo nút thắt xử lý trước; chọn nơi chứa dữ liệu trước các engine cần đọc nó; chọn broker sau khi hiểu tốc độ consumer; so mô hình toàn hệ thống sau khi có các thành phần đã kiểm chứng.

Các dependency như HDFS/YARN có thể được dựng trước để chạy P1. Việc dựng dependency không có nghĩa đã chọn nó thắng P2. Nếu một ứng viên bắt buộc đổi nhiều vai trò, xếp vào thử nghiệm combo riêng và nêu rõ phần thay đổi, không đưa vào bảng so thay một vai trò.

Sau mỗi vòng giữ hai cấu hình: `baseline_before` và `candidate_after`. Cấu hình thắng chỉ làm baseline thử nghiệm tiếp theo sau kiểm chứng tích hợp. Dashboard chính tiếp tục dùng bản đã được xác nhận; không thay production sau một phép đo nhỏ.

## 5. P0 — Chuẩn bị để số đo có ý nghĩa

- [ ] Ghi commit code, diff chưa commit, dependency lock/image digest và cấu hình đang dùng; không trộn thay đổi thuật toán trong lúc đo.
- [ ] Chốt bộ nguồn slide và lập inventory có file/trang cho từng công nghệ/mô hình.
- [ ] Sao lưu pointer dashboard và kiểm tra có thể quay lại; Bronze gốc và các snapshot cũ không bị sửa/xóa.
- [ ] Tạo vùng thử độc lập: compose project, ports, topics, groups, volumes, DB và checkpoint riêng; không dùng chung journal của luồng chính.
- [ ] Kiểm tra CPU/RAM/disk trống, Docker và khả năng chạy từng ứng viên. Chạy tuần tự để không làm thiếu RAM hoặc ảnh hưởng dashboard.
- [ ] Đo lại A2 thật với phiên bản nghiệp vụ hiện tại; xác định thời gian nằm ở crawl, dedup, lọc, trích xuất, embedding, matching, commit hay publish.
- [ ] Lưu baseline bất biến `B_initial`, cấu hình và dữ liệu tham chiếu; không ghi đè kết quả benchmark 28 lượt cũ.
- [ ] Chốt ngân sách tài nguyên, tải tin mới, ngưỡng độ mới dữ liệu mục tiêu và quy tắc xếp hạng trước lượt đo chính.

Baseline mới phải có hai profile: `delivery-core` để so cơ chế truyền/ghi và `business-full` chạy nghiệp vụ thật. Không dùng kết quả profile thứ nhất để kết luận profile thứ hai nhanh.

## 6. Bộ dữ liệu và workload dùng chung

### 6.1. Đóng băng đầu vào

- Snapshot tham chiếu hiện có: `bilingual_20261201_101702_b5297a0d`, khoảng 238.106 bài. Khi thực thi phải đọc manifest để xác nhận, không hard-code con số làm điều kiện đúng.
- Xuất manifest gồm source snapshot, SHA256, số dòng, khóa bài, tỷ lệ Anh/Việt, nhãn, độ dài thân bài, khoảng ngày, tỷ lệ trùng và thiếu dữ liệu.
- Bộ replay nội dung phải lấy từ Bronze thực tế hoặc raw fields có provenance; không gửi nhãn Silver vào rồi gọi là xử lý Bronze đầy đủ.
- Dữ liệu mạng/crawl mới được thu một lần thành Bronze bất biến rồi phát lại cho tất cả ứng viên. Thời gian Internet báo riêng, không làm ứng viên đo sau gặp dữ liệu/độ trễ khác.
- Bộ correctness theo logic hiện tại là tham chiếu tính tương đương, không phải ground truth chứng nhận độ chính xác NLP. Giữ riêng mẫu đã review để kiểm tra chất lượng.

### 6.2. Workload

| Mã | Đầu vào | Mục đích |
|---|---|---|
| W0 | 100–500 bài, có tiếng Anh/Việt, trùng, cập nhật, lỗi và thân bài dài | Smoke, schema và adapter |
| W1 | Cùng tập replay 1K/10K bài, phát đều theo tốc độ định trước | Độ trễ tin mới, backlog, độ mới dashboard |
| W2 | 10K/50K bài, gửi dồn | Throughput và drain khi backfill |
| W3 | Toàn bộ lịch sử đóng băng | Dung lượng, thời gian full rebuild và tính đúng toàn kho |
| W4 | Toàn bộ tập bài tai nạn đủ điều kiện matching từ snapshot | Tách thời gian/đầu ra matching khỏi phần lớn tin thường |
| W5 | Update cùng URL, bản tin đến muộn, phát lại, restart và sửa lỗi thuật toán | Phục hồi, idempotency, rebuild và loại bỏ kết quả cũ sai |
| W6 | Cùng bộ truy vấn; 1/5/10 client đọc, có cả cập nhật nền | Serving/query dưới tải đồng thời |

W1 chốt ít nhất một mức tải sát nhu cầu crawl thực tế và một mức gây áp lực; dùng cùng lịch phát cho mọi ứng viên. Có thể tái hiện 50/200 bài/s của đợt cũ như bài core riêng, không gọi đó là tải NLP mà hệ thống mặc nhiên đáp ứng.

Các mẫu 1K/10K/50K phải có seed và cùng danh sách khóa, bao phủ Anh/Việt, nhãn, nguồn, ngày và độ dài nội dung; không chỉ lấy prefix toàn tin thường. Không nhân bản bài rồi gọi là dữ liệu thật mới hoặc coi 238K bài là 238K vụ tai nạn.

## 7. Hợp đồng adapter và correctness

Các interface dự kiến, cần triển khai ở P0:

| Adapter | Hợp đồng |
|---|---|
| Source/broker | publish, poll, ACK/commit, replay, lag; giữ message key, thời điểm capture và payload |
| Processor | chuẩn hóa → khử trùng → lọc → trích xuất → matching; nhận version/config và phát kết quả cùng schema |
| Raw store | append/read theo snapshot, liệt kê partition, checksum và giữ provenance |
| Serving store | transaction/upsert hoặc cơ chế tương đương đã công bố; đọc event/article/link/review; publish generation |
| Query engine | chạy cùng yêu cầu truy vấn và trả kết quả chuẩn hóa |

Điều kiện bắt buộc trước khi xếp hạng:

1. Không mất khóa, không nhân bản bản ghi logic sau retry; phân biệt message nhận lại với bản ghi bị ghi trùng.
2. Giữ đúng payload, schema, timezone, null, ngôn ngữ, version và tham chiếu Bronze.
3. Cùng nhãn lọc, trường extraction và liên kết bài–sự kiện trên workload có thứ tự/cấu hình cố định.
4. So sự kiện bằng tập thành viên và giá trị tổng hợp chuẩn hóa; không yêu cầu UUID/thời điểm chạy giống nhau. Với streaming phải giữ cùng thứ tự đến và quy tắc late data.
5. Không cộng trùng thương vong; không biến null thành 0; bài review không bị tự ý tính thành sự kiện.
6. Đầu ra query, thống kê tháng/ngày, quốc gia/tỉnh và số liệu dashboard khớp tham chiếu.
7. Lỗi giữa xử lý không làm mất snapshot đã publish; bản mới chỉ kích hoạt khi đủ kết quả và kiểm tra đạt.

Nếu thuật toán cần sửa, đóng một version mới, chạy lại baseline và ứng viên chịu ảnh hưởng. Không đổi regex, threshold, embedding hay cửa sổ matching riêng cho một ứng viên để làm số đo đẹp.

## 8. Metric và quy tắc lựa chọn

### 8.1. Metric chính theo vai trò

| Vai trò | Metric quyết định chính | Ràng buộc/metric phụ |
|---|---|---|
| Xử lý batch | Thời gian hoàn tất W2/W3 với nghiệp vụ tương đương | RAM đỉnh, CPU-seconds, spill, chi phí khởi động |
| Xử lý stream | p95 từ message được phát đến kết quả phục vụ được | Khả năng theo kịp W1, backlog, tài nguyên và xử lý late data |
| Raw/intermediate store | Thời gian đọc/ghi và replay cùng dữ liệu | Bytes vật lý, scan cột có chọn lọc, small-file overhead, phục hồi |
| Serving store | p95 bộ query W6, nhất là khi ghi nền | Commit p95, conflict, freshness, số client và tính nhất quán |
| Broker | p95 gửi → storage commit dưới W1 | W2 throughput/drain, lưu lượng/byte, RAM, phục hồi và replay |
| Query/cache | p95 từng query và thời gian hoàn thành bộ query | Cold/warm, concurrency, cache invalidation, freshness |
| Lambda/Kappa | Độ mới dashboard p95 và thời gian replay/sửa sai | Tài nguyên toàn hệ thống, độ phức tạp triển khai và phục hồi |

Lưu cả p50/p95/p99, số mẫu, throughput, thời gian tổng và drain; không chỉ báo trung bình. Throughput dưới tải phát đều bị giới hạn bởi producer, không phải trần năng lực.

`serveable_at` là khi kết quả đã commit và có thể đọc qua đường serving; đo thêm `dashboard_visible_at` sau publish/pointer. Không dừng đồng hồ ở lúc consumer mới nhận message. A5 hoặc engine cần xuất snapshot phải tính snapshot/publish trong độ trễ người dùng, đồng thời báo riêng ingestion.

### 8.2. Quy tắc chọn

1. Loại khỏi vòng xếp hạng nếu correctness, yêu cầu độ bền hoặc giới hạn tài nguyên không đạt; vẫn ghi lại lỗi để bao phủ ứng viên.
2. Xét trên hai trục tin mới và lịch sử. Chốt trọng số/ưu tiên nghiệp vụ tại P0 trước khi thấy kết quả; công bố bảng từng workload, không giấu trade-off bằng một điểm tổng tùy ý.
3. Mặc định chỉ thay baseline khi cải thiện ít nhất 15% metric chính, độ chênh lớn hơn nhiễu đo và metric quan trọng còn lại không xấu hơn 10%. Đây là ngưỡng ra quyết định của thí nghiệm, không phải cam kết SLA sản phẩm.
4. Nếu chênh lệch không rõ hoặc ứng viên thêm nhiều thành phần mà lợi ích nhỏ, giữ baseline. Không bắt buộc vòng nào cũng có người thắng mới.
5. Nếu không ai đạt mục tiêu độ mới dữ liệu, báo chưa đạt; không hạ mục tiêu sau khi thấy số đo để tuyên bố đạt.
6. Đánh giá thêm vận hành: số service/state/checkpoint, cách backup, thời gian dựng lại, độ khó debug và nhu cầu bảo trì. Không chọn hệ phức tạp hơn chỉ vì nhanh hơn trong một truy vấn nhỏ.

## 9. Phương pháp đo công bằng

- Cùng ngân sách tài nguyên toàn combo, không chỉ giới hạn worker mà bỏ qua broker/DB/JVM. Lưu cả per-service và tổng.
- Chạy một ứng viên tại một thời điểm, random/luân phiên thứ tự; ghi tình trạng tải nền, CPU, RAM, disk và môi trường Windows/Linux.
- DB/checkpoint cùng lớp lưu trữ; không đặt một DB trong OneDrive và DB khác trên Linux volume rồi kết luận khác biệt do engine.
- Smoke một lượt; mỗi workload chính có tối thiểu 5 lượt hợp lệ/ứng viên. Nếu dao động lớn, mở rộng tối đa 10 lượt và báo phân phối, không chọn lượt nhanh nhất.
- Mọi ứng viên tương thích đều được đo workload chính của vai trò; top 2 cùng baseline chạy full-history W3 và tích hợp toàn luồng. Ứng viên không tương thích phải có bài thử chứng minh lý do, không bị bỏ im lặng.
- Báo median, khoảng biến động và khoảng tin cậy của chênh lệch theo lượt. Không trộn cold start với warm steady state hoặc loại lượt chậm sau khi thấy kết quả.
- Đo startup/model warm-up, cache lạnh/ấm, index build, compaction, snapshot export và publish riêng; báo thêm tổng thời gian hoàn tất người dùng phải chờ.
- Giữ cùng batching, flush/commit, partition và concurrency trong phép đo cô lập. Tuning riêng có ngân sách như nhau và bảng kết quả riêng.
- Khóa mô hình embedding/cách chia đoạn, seed, threads và thiết lập số học. Nếu GPU, tách profile, không cho một ứng viên dùng GPU còn bên khác dùng CPU.
- Dùng monotonic clock cho duration; kiểm tra clock skew trước khi tính latency qua process/container. Lưu mốc producer release, receive, commit, query-ready và publish.
- Với Spark/Flink/Storm/Kafka Streams gọi Python: ghi nơi Python chạy, số lần serialize/RPC và mức song song thực. Callback chạy trên driver không phải bằng chứng phân tán NLP.
- So Kafka/Redis ở mức độ bền công bố tương đương; ACK không được tự gọi là fsync. Ghi rõ replication factor, AOF/fsync và điều kiện lỗi đã thử.

## 10. Nội dung thực hiện từng vòng

### P1 — Processor

- [ ] Tách nghiệp vụ dùng chung thành callable có schema/version rõ, profiling từng bước.
- [ ] Đo Polars hiện tại: đơn bài, gom lô, giới hạn threads và cache đã xác định.
- [ ] Spark: batch và Structured Streaming; phân biệt callback tại driver với partition/UDF thực sự phân tán.
- [ ] Hadoop MapReduce/Pig: batch ETL; tích hợp Python theo cơ chế phù hợp và ghi rõ phần không phân tán được.
- [ ] Flink, Storm, Kafka Streams: adapter stream/state và cầu nối Python khi cần. So đúng semantics cửa sổ/late data; không thay bằng parse/hash nhẹ cho bảng NLP.
- [ ] Chạy W0/W1/W2/W4/W5; top 2 chạy W3. Ghi hạn chế triển khai nếu ứng viên chỉ chạy được core, không đưa vào bảng full nghiệp vụ.
- [ ] Chọn phương án tạm thắng và chạy toàn luồng với broker/kho baseline.

### P2 — Raw storage, định dạng và Delta

- [ ] Cùng Parquet: filesystem so với HDFS; đo đọc/ghi, partition pruning, nhiều file nhỏ và full replay.
- [ ] Trên cùng nền đã chọn: Parquet so với Avro/ORC cho cùng schema, codec và dữ liệu logic; báo cấu hình compression, không so file nén với file không nén như khác biệt format thuần.
- [ ] Delta: thử append/update, retry commit, history và snapshot; chỉ thay nếu cần/lợi ích thực. So chi phí table transaction, không coi Delta là filesystem mới.
- [ ] Thử Sqoop import/export PostgreSQL ↔ HDFS riêng; không gộp tốc độ transfer vào benchmark processor.
- [ ] Thử mất/restart DataNode, kiểm tra file và khả năng đọc lại. Single-host nhiều container chỉ mô phỏng lỗi process/node logic.
- [ ] Tích hợp vào luồng, bảo toàn Bronze và cơ chế đọc snapshot cũ.

### P3 — Serving store và NoSQL

- [ ] Đo DuckDB và PostgreSQL với cùng schema, index phục vụ query và cùng logical transactions.
- [ ] MongoDB/CouchDB: thiết kế document cùng nghiệp vụ; kiểm tra update/link/review và aggregation.
- [ ] Cassandra/HBase: thiết kế theo access pattern; báo bảng/query-specific copy, write amplification và chi phí đồng bộ.
- [ ] Redis durable serving, DynamoDB Local, Riak: thử KV đúng chức năng, so với bảng KV tương đương trước khi xét dashboard.
- [ ] Neo4j: bài truy vấn quan hệ riêng; xác định có lợi ích thực so với SQL join hay không.
- [ ] Bigtable emulator: bài API riêng nếu môi trường hỗ trợ; kết quả không thay thế cloud benchmark.
- [ ] Đo W5/W6, read-after-write, crash giữa cập nhật event/link/summary; thiếu transaction phải có chiến lược nhất quán, không bỏ qua bước đó.
- [ ] Chọn store chính; store chuyên biệt chỉ bổ sung khi lợi ích truy vấn bù chi phí đồng bộ/vận hành.

### P4 — Broker

- [ ] Redis List từng bài là đối chứng cũ, Redis List batch và Kafka cùng batch size là phép đo cô lập.
- [ ] Producer phát cùng raw message, cùng tốc độ, cùng thứ tự; chỉ commit/ACK sau dữ liệu bền vững theo profile đã công bố.
- [ ] Đo W1/W2/W5, backlog và drain; kiểm tra consumer chết trước commit, sau commit trước ACK/offset, producer timeout và broker restart.
- [ ] Tách bài replication nhiều broker/Redis replica khỏi single-node throughput. Không kết luận high availability từ replication factor 1.
- [ ] Kiểm tra replay/backfill và nhiều consumer group khi cần; Redis List không tự có semantics retained log như Kafka.
- [ ] Tích hợp broker được chọn, kiểm tra checkpoint và không tạo lại sự kiện sau retry.

### P5 — Query engine, search và cache

- [ ] Chuẩn bị query thật: số vụ theo ngày/tháng/quốc gia/tỉnh, thương vong, top sự kiện theo số bài, danh sách review, tra bài của sự kiện và tìm kiếm.
- [ ] So DuckDB/PrestoDB/Spark SQL/Hive/Impala trên cùng dữ liệu logic và cùng kết quả; đảm bảo connector/format được engine hỗ trợ.
- [ ] Không bắt các engine cùng dùng một format không hỗ trợ; đánh dấu nhóm tương thích và tính chi phí chuyển dữ liệu khi phải chuyển.
- [ ] Elasticsearch/Druid thử cho search/aggregation tương ứng, tính cả indexing lag; không thay nhầm event store giao dịch.
- [ ] Redis/Memcached cache đối chứng không cache; đo hit/miss, invalidation sau publication và stale reads.
- [ ] Đo W6 cold/warm, concurrency và cập nhật nền. Đưa engine thắng vào dashboard qua adapter, không chỉ chạy SQL ở terminal.

### P6 — Batch-only, Lambda và Kappa

- [ ] Định nghĩa cùng business semantics, cùng tập tin đến muộn/cập nhật và cùng thời điểm chốt kết quả.
- [ ] Batch-only làm mốc độ đơn giản/chi phí, không gọi là ứng viên đáp ứng realtime nếu không đạt freshness.
- [ ] Lambda: master data bất biến, hai nhánh batch/speed và serving reconciliation theo watermark; giải quyết overlap/update/retraction trước khi hợp nhất view.
- [ ] Kappa: một đường xử lý cho dữ liệu mới và replay; versioned state/output; không chạy một batch matching riêng rồi gọi là Kappa thuần.
- [ ] Tách tác động cửa sổ matching 24h/48h hiện có khỏi tác động kiến trúc. Khi so kết quả cuối phải dùng cùng quy tắc nghiệp vụ hoặc báo riêng việc khác semantics.
- [ ] Replay W3, thêm W1 trong khi replay, chạy W5 sửa lỗi; đo độ mới dashboard, thời gian bắt kịp và độ đúng khi chuyển thế hệ.
- [ ] Không gắn nhãn Kappa chỉ vì có Kafka, hoặc Lambda đầy đủ chỉ vì có hai file DuckDB.

## 11. P7/P8 — Kiểm chứng combo và đưa vào sử dụng

- [ ] Chạy combo cuối và A2 ban đầu trên cùng W1/W3/W5/W6 với tài nguyên toàn hệ thống tương đương.
- [ ] Đổi lại từng thành phần đứng nhì; ưu tiên kiểm tra tương tác processor × batch size × broker, store × query engine, HDFS × processor.
- [ ] Nếu người thắng đổi khi ghép combo, cập nhật quyết định và chạy lại các phần chịu ảnh hưởng. Không mặc định chọn dần sẽ ra tối ưu toàn cục.
- [ ] Chạy fault test có kịch bản: kill consumer, broker/DB restart, replay message đã commit, input hỏng và lỗi giữa publish.
- [ ] Chạy ít nhất một chu kỳ lịch sử + một đợt tin mới đóng băng; tiếp theo canary với crawl mới thật.
- [ ] AppTest/dashboard: toàn lịch sử, hôm nay, tháng 3/2026 đã sửa lỗi năm, Anh/Việt, quốc gia/tỉnh, map và chuyển batch/stream đều đúng.
- [ ] Canary ghi vào namespace riêng và so đầu ra. Chỉ đổi pointer/cấu hình luồng chính sau khi đạt; không dual-write trực tiếp vào cùng event store.
- [ ] Giữ cấu hình trước chuyển đổi, điểm offset/watermark và snapshot đã publish; rollback bao gồm broker/processor/state/schema chứ không chỉ pointer dashboard.
- [ ] Theo dõi tối thiểu 24 giờ hoặc một chu kỳ tải đủ đại diện; số liệu tại máy này không được gọi là SLA production nhiều người dùng.

## 12. Tổ chức code, kết quả và khả năng tiếp tục

Các đường dẫn dưới đây là thiết kế sẽ triển khai, chưa phải các lệnh/adapters đã tồn tại:

```text
benchmark/roles/
  inventory.yaml            # công nghệ, vai trò, trạng thái hỗ trợ
  protocol.yaml             # workload, metric, gate và ngân sách tài nguyên
  configs/                  # baseline và từng candidate bất biến
  adapters/                 # broker/processor/storage/serving/query
  workloads/                # sampler, replay và truy vấn chuẩn
  correctness/              # so schema, keys, groups và aggregates
  faults/                   # kịch bản lỗi và khôi phục
  runner.py                 # chạy/resume từng trial, tuần tự mặc định
  report.py                 # kết quả, biểu đồ và quyết định

data_artifacts/architecture_benchmark/<experiment_id>/
  environment.json
  dataset_manifest.json
  checkpoints.json
  runs/<trial_id>/           # config, stdout/stderr, timing, resources, correctness
  runs.csv
  summary.csv
  role_decisions.json
  report.md
```

`trial_id` gắn role/candidate/workload/repetition/version; kết quả hoàn tất không ghi đè. Một checkpoint chỉ xác nhận trial khi output và kiểm tra đủ, không đánh dấu hoàn tất chỉ vì process thoát. Có thể tiếp tục từ trial chưa xong sau restart.

Mỗi dòng kết quả tối thiểu có: experiment/trial ID, commit+diff hash, dataset hash, role, candidate, profile, workload, repetition, cold/warm, input/output count, correctness, duration, throughput, latency, query p95, startup/model/snapshot/publish time, CPU-seconds, RAM peak, disk bytes, retries, recovery time, config và log paths.

Nếu stack không khởi động, lưu failed attempt riêng với lỗi; không đưa số 0 vào median như một lượt thành công. Nếu không đủ tài nguyên, thu nhỏ bài functional hoặc để pending, không giả kết quả phân tán.

## 13. Mốc nghiệm thu và ưu tiên công việc

| Mốc | Hoàn thành khi |
|---|---|
| M0 | Có inventory, protocol, dataset manifest, môi trường cô lập và baseline A2 mới chạy thật |
| M1 | Các processor được thử đúng phạm vi, có người thắng tạm thời và giới hạn rõ |
| M2 | Chốt raw storage/format/table format, replay không mất lịch sử |
| M3 | Chốt event store; các bài NoSQL/graph có kết quả hoặc lý do pending |
| M4 | Broker được so cùng batch/durability, replay và recovery đạt |
| M5 | Query/cache/search có số đo trên dashboard và kiểm tra freshness |
| M6 | Có hai mô hình Lambda/Kappa thực sự khác nhau, cùng bài replay/sửa sai |
| M7 | Combo cuối vượt kiểm chứng tích hợp, đối chứng và fault tests |
| M8 | Canary và chuyển luồng chính hoàn tất, có cấu hình rollback và báo cáo cuối |

Không đặt thời gian hoàn thành toàn bộ trước khi đo M0: số ứng viên, chi phí cầu nối Python và tài nguyên cluster có thể lớn. Sau M0, tính ngân sách thời gian từ số trial × median thời gian trial + startup/replay/fault tests; cập nhật tiến độ theo mốc và số trial, không báo phần trăm tùy ý.

**Bước triển khai đầu tiên:** thực hiện P0/M0, sau đó chạy P1; chưa bắt đầu bằng việc thay Kafka/DuckDB trong luồng chính hoặc dựng đồng thời tất cả dịch vụ.

## 14. Điều phối thực thi — cập nhật 02/12/2026

Plan này là phạm vi toàn đợt P0–P8. Các checklist phía trên là điều kiện nghiệm thu, không phải xác nhận đã hoàn thành. Cấu trúc ở mục 12 là thiết kế ban đầu; mã thực thi và bằng chứng thực tế nằm trong `benchmark/roles/` và thư mục experiment bên dưới.

- Experiment đang dùng: `data_artifacts/architecture_benchmark/roles_20261201_v3`.
- Đã có baseline A2 qua Kafka, kiểm chứng toàn lịch sử 238.106 đầu vào, và các chuỗi backfill Polars/Spark 10K, 50K. Đây là bằng chứng từng workload, chưa đủ chốt toàn bộ P0/P1.
- Đã hoàn tất 50 lượt backfill chính: Polars, Spark batch, Spark Structured Streaming, Flink và Hadoop; mỗi processor có 5 lượt 10K và 5 lượt 50K. Các lượt được đưa vào tổng hợp đã qua đủ kiểm chứng đầu ra; chưa dùng riêng tốc độ backfill để chọn processor.
- Đã chạy matching riêng, đọc snapshot đồng thời 1/5/10 client và tải streaming 10K ở 50/200 tin mỗi giây. Đây là các bài chẩn đoán một lượt, chưa phải bằng chứng N5 hay SLA. Tải 50/200 tin mỗi giây đều có backlog hiển thị, dù kiểm chứng dữ liệu đạt.
- Cả 5 processor trên đã đạt bài cập nhật/replay gồm 7 tình huống và phục hồi sau khi tiến trình chủ thoát đột ngột ở 4 điểm ghi/publish. Tổng hợp hash của 11 gate nằm trong `summaries/20261202T134332118602Z/recovery_summary.json` thuộc experiment. Phạm vi này chưa bao gồm broker hỏng, mất điện hay checkpoint độc lập của engine. Bằng chứng ghi nhận processor đã thực thi trước hoặc sau crash; không ép chạy lại phần Silver đã lưu hợp lệ.
- Đang so streaming cold/warm N5 với Polars đối chứng xen kẽ, sau đó thử SDK bổ sung. Các trạng thái này phải đối chiếu tiếp với log và tiến trình thực tế, không dùng để suy ra toàn P1 hoàn tất.
- P2–P8 còn phải thực hiện và nghiệm thu. Adapter, compose hoặc unit test có sẵn không được tính là đã benchmark công nghệ đó.

Thứ tự vận hành mỗi vòng:

1. Kiểm tra đủ dung lượng và tài nguyên, lưu cấu hình baseline cùng hash dữ liệu/code/model.
2. Chạy smoke và correctness trước; ứng viên lỗi phải sửa, giữ log lần lỗi rồi chạy lại kiểm tra liên quan.
3. Chạy từng ứng viên tuần tự, cùng dữ liệu và ngân sách tài nguyên; ít nhất 5 lần cho phép đo chính, tách cold/warm.
4. Đối chiếu Silver, Gold, replay và dữ liệu dashboard; kết quả sai bị loại khỏi xếp hạng tốc độ.
5. Lập quyết định theo metric mục 8, kiểm chứng full pipeline rồi mới nhận cấu hình thắng làm baseline vòng sau. Nếu chưa đủ bằng chứng thì giữ baseline hiện tại.
6. Sau P6, thực hiện P7/P8 đầy đủ: kiểm tra tương tác, lịch sử + tin mới, canary và rollback trước chuyển luồng chính.

Giữ nguyên Bronze/Silver/Gold gốc và pointer dashboard chính trong quá trình thử. Mỗi kết quả phải kèm phạm vi local/cluster/emulator, giới hạn tài nguyên và đường dẫn bằng chứng. Không bật đồng thời tất cả stack để đo trên máy hiện tại.
