# Hồ sơ thẩm định News Big Data Platform

**Bản bàn giao dữ liệu và kỹ thuật cho IT4931 · 29/12/2026, từ 12:06 UTC+7 · News-Big-Data-Platform · nhánh `feat/a2-incremental-medallion` · mốc `b10187cc4eabb9ab2f0c7822780d3aa5f58b9968`** [E001]

## Đọc nhanh

Một lượt đọc RSS tạo ra nhiều **lần quan sát**. Một URL có thể trở lại trong nhiều lượt. Nhiều URL có thể đăng lại cùng nội dung, nhiều bài độc lập có thể kể cùng một vụ và một bài thiếu chứng cứ có thể phải chờ duyệt. Vì vậy mỗi con số cần đi cùng đơn vị, thời gian, phiên bản và tập nguồn. Trong bản công bố cục bộ ngày 18/11, 281 bài mang nhãn tai nạn tương ứng 232 liên kết và 49 hồ sơ chờ duyệt. Các liên kết dẫn tới 206 vụ. Cả bốn số đều truy vấn được trực tiếp [E005–E006]. Một vụ ở đây là kết quả quyết định của hệ thống trên tin thu được. Chưa có sổ tai nạn độc lập xác nhận mức bao phủ ngoài đời.

Sau PR #14, đường chạy Compose nối RSS → Bronze HDFS → RabbitMQ → Flink → Python. Batch đọc lại Bronze, đối soát trên phạm vi dài hơn. Cả hai xuất Silver và cập nhật MongoDB Gold theo phiên bản. Streamlit truy vấn qua Analytics, Serving cho phép lần về bài. Phần đáng khảo sát nhất là **duy trì quan hệ bài–vụ có thể kiểm tra lại khi tin đến muộn hoặc quyết định thay đổi** [E007–E012]. Máy khảo sát đọc được cấu hình 18 dịch vụ nhưng Docker Engine không phản hồi. Chưa xác nhận chuỗi live sau refactor. Bộ đo lịch sử, nạp thật dở dang và công bố trộn mô phỏng có phạm vi khác nhau [E013–E015].

Quy ước dùng xuyên suốt hồ sơ. **Đã kiểm chứng thực tế** chỉ áp dụng cho phép đọc, log, artifact hoặc kết quả đo ở phạm vi được ghi. **Đã triển khai** chỉ hành vi truy được đến mã/cấu hình. **Được mô tả** là lời thuật hoặc kế hoạch chưa có bằng chứng trực tiếp. **Chưa hoàn thành** là phần có bằng chứng tiến độ dở dang. **Đề xuất** dùng cho phép đo hoặc cải tiến tương lai. **Chưa xác định** khi thiếu căn cứ. Các diễn giải về lợi ích, rủi ro và cách trình bày mang nhãn phân tích. Đường dẫn tương đối từ gốc dự án, ký hiệu `P/` là `src/news_platform/`. Sổ minh chứng đặt theo nhóm chủ đề để có thể trích từng phần độc lập.

## Ranh giới khảo sát và kiểm kê [E001–E003, E015]

Trước khi tạo hồ sơ, Git không ghi nhận chỉnh sửa tracked hoặc staged. Ngoài Git có DOCX IT4931, `bao_cao_benchmark_kien_truc.md`, `docs/CODEX_HANDOFF.md`, `docs/PROJECT_EXECUTION_LOG.md`, `docs/details/streaming_walkthrough.md`, `reports/project_execution_log.json`. Các cây bị ignore gồm `data`, `data_artifacts`, `benchmark`, môi trường ảo, cache và vết package cũ. Hồ sơ dùng DOCX và snapshot cục bộ có ghi rõ nguồn. Người chỉ clone Git có thể thiếu chúng.

| Nhóm | Số tệp tracked | Mức khảo sát và giới hạn |
|---|---:|---|
| src | 144 | Đối chiếu entry point, lời gọi, cấu hình và hợp đồng của ingestion, preprocessing, classification, extraction, matching, common, storage, database, streaming, batch, analytics, serving, dashboard, config. Tài nguyên JSON gồm registry và địa giới. |
| infrastructure | 17 | Compose ở gốc cùng Dockerfile ứng dụng, dashboard và Flink, Maven/Java, XML Hadoop, init Mongo và launcher. Đọc tĩnh. |
| scripts | 60 | backfill, simulation và maintenance. Nhóm cuối có khám phá feed, crawl lịch sử, audit lọc/trích xuất/identity, tạo biên địa lý và xuất dashboard. CLI riêng có thể tạo artifact ngoài luồng Compose. |
| benchmarks | 2.022 | Kiểm kê kho đóng băng, so báo cáo và tệp đo theo phase. Đường dẫn lịch sử có thể cần dựng lại workspace. Không chạy lại benchmark. |
| tests | 86 | unit, integration và end_to_end. Kiểm tra phạm vi CI, fixture và báo cáo chạy trước đó. |
| docs | 50 | Kiến trúc, vận hành, lịch sử, danh bạ nguồn và tiến độ Phase 7. Phân biệt tài liệu cũ với lệnh triển khai. |
| Còn lại | 10 | README, AGENTS, Compose, pyproject, mẫu env, ignore, Streamlit, GitHub Actions. Tổng 2.389. Kiểm kê theo danh sách Git, đọc sâu theo đường chạy và artifact, không xác nhận thủ công từng dòng của mọi tệp. |

Không có notebook .ipynb hay tệp .sql độc lập trong danh sách Git. SQL nằm trong Python, Java có job Flink và harness. Có CQL trong kho thí nghiệm. Lịch vận hành do tiến trình Python điều khiển. Chưa thấy DAG Airflow trên đường chạy. Dữ liệu ngoại vi gồm trang báo, tài nguyên mô hình, bộ địa giới, kho lịch sử cạnh repo, Docker volumes, HDFS, broker, Mongo, checkpoint và dịch vụ API. Máy này thiếu cây trạng thái `data_artifacts/phase7` dùng để tái đếm live. Không thực hiện thao tác ghi lên dịch vụ.

## Bài toán học phần và phạm vi cam kết [E002]

Bản DOCX cục bộ có tiêu đề “Xây dựng hệ thống thu thập và phân tích tin tức tai nạn giao thông”, kèm kế hoạch, nhật ký, WBS và ví dụ. Có thể xác định mục tiêu nhóm về thu thập đa nguồn, lưu lâu dài, xử lý lai và thống kê theo vụ. Chưa có xác nhận đây là đề chính thức do giảng viên ban hành, chuẩn đầu ra, rubric, trọng số, mẫu trình bày hay yêu cầu bắt buộc về số máy. Tài liệu ghi lịch báo cáo 14/10 và dự kiến 18/11/2026, kế hoạch tuần 8–13. Đối tượng sử dụng suy ra từ chức năng là người phân tích tin, người duyệt ca khó và người vận hành.

| Yêu cầu hoặc dự kiến trong WBS | Mức đáp ứng | Đối chiếu |
|---|---|---|
| 1.1–1.3 thu từ 3–5 báo, phân loại raw theo thời gian | Đã kiểm chứng thực tế ở snapshot cũ | Bảy nguồn Parquet [E005]. Đích hiện hành ORC, phân ngày UTC. Mẫu JSONL và lưu từng lần crawl lỗi trong DOCX chưa tương ứng hoàn toàn với collector. |
| 2.1–2.4 làm sạch, phát hiện bản trùng, bóc tách và lọc | Đã triển khai, có đầu ra cũ | Nhãn và trường trong Parquet [E006]. Mức loại trùng tuyệt đối chưa xác định. Ngưỡng ví dụ trong WBS không phải tham số runtime. |
| 3.1–3.3 truy hồi ứng viên, ghép, lưu sự kiện | Đã kiểm chứng thực tế ở snapshot | Quan hệ nhiều bài về một vụ và review [E006]. Cần nhãn độc lập để xác nhận từng quyết định. |
| 4 streaming và batch | Đã triển khai | Dự kiến Redis và hai bộ sự kiện, hiện dùng RabbitMQ/Flink và Gold chung [E007, E015]. Chưa có smoke test đầy đủ trên commit khảo sát. |
| 5.1–5.2 thời gian, thương vong, phương tiện, bản đồ và điểm nóng | Một phần | Có truy vấn, lọc và bản đồ hành chính. Chưa xác nhận heatmap vị trí chính xác, phát hiện tăng bất thường theo baseline, mọi cặp phương tiện hoặc nguyên nhân [E010–E012]. |
| 5.3 đóng gói, chạy trên máy khác, hồ sơ Word/PDF và slide | Một phần | Có hướng dẫn và cấu hình [E008]. Chưa xác minh nghiệm thu máy thứ hai, báo cáo và slide cuối kỳ. |

Bảng chia việc giao Huy lập kế hoạch, RSS, xây hệ thống và EDA (0.1, 1.2, 1.3, 2.1), Hoàng Anh cấu trúc raw (1.1), Quang Anh trùng, trích xuất và lọc (2.2–2.4), Quốc lọc ứng viên, ghép và CSDL (3.1–3.3). Bảng còn ghi 2.4 đang review trong khi nhật ký 28/10 ghi Done. Mốc “Milestone 2 – 60%” thuộc tài liệu kế hoạch cũ. Các ghi chép này chưa đủ phân bổ công sức cuối kỳ hay quyền tác giả bản refactor.

## Dữ liệu đầu vào và quan sát trực tiếp

### Danh bạ, cách lấy và chất lượng [E003–E005]

| Tập | Nguồn, định dạng, nhịp | Phạm vi và lưu trữ | Hạn chế |
|---|---|---|---|
| RSS mặc định | HTTP GET, XML qua feedparser, Polars. Mỗi lượt dùng tối đa 3 luồng mặc định, các feed cùng nguồn lần lượt. | 36 nguồn active với 68 mục URL trong registry Việt tại commit khảo sát. Compose yêu cầu chu kỳ 300 giây. HDFS Bronze. | Còn 28 unverified, 4 alias, 4 foreign_language trong 72 dòng. Danh bạ chưa chứng minh nguồn còn trả tin. |
| Hạt giống và RSS Anh | Script riêng kiểm tra trang, thân bài, ngôn ngữ và RSS. 28/11/2026, 393 URL thuộc 276 hostname, 275 nhà xuất bản sau chuẩn hóa. | Báo cáo ghi 278 lấy được thân bài, 68 thiếu, 43 lỗi HTTP, 3 lỗi mạng, 1 chuyển miền. 122 nguồn và 4.443 URL RSS riêng. Bronze english/seeds và english/rss. | Báo cáo ghi 217 feed, JSON tại HEAD đếm 204 phần tử feeds. Chưa rõ nguyên nhân. 149 nhà xuất bản chưa xác minh, 4 chưa xác minh ngôn ngữ. |
| Mở rộng Anh | Sitemap, mục tin, HTML và nội dung RSS. Phiên kết thúc 28/11 04:00 UTC, 12 worker, tối đa 24 sitemap và 40 thân bài/miền. | Báo cáo mở rộng ghi 932.260 URL ứng viên unique, 6.639 URL có văn bản Anh ở 230 nguồn, 5.359 băm nội dung. Trong cửa sổ 365 ngày có 5.991, cũ 211, tương lai 12, thiếu ngày 425. | Trường url_candidates riêng ghi 931.869, dùng đúng tên phép đếm. Có 403, 429, paywall, blog và trang pháp lý. Chưa xác minh quyền tái phân phối hay độ phủ. |
| Lịch sử thật | Parquet nhiều thư mục gồm news_history_50k bên ngoài, nhập theo ngày có dữ liệu. | Inventory SQLite rồi ORC ở /a2_live [E013]. Phạm vi ngày đăng rất rộng, cần kiểm tra ngoại lệ ngày. | Có nội dung chỉ nghĩa là chuỗi khác rỗng. Ngôn ngữ tin lịch sử có thể lấy theo nguồn. |
| Địa lý và tham chiếu | JSON cấu hình publisher_countries, GeoNames admin1/supplement, map_boundaries, lịch trong analytics. | Làm giàu, gắn mã, vẽ SVG theo số vụ [E011]. | Ranh giới tĩnh và nơi đặt báo có thể khác hiện trường. Chưa xác nhận độ chính xác tọa độ từng vụ. |
| Fixture và mô phỏng | Mẫu test, workload đóng băng và biến thể sim124 tạo theo mẫu | Tách ở các phép đo và khi đọc Merged [E014]. | Mẫu phát lại có thể chứa tin thật nhưng nhịp phát do bài đo quyết định. |

Collector mặc định nạp bảy schema ban đầu rồi cập nhật hoặc bổ sung các dòng active, gắn `vi` cho toàn bộ RSS_SOURCES. Registry tiếng Anh tham gia đường khai thác riêng và nhận diện nguồn lịch sử. Không có căn cứ suy ra collector này quét đồng thời mọi miền Anh. `requests` đặt timeout kết nối/đọc 10/45 giây. Với mỗi entry, đổi tên khóa, lấy description hoặc summary, dùng pubDate hoặc updated, bỏ bản thiếu ngày đọc được, title hoặc link, nhận content đầu nếu có, kiểm tra model. Lọc hostname theo danh sách cho phép, ghép frame và giữ link đầu trong nguồn. Các feed lỗi được log, toàn nguồn rỗng gây lỗi. Tác vụ hoàn thành trước được ghi trước, số frame chờ bị chặn theo workers. Chia ngày đăng UTC, bổ sung source và crawled_at, dùng observation `rss/{name}/{captured_at}`. Nhánh unknown-date là dự phòng. JSON kết quả ghi published/errors, --once trả lỗi khi có nguồn thất bại. Vòng lặp trừ thời gian đã chạy khỏi chu kỳ, không bảo đảm đúng 5 phút. Không có bằng chứng mỗi entry bị loại đều lưu thành dòng lỗi [E003].

### Kiểm chứng số liệu theo nguồn tại máy khảo sát [E005]

Đọc ngày 29/12 bằng DuckDB trên `data/bronze/<source>/*.parquet`, union_by_name, COUNT(*) và COUNT(DISTINCT link), cộng kích thước byte theo filesystem. Trộn lượt RSS và tệp history có sẵn. Cột cuối là số dòng trong tệp mang nhãn 20261118_085548 của từng nguồn. Tất cả dòng trong bảng đã kiểm chứng thực tế ở phạm vi local.

| Nguồn | Tệp | Byte | Quan sát | Link phân biệt | Lượt cuối nêu trên |
|---|---:|---:|---:|---:|---:|
| Báo Xây dựng | 53 | 7.192.746 | 4.462 | 3.754 | 50 |
| Dân trí | 19 | 1.011.454 | 1.766 | 583 | 100 |
| Thanh Niên | 56 | 7.475.811 | 4.778 | 4.096 | 50 |
| Tiền Phong | 60 | 7.537.319 | 5.187 | 4.448 | 50 |
| Tuổi Trẻ | 54 | 7.134.935 | 4.412 | 3.817 | 50 |
| VietnamPlus | 58 | 7.921.983 | 4.965 | 4.342 | 50 |
| VnExpress | 16 | 400.660 | 960 | 248 | 60 |
| Toàn bộ, đếm distinct lại toàn tập | 316 | 38.674.908 | 26.530 | 21.288 | 410 |

**Ví dụ có thể lần ngược [E006].** Ghép theo link từ `data/bronze/tienphong/history_00006128_00006581.parquet` sang articles.parquet của snapshot `a2_20261118_084426_52d66784`. Tiêu đề dài 75 ký tự bằng nhau, ngày đăng 20/10/2026 10:59:42 +07 đổi thành 03:59:42 UTC. Bài khóa rút gọn `02d7b900e8c4…` mang nhãn accident, Hà Nội, fatalities 1, injuries NULL. Nối article_key sang canonical_event_articles thấy decision matched. Nối event_id sang canonical_events được vụ `8b540e54-97f0-…`, ba bài, tổng tử vong 1, số bị thương NULL. Giữ khuyết khác số 0. Đã ẩn tiêu đề, URL và chi tiết cá nhân. Đây là đường qua dữ liệu đã xuất, chưa nối được bản ghi này đến checkpoint Flink hoặc API live.

Cùng snapshot có 20.886 not_accident, 73 skipped_video, 34 uncertain, 14 duplicate và 281 accident trong 21.288 dòng. GROUP BY article_count cho 184 vụ một bài, 19 vụ hai bài, 2 vụ ba bài và 1 vụ bốn bài. Tổng có trọng số bằng 232 liên kết. COUNT trên trường khác NULL cho 206 vụ có province, 96 có số tử vong và 69 có số bị thương. first_published_at từ 16/11/2025 18:55:56 tới 18/11/2026 07:10:27 UTC+7. Mẫu thiếu thương vong nhiều nên phải công bố mẫu số từng chỉ tiêu. Số link phân biệt trùng số dòng snapshot chưa chứng minh hai tập bằng nhau từng khóa.

**Phân tích 5V.** Volume thể hiện rõ qua chênh lệch lần quan sát, khóa, bài được lọc và vụ, cùng inventory triệu khóa [E013]. Velocity cần đo từ thời điểm thu đến công bố, do chu kỳ cấu hình và tải phát lại khác tốc độ tự nhiên. Variety nằm ở XML/HTML, văn bản hai ngôn ngữ, thời gian nhiều múi, trường lồng và dữ liệu địa lý. Veracity thể hiện qua trùng, ngày tương lai, thiếu thân bài và hàng chờ duyệt. Value có thể quan sát ngay trong vụ ba bài trên, người dùng đếm một vụ và vẫn lần lại được nguồn. Chưa có đánh giá tác động xã hội.

## Kiến trúc, phụ thuộc và vận hành

Bốn sơ đồ mô tả đường chạy ở mã hiện hành [E007–E012, E201–E214, E301–E312]. Mũi tên trong sơ đồ phụ thuộc chỉ từ điều kiện đến tiến trình cần nó. Mô hình container mô tả cấu hình có thể dựng. Số máy vật lý thực tế của môi trường live chưa xác định.

### Kiến trúc logic

```mermaid
flowchart LR
  News[Báo điện tử] --> In[Collector RSS]
  In --> B[(Bronze HDFS)]
  B --> R[Relay] --> MQ[RabbitMQ] --> F[Flink] --> W[Worker Python]
  B --> T[Batch và đối soát]
  W --> S[(Silver giờ)]
  T --> D[(Silver ngày)]
  W --> G[(MongoDB Gold)]
  T --> G
  G --> A[Analytics API] --> UI[Streamlit]
  B -->|Kiểm kê crawl| A
  G --> L[Serving API] --> X[Tra cứu và rà soát]
```

### Bố trí container và giao tiếp

```mermaid
flowchart TB
  subgraph Compose
    NN[namenode] --- DN[datanode1, datanode2, datanode3]
    MI[mongo-init] --> M[mongo]
    GI[gold-init] --> M
    C[collector] -->|WebHDFS 9870| NN
    R[relay] --> NN
    R -->|AMQP 5672| Q[rabbitmq]
    R --> M
    JM[jobmanager] --> TM[taskmanager]
    TM --> Q
    TM -->|HTTP 8091| W[stream]
    TM -->|Checkpoint 8020| NN
    W --> M
    W --> NN
    W --> Q
    B[batch] --> NN
    B --> M
    S[schedule] --> NN
    S --> M
    A[analytics] --> M
    A --> NN
    V[serving] --> M
    U[dashboard] -->|HTTP 8084| A
  end
  Browser[Trình duyệt] -->|18501| U
  Client[Ứng dụng tra cứu] -->|18092| V
```

### Dữ liệu qua từng ranh giới xác nhận

```mermaid
flowchart TD
  RSS[XML] --> Validate[Kiểm tra ngày, tiêu đề, host và link]
  Validate --> Shard[ORC và manifest Bronze]
  Hist[Parquet lịch sử] --> Inventory[SQLite chọn bản theo khóa] --> Shard
  Shard -->|RSS| Pub[Envelope và confirm]
  Pub --> Ack[Delivery chưa ACK trong Flink]
  Ack --> Req[HTTP worker]
  Req -->|InvalidArticle| Bad[Quarantine và hàng đợi lỗi]
  Req -->|Hợp lệ| St[Chuẩn hóa và xét thay đổi]
  St -->|Nội dung giữ nguyên| Commit
  St --> Online[Lọc và trích xuất trực tuyến]
  Shard -->|Tập ngày đã chốt| Day[Lọc và L1 batch rồi trích xuất]
  Online --> HS[Silver giờ]
  Day --> L2B[Đề xuất L2 batch] --> DS[Silver ngày] --> Commit
  HS --> L2[Đề xuất L2 stream nếu cần] --> Commit[Gold revision và biên nhận]
  Commit -->|Nhánh stream| OK[HTTP 204]
  Bad --> OK
  OK --> Barrier[Checkpoint hoàn tất] --> Confirm[ACK nguồn]
  Commit --> Read[Đọc theo snapshot]
  Read --> View[Thống kê, danh sách và chứng cứ]
```

Đây là thứ tự phụ thuộc dữ liệu logic. Silver và matching có thể dùng cùng kết quả trong bộ nhớ. Không cần đọc lại một tệp Silver sau từng bước. Trường hợp không thay đổi, tin ngoài phạm vi hoặc trùng có thể dừng trước L2. Sink chờ HTTP 204, nguồn ACK khi checkpoint tương ứng hoàn tất. Không có giao dịch chung giữa ba mốc. Khung HTTP thiếu byte hoặc sai định dạng có thể nhận 400, độ dài sai nhận 413.

### Phụ thuộc khởi động

```mermaid
flowchart LR
  NN[NameNode] --> DN[Ba DataNode]
  NN --> C[Collector]
  DN --> C
  M[Mongo healthy] --> MI[mongo-init xong] --> GI[gold-init xong]
  GI --> W[Stream]
  Q[Rabbit healthy] --> W
  NN --> W
  W --> R[Relay]
  GI --> A[Analytics] --> U[Dashboard]
  GI --> V[Serving]
  GI --> B[Batch hoặc schedule]
  NN --> B
  J[JobManager healthy] --> T[TaskManager]
  T -. cần submit JAR .-> Job[Job streaming]
  W -. đích HTTP .-> Job
```

### Thành phần và tài nguyên cấu hình [E007–E009]

Giới hạn bên dưới là CPU và bộ nhớ theo chuỗi Compose mặc định. Profile cho phép chọn tập dịch vụ. Các cổng máy chủ bind loopback. Tên service được phân giải trong mạng Compose. Không cộng trần của init, job một lần và daemon thành mức tiêu thụ.

| Service và profile khi có | CPU / RAM mỗi container | Chức năng, đường vào và phụ thuộc |
|---|---|---|
| namenode, datanode1–3 | 0,75 / 640m mỗi cái | Hadoop 3.4.1. NameNode chỉ format khi thiếu VERSION, metadata /a2/name, ba volume riêng /a2/data. Host 19877 → 9870. |
| rabbitmq | 0,75 / 768m | RabbitMQ 4.1, volume broker tại /var/lib/rabbitmq, 5677 → 5672. |
| mongo | 1,25 / 1024m | MongoDB 8.0, replSet a2 một thành viên, cache WiredTiger 0,25 GB mặc định, volume mongo tại /data/db, 27027 → 27017. |
| mongo-init, gold-init | CPU không chỉ rõ / 256m mỗi cái | mongosh chạy init-mongo.js sau health, rồi GoldStore.initialize sau init thành công. Chạy khởi tạo, không phải hai bản sao Mongo. |
| jobmanager, taskmanager | 0,75 / 768m và 1,5 / 1024m | Image Flink 1.20.3, một TaskManager khai báo, một slot mặc định. 18081 → 8081. XML HDFS gắn chỉ đọc. |
| collector (collector), relay (stream) | 0,5 / 512m và 0,25 / 256m | ingestion.collector bật riêng. streaming.relay chờ stream healthy rồi duyệt manifest. |
| stream (stream) | 0,75 / 768m | streaming.worker, HTTP nội bộ, queue lỗi, Mongo, HDFS, volume models. Biến PHASE7_ENRICH mặc định 1. |
| schedule, batch (profile cùng tên) | 1,5 / 2048m mỗi cái | batch.schedule tự gọi logic đối soát, batch.pipeline chạy theo tham số. Dùng volume models chung với stream. |
| analytics, serving | 0,75 / 768m và 0,5 / 256m | analytics.api ở 18084 → 8084 và serving.api ở 18092 → 8092. Chờ Gold init. |
| dashboard | 0,5 / 384m | Streamlit chạy dashboard/analytics.py ở 18501 → 8501. Chờ Analytics healthy. |

**Tái lập theo tài liệu, chưa thực hiện trong đợt đọc này [E008, E015].** Chuẩn bị Python 3.11, package dev từ pyproject, Linux containers, Compose v2, JDK 17, Maven, mạng tải image/thư viện/model. Tách project, cổng, image, volume, database và HDFS root. So biến shell với mẫu env. Kiểm tra Compose, build JAR từ infrastructure/flink/pom.xml, image JobManager dùng chung với TaskManager, image ứng dụng rồi dashboard. Bật các profile cần thiết, kiểm tra ba DataNode trong dfsadmin, hai init thoát thành công, health worker/API, số slot và jobs/overview. Trên cụm mới dùng infrastructure/flink/submit-stream.ps1 một lần, chờ RUNNING rồi mới lấy RSS. Khi khôi phục, kiểm tra checkpoint, chữ ký xử lý và manifest trước khi phát lại. Báo cáo refactor nêu băm byte nguồn thay đổi sau dời import và format, nên chưa có căn cứ chuyển checkpoint cũ trực tiếp sang bản này.

Theo dõi JSON collector, lỗi feed, tuổi manifest, relay_receipts, ready/unacknowledged/consumers, checkpoint, quarantine, pending_days, revision API và Gold, log Compose. Khi không thấy dữ liệu, kiểm tra lần lượt nguồn, ngày đăng khác ngày thu, receipt, job, hàng chờ, quyết định review và bộ lọc UI. HTTP 503 từ Analytics có thể do nguồn dữ liệu, từ worker báo xử lý bền vững thất bại và cần phát lại. Chưa thấy bằng chứng SLA hay cảnh báo trực ca. Cấu hình mặc định phase7_gold và /a2 khác đích lịch sử phase7_live và /a2_live. Tình trạng “đang chạy” hay “đã dừng” trong tài liệu vận hành thuộc máy và thời điểm ghi tài liệu.

### Luồng nạp lịch sử và dữ liệu mô phỏng [E013, E014, E312]

`history_inventory.prepare` loại nguồn lạ, thiếu tiêu đề, URL không hợp lệ, media, fixture nhận ra được, ngày trước 1990 hoặc tương lai. Tám luồng đọc theo nhóm 64 tệp, xử lý block tối đa 1.024 dòng. SQLite WAL lưu inputs(path PK, sha, n, valid, reasons) và candidates(article_key TEXT PK, source, title, description, content, link, pub_date, language, crawled_at, input_path, input_sha256, input_ordinal, day, has_body, has_description). So tuple ưu tiên có thân, có mô tả, mốc thu, đường dẫn và thứ tự dòng. Kiểm nguồn mất/đổi, tùy chọn resume-immutable bỏ qua tệp đã biết. history_launch điều phối, history_runner phát ngày history-v4 theo checksum, gọi backfill không enrich, xác nhận khóa, revision, API và replay ngày đầu. history_monitor xuất tiến độ. Relay bỏ tiền tố này. Lịch mở rộng từ ngày mới nhất qua 7, 30, 90, 180 ngày rồi toàn tập có xem lại biên. Đây là luồng nạp riêng.

| Chỉ tiêu, đơn vị | Giá trị và phạm vi | Cách xác định và mức xác minh |
|---|---|---|
| Dòng vật lý → hợp lệ → khóa duy nhất | 2.564.695 gồm 2.563.285 local và 1.410 dòng HDFS cũ bị loại. 1.443.858 hợp lệ, 1.381.302 khóa. | Artifact tiến độ 29/12 02:57:19 UTC [E013]. Kiểm tra 103 manifest cũ theo tài liệu, loại 1.000 benchmark, 120 pilot và 290 thử. Chưa tái đếm kho gốc. |
| Phân bố kho | 470.087 bài Việt từ 50 nguồn, 911.215 bài Anh từ 256 nguồn. Có/thiếu thân 828.210/553.092. Ngày đăng UTC 31/08/1997–27/12/2026. | Cùng inventory [E013]. Cả hai phân tổ cộng bằng 1.381.302. Chưa biết từng nguồn có dữ liệu liên tục hay không. |
| Tiến độ nạp | 115/936 ngày có dữ liệu, 699.724 khóa đã xử lý, 681.578 còn lại. Gold và API revision 122. | Ảnh tiến độ [E013], chưa hoàn thành. Mongo có thể đi trước xác nhận ngày. 18,49 khóa/s là trung bình theo thời gian trôi qua. CPU 91,89%, RAM 2,366/4,25 GiB tại lúc ghi. Ba lần thử lại, có OutOfMemoryException, BulkWriteError và OperationFailure. |
| Kết quả tại revision 122 | 10.370 bài accident, 740 trùng, 9.630 vào L2, 4.080 gắn vụ, 5.550 chờ, 3.876 vụ. | Đã kiểm chứng các tổng trong artifact [E013]. Bài đã gắn có thể cùng vụ. Đây là kết quả đang nạp. |
| sim124 ngày 29/12 lúc 11:21:52 UTC+7 | 10.449 bài gốc × 9 = 94.041 tin tạo mẫu, gồm 79.461 Anh và 14.580 Việt. Chạy Batch 5.433, ghi thẳng 88.608. | [E014] Bài tạo có khóa cha, số thứ tự, simulation.invalid. Mẫu ghi trực tiếp bỏ qua lọc, L1, trích xuất và L2. |
| Merged mốc công bố 240 | 39.920 bài giả lập đã ghép, 54.121 chờ, 39.909 vụ giả lập + 4.006 vụ thật tại lúc đối chiếu = 43.915. | [E014] sim_review phân bổ nhân tạo theo băm, lưu previous_event và previous_link. 57,55% chờ là kịch bản. Mốc 4.006 khác snapshot 3.876, không lấy hiệu để đo tăng trưởng khi thiếu lịch sử cùng revision. |

## Phân tích, API và sản phẩm

### Tình trạng triển khai chức năng [E010–E012]

| Chức năng | Dữ liệu và phương pháp | Đầu ra và giới hạn |
|---|---|---|
| A1–A5, E2, E4 | Đếm vụ, tổng và phân bố thương vong, so kỳ, độ nghiêm trọng và thương vong mỗi vụ. Phân biệt thiếu với xác nhận 0. | Dùng mẫu số riêng cho từng đại lượng. Không cộng các ô chồng lấn. |
| B1, B2, B4, B6 | Chuỗi theo kỳ, thứ trong tuần và lễ Việt Nam 2026. Phân biệt reported với occurred, ngày dân sự Asia/Ho_Chi_Minh, biên cuối loại trừ. | B4 chỉ dùng ngày xảy ra biết được. B6 loại nước suy từ báo. Không diễn giải ngày thiếu tin thành ngày không có vụ. |
| C1–C5 | Nhóm quốc gia, địa phương, thương vong, bản đồ hành chính và thành phố. C4 dùng ranh giới tĩnh, số liệu truy vấn động và SVG thế giới/Việt Nam. | C2/C3 cần địa phương đã biết. Độ phủ báo chí và suy nước theo nguồn có thể gây lệch. |
| F1–F4, G1–G3 | Nguồn, ngôn ngữ, bài/nguồn trên vụ, khoảng đưa tin, thiếu trường, nhãn và tỷ lệ ghép. | Một vụ có thể thuộc nhiều báo, nhiều tháng. Tỷ lệ ghép đo kết quả quyết định, chưa đo độ đúng. |
| H1–H3 | Từ khóa trong title/description, kết hợp ngày, địa bàn, ngôn ngữ, phương tiện, thương vong, nguồn, xem thành viên. | Request giới hạn 1–200 phần tử, offset không âm, từ khóa tối đa 256 ký tự. Dashboard ẩn một số trường địa chỉ và ID, có link bài. |
| I1, I2 | Đối chiếu tầng, kiểm kê dòng manifest hoặc đọc chi tiết Bronze, chuẩn hóa URL, tính lần đầu, tải theo thời gian và độ trễ. | /analytics/crawl trả capture theo partition, revision null. I2 quét dòng tốn hơn và không có cùng snapshot Gold. |
| Tra cứu Serving | GET /revision, /events/{id}, /events/{id}/members, /articles/{key}, /articles/{key}/provenance, /reviews | JSON theo whitelist. Phân trang với revision, cursor và limit. Khi 409 đọc lại từ trang đầu. Chưa thấy thao tác phê duyệt qua API này. |

Analytics dùng session PyMongo snapshot, đọc head và committed_at một lần trong yêu cầu. Với Merged, ghép revision công bố dịch trái 32 bit với revision thật và chọn watermark muộn hơn. Các yêu cầu khác nhau có thể thấy phiên bản khác nhau. GET dưới `/analytics/` có overview, comparison, time-series, geography, severity, sources, data-quality, pipeline, crawl. Thêm /events/search, /events/{event_id} và /analytics/capability/{code}. POST /analytics/{qid} chấp nhận Q1–Q9 hoặc AQ6.H2, JSON tối đa 16.384 byte, trả query_id, result, revision, as_of. Pipeline Mongo có $match, $lookup, $group, $addToSet, $sum, $project và allowDiskUse. Một số báo cáo đọc bảng về Polars, chẳng hạn B4 và B6. Đánh giá tham chiếu READY gồm A1, F1–F4, G1–G3 và H1–H3. Phần còn lại cần đọc giới hạn từng chỉ tiêu. Đây là nhãn tham chiếu Phase 6, chưa xác minh trực tiếp tất cả route sau merge.

Streamlit Compose gọi Analytics bằng HTTP, hiển thị bảng, trạng thái dữ liệu và bản đồ. Dashboard cục bộ app.py cổng 8501 dùng dashboard_current.json và snapshot DuckDB Canonical/Provisional, có thể mở Merged khi có marker. Cổng 18502 trong hướng dẫn backfill là một cách chạy analytics.py tại máy. Phải ghi tên nguồn cạnh ảnh chụp. Chưa có bằng chứng UI Compose ở phiên này đọc chính snapshot tháng 11. EDA cũ ghi đặc điểm RSS theo ngày crawl 20/10 và cấu trúc metadata. Kết quả phân bố tái đếm được nằm ở [E005–E006], gồm cả tỷ lệ thiếu có thể tính từ mẫu số cụ thể.

## Truy vết xử lý từ manifest đến quyết định theo vụ

Các hành vi dưới đây ở mức **đã triển khai**. Các khoảng thời gian, ngưỡng và số lần thử là tham số mã nguồn hoặc mặc định Compose. Mỗi phép đo thực tế cần gắn với lần chạy ở phần thực nghiệm. Đường dẫn Python rút gọn trong phần này tính từ `src/news_platform/`.

### Bảng truyền tải và điều phối

| Bước và chủ thể | Dữ liệu, kết nối và trạng thái | Khi gặp lỗi hoặc phát lại | Căn cứ |
|---|---|---|---|
| Relay Python đọc HDFS | Duyệt manifest Bronze qua WebHDFS, bỏ `history-v4/`, tra MongoDB `relay_receipts` theo đường dẫn và SHA-256. Đọc shard, đánh số dòng từ 0, phát từng dòng. Chế độ daemon ngủ 5 giây sau vòng quét, `--once` chạy một lượt. | Chỉ upsert biên nhận sau khi gửi hết shard. Sự cố giữa vòng có thể gửi lại cả phần đã phát. Daemon thử lại lỗi kết nối và HTTP tạm thời gồm SafeMode, lỗi khác có thể thoát. | E301 |
| Pika → RabbitMQ | Exchange mặc định, khóa định tuyến `a2.phase7.articles`, queue durable, mandatory, delivery mode 2, publisher confirm đồng bộ. JSON UTF-8 mang `schema_version=2`, `article` gốc, `article_key`, `bronze_reference=đường_dẫn#số_dòng`, `bronze_sha256`, `message_id` là băm JSON của bộ đường dẫn, SHA và số dòng. ID cũng nằm trong thuộc tính AMQP. | Confirm xác nhận phía broker. Biên nhận relay chưa chứng minh worker đã ghi Gold. Nếu chuẩn hóa lỗi, relay có thể gửi khóa rỗng để phía sau xử lý. | E301, E304 |
| RabbitMQ → nguồn Java Flink | Một nguồn gọi `basicGet` với auto-ack tắt dưới checkpoint lock. Giới hạn 64 delivery chưa ACK, nghỉ 100 ms khi không lấy được. Delivery tag thuộc channel. Snapshot gắn checkpoint với tag cuối, `notifyCheckpointComplete` ACK cộng dồn đến mốc hoàn tất, checkpoint hủy bỏ mốc chờ. | Tin chưa ACK có thể trở lại sau mất kênh. Vị trí topic/partition/offset trong DuckDB là đầu vào giả lập để tái sử dụng journal. Luồng này dùng queue và delivery tag, không có Kafka consumer group. | E302, E305 |
| Flink xử lý thời gian | Đọc `article.pub_date` bằng OffsetDateTime, watermark cho phép lệch 5 phút, idleness 1 phút. Phân lại theo `article_key`, giữ thời điểm đăng lớn nhất mỗi khóa trong ValueState TTL 4 ngày. Cờ muộn bật nếu thời điểm hợp lệ ≤ watermark hoặc nhỏ hơn mốc trước của khóa. | Lỗi đọc ngày cho sentinel Long.MIN_VALUE, khóa lỗi có thể thành `__quarantine__`. Worker tiếp tục kiểm tra. Tin muộn vẫn được gửi đi. Cửa sổ ghép vụ do Python thực hiện. | E302, E303 |
| HTTP mặc định | Compose đặt `PHASE77_BATCH_SIZE=0`, parallelism mặc định 1. `GoldSink` POST từng JSON tới `/commit`, kèm `X-Phase7-Late`. Worker dùng HTTPServer, GET `/health` chỉ kiểm tra được handler. | Flink đòi HTTP 204, timeout yêu cầu 3 phút. 204 cũng có thể là đã cách ly thành công. Lỗi thực thi trả 503 để phát lại. Độ dài bất hợp lệ trả 413, thiếu byte hoặc khung hỏng trả 400. | E303, E304 |
| HTTP gom lô tùy chọn | Với kích thước 1–64, nguồn gán số thứ tự. Sau MarkLate, `keyBy` hằng đưa về một OrderedDispatch, gửi tiền tố liên tiếp đến `/commit-batch`. Mỗi khung gồm độ dài 4 byte big-endian, cờ muộn 1 byte, payload gốc. Giới hạn 8 MiB/bài, 16 MiB/lô. Xả khi đủ, theo timer mặc định 250 ms hoặc trước snapshot aligned. | Lưu số kế tiếp của nguồn và commit. Khoảng trống thứ tự tại barrier làm thất bại checkpoint. Yêu cầu lỗi có thể lặp cả lô, từng bài đã ghi có biên nhận riêng. Bài quá lớn có thể lỗi ngay tại nguồn, ngoài đường cách ly của worker. | E302–E304 |
| Worker kiểm tra và cách ly | Kiểm cấu trúc, prefix/suffix manifest, ordinal, dạng SHA, tính lại ID và khóa bài. `InvalidArticle` dẫn đến ghi byte gốc vào `quarantine/<digest>.json` trên HDFS rồi gửi tham chiếu gồm id, hdfs, reason tới `a2.phase7.invalid` và ghi `quarantine_receipts`. | Cách ly do ứng dụng thực hiện. Có thể gửi lặp nếu dừng sau confirm và trước biên nhận. Đối chiếu ID từ metadata ở worker chưa tương đương việc đọc lại từng dòng từ HDFS. | E301, E304 |
| Batch hàng ngày | `batch_schedule.daily.next` khởi đầu tại 00:00 UTC ngày hiện tại. Mỗi tick tiến đúng một ngày đến hạn. Khóa so sánh khi cập nhật là mốc next cũ. Băm manifest theo ngày cùng phiên bản xử lý, hợp đồng và cờ enrich để phát hiện phần thay đổi. | Sau gián đoạn, xử lý lần lượt các mốc còn nợ. Daemon thử lại sau 60 giây khi lỗi. Nếu không có đầu vào cần ghi, có thể tiến lịch với trạng thái unchanged. | E306, E307 |

**Phạm vi bảo đảm.** Flink đặt `EXACTLY_ONCE` cho checkpoint mỗi 3.000 ms, tối đa một checkpoint đang chạy, timeout 180.000 ms, giữ checkpoint ngoài khi hủy, chiến lược failure-rate 18 lần trong 3 phút với độ trễ 5 giây [E302]. HTTP, RabbitMQ, HDFS và MongoDB có các mốc xác nhận riêng. Ví dụ, nếu worker commit rồi mất phản hồi, cùng thông điệp có thể đến lại. Worker tìm revision qua tiền tố `stream-<message_id>-`, trả lại revision nếu băm byte trùng, cách ly khi ID cũ mang byte khác [E304]. **Suy luận kỹ thuật** — thiết kế dự liệu giao lặp và khử tác động tại đích. Cần thử cắt kết nối tại từng mốc để xác nhận tính duy nhất của hiệu ứng xuyên hệ thống.

### Bảng pipeline và ranh giới thực thi

| Job, kích hoạt | Đầu vào → biến đổi theo thứ tự | Đầu ra, bên dùng và giới hạn | Căn cứ |
|---|---|---|---|
| `streaming.worker`, POST | Khôi phục raw trước của khóa từ catalog vào DuckDB tạm → chuẩn hóa → so fingerprint → nếu đổi thì gắn `is_duplicate=false`, `duplicate_status=unchecked` → lọc, làm giàu tùy chọn, trích xuất → ghi Silver theo giờ đăng UTC → lấy snapshot và ghép lùi 4 giờ nếu cần → commit. | Silver stream kèm nguồn gốc, catalog có `late_arrival`, extracted theo nhãn, bài/vụ/liên kết hoặc review cho truy vấn. Khi nội dung giữ nguyên, chỉ cập nhật quan sát trong catalog và ghi nhận thao tác. Có tối đa 4 lượt ở vòng commit khi tranh chấp. | E304, E305, E308, E311 |
| `batch.pipeline --cutoff` hoặc lịch đến hạn | Với T có múi giờ, đọc ngữ cảnh [T−96h,T), chỉ xuất [T−72h,T). Sắp manifest, dựng envelope, ingest nhóm tối đa 256 vào DuckDB tạm (1 thread, memory_limit 768 MB), chọn một raw mỗi khóa → phân loại và làm giàu → L1 riêng tập tai nạn → left join 1:1 theo khóa → bỏ ngày ngữ cảnh → trích xuất → lập đề xuất L2 lùi 72 giờ → xuất Silver ngày → commit Gold. | Một thao tác cho cả cửa sổ, có thể gồm nhiều ngày Silver. Dòng bị quarantine trong journal làm dừng cửa sổ. Giới hạn DuckDB chỉ áp dụng cho staging. Polars và danh sách Python vẫn giữ dữ liệu trong tiến trình. | E306, E308–E311 |
| `batch.schedule --backfill START END` hoặc bù tin trễ | Đi từng ngày UTC D trong [START,END), xử lý D cùng ngữ cảnh D−1, băm thêm phụ thuộc D−3,D−2 cho chế độ revisit. Tick tìm catalog `unchecked` cũ hơn cửa sổ, đưa ngày đó và tối đa ba ngày kế tiếp còn nằm trước cửa sổ vào pending_days rồi bù trước. | Backfill thủ công độc lập đồng hồ daily. Lịch lưu các ngày chờ để tiếp tục sau lỗi. Sau commit, maintain_day cố compact Silver, ghi log nếu lỗi và giữ bản gốc. Cơ chế tìm ngày cũ này dựa vào catalog, chưa bao phủ mọi thay đổi HDFS lịch sử ngoài luồng. | E307 |
| `scripts/backfill/history_runner.py`, chạy riêng | Parquet ngày và inventory → kiểm khóa duy nhất, ngày UTC, số dòng, manifest → ghi Bronze history-v4 → backfill tắt enrich → đối chiếu Silver, outbox, catalog, extracted, articles, links, events và Analytics. Lộ trình pilot ngày mới nhất rồi mở rộng 7/30/90/180/toàn bộ ngày có dữ liệu, xét lại ngày phụ thuộc. | Pilot phát lại, kiểm revision và chờ tệp dashboard.ok đúng revision. Lưu tiến độ từng nhiệm vụ. Đây là các cổng kiểm tra trong code, mức hoàn tất phải dựa vào log của lần chạy. | E312 |
| Nhập Parquet qua relay, tùy chọn | `--import-parquet` đọc shard bằng Polars, chia ngày đăng UTC hoặc unknown-date, ghi Bronze theo tên tệp và digest rồi đi vào vòng relay. | Các shard dạng này có thể vào queue. Phân vùng unknown-date cần kiểm tra riêng vì batch quét theo ngày lịch. | E301, E306 |
| Công cụ dựng lại cục bộ | `batch.run.run_batch` khóa writer, băm Parquet Silver trước và sau đọc, loại khóa lặp, tạo mô hình trên tập đầu vào, dựng canonical.duckdb tạm, kiểm số bài đã gán và chờ duyệt, checkpoint, đóng rồi thay tệp. | Đường xuất DuckDB riêng. Compose hiện gọi batch.pipeline và batch.schedule. Tương tự, ArticleProcessor trong streaming.pipeline là lớp riêng, worker dùng lại clean_article qua State. | E313, E305 |

**Phân chia công việc và xung đột.** Worker gom các khóa và ID khác nhau vào một đợt, dừng trước khóa lặp để phiên bản sau thấy đúng tiền nhiệm. ThreadPoolExecutor cho phép 1–4 luồng, mặc định 1, khóa cache theo nhóm nguồn và ghi chung các dòng cùng phân vùng giờ. Commit từng bài theo thứ tự trong đợt. Khi thay bài đã vào matching, snapshot có thể tải toàn bộ bốn collection nghiệp vụ để xử lý đổi bài neo. Với khóa mới, chỉ lấy nhóm ứng viên, kiểm đủ bài thành viên và neo. Bài ngoài phạm vi chưa liên kết có thể bỏ qua L2 [E304, E311]. **Suy luận** — nguồn đơn, HTTP đồng bộ, đường ghi tuần tự và chi phí tải snapshot khi sửa bài là các điểm cần đo trước khi kết luận về mở rộng ngang.

Batch đóng băng danh sách manifest cho lượt lịch. ID thao tác bao gồm `phase7-batch-v4`, cửa sổ, phụ thuộc, chế độ revisit/enrich, phiên bản và danh sách đường dẫn cùng SHA. Gặp ID đã ghi thì dùng lại revision. Khi Gold thay đổi lúc commit, publish_partition tính lại đề xuất trên snapshot mới, tối đa 12 lượt, nghỉ tăng từ 0,25 đến 4 giây. Nếu fingerprint đầu vào bị thay sau mốc đọc thì validate_inputs yêu cầu quét lại. Silver có thể đã tồn tại trước khi Gold chấp nhận, nên cần nối với biên nhận khi đếm đầu ra [E306, E307].

### Từ nhận dạng bài đến tổng hợp vụ

1. **Cùng bài qua nhiều lần lấy** [E305]. Chuẩn hóa URL HTTP(S), hạ chữ scheme và host, bỏ fragment và tham số theo dõi cấu hình, giữ thứ tự và tham số nghiệp vụ lặp. Khóa bài là SHA-256 của nguồn, ký tự xuống dòng và URL chuẩn. Làm sạch tiêu đề và mô tả, ưu tiên đoạn p của VietnamPlus, kiểm ngày, tra ngôn ngữ theo nguồn. Băm sáu trường source, title, description, content, link, pub_date để phát hiện sửa đổi. Thứ tự quan sát ưu tiên crawled_at, collected_at, system_created_at rồi dấu thời gian trong đường dẫn nếu có. Khi xác định được bản cũ, chỉ cho phép bổ sung thân còn thiếu. Bản mới thiếu thân vẫn có thể kế thừa thân cũ. Thiếu thời gian thu thập gây hạn chế khi nhận diện bản cũ.
2. **Phạm vi và trích xuất** [E308]. Luật Việt/Anh dùng tiêu đề, mô tả, thân và ngữ cảnh va chạm, phương tiện, phủ định, thống kê, tin pháp lý hoặc ngoài đường bộ để ra accident, not_accident hoặc uncertain cùng lý do, phiên bản và trích dẫn. Nhãn duyệt cũ chỉ ghi đè khi khớp khóa và fingerprint. Với enrich, bài accident/uncertain thiếu thân có thể tra cache Parquet theo URL, lấy HTML, đọc JSON có cấu trúc hoặc nội dung trang, lưu trạng thái rồi phân loại lại nếu chưa được ghi đè. Video thiếu thân có thể thành skipped_video. Chỉ dòng accident đi qua trích xuất trong hàm dùng chung, các dòng khác nhận null hoặc danh sách rỗng. Luật Việt đối chiếu tiêu đề, lead và đoạn thân, có bước bổ sung địa điểm VnExpress. Luật Anh tách câu, nhận thương vong, hiện trường, địa lý, phương tiện và loại va chạm, loại ngữ cảnh xe cứu hộ chỉ đến hỗ trợ. Bài nhiều vụ có cờ duyệt, có thể bỏ giá trị không thể gán cho một vụ. Kết quả có evidence_json. Cache batch yêu cầu đúng processing_version và input_fingerprint. Bản thân version băm tập mã, cấu hình và tệp nhãn nếu có, chưa định danh toàn bộ môi trường hay nội dung web thay đổi.
3. **L1, phát hiện bản sao giữa các bài** [E309]. Trong batch, sắp theo thời điểm đăng, nguồn, khóa rồi so với bài chuẩn trước đó trong 24 giờ kể cả biên. Gom ứng viên theo chữ ký số và phủ định, kiểm độ đầy đủ, ngôn ngữ, tiêu đề, địa danh và thông tin bổ sung. TF-IDF ký tự char_wb 3–5, TF dưới tuyến tính, lấy nhỏ hơn giữa cosine toàn văn và cosine tiêu đề kèm mô tả. Cần điểm ≥0,85 và bằng chứng thương vong trùng. Chỉ xác nhận duplicate nếu cả khóa nội dung mô tả và thân trùng. Trường hợp tương tự còn nghi ngờ giữ candidate, vẫn đi tiếp. Trên 75.000 dòng truyền vào history_duplicates, fit từng ngày UTC cộng 24 giờ trước. Nếu neo biên đã bị xác định là bản sao thì giữ dòng dưới dạng candidate. Chia ngày có thể đổi trọng số IDF. L1 gắn nhãn trên Silver, bản sao accident vẫn có thể nằm trong extracted.
4. **L2, nhiều bài độc lập kể cùng vụ** [E310, E311]. Chỉ nhận accident chưa bị xác nhận trùng. Nạp snapshot MongoDB vào DuckDB tạm, xử lý theo published_at rồi article_key. Xét anchor_published_at trong khoảng từ thời điểm đăng trừ bán kính đến chính thời điểm đăng, cùng province theo phép so sánh chấp nhận hai null, sau đó kiểm khóa giao nhau như tỉnh Việt Nam, quốc gia kèm vùng/thành phố, hoặc định danh kèm hiện trường. Bán kính 4/72 giờ được truyền cho cả radius_hours và followup_radius_hours, thay các mặc định chung 48/168 giờ. Bài có lỗi bằng chứng đầu vào đi duyệt. Khi loại bài neo, xét lại các thành viên còn lại. Sau ghép, kiểm mỗi bài thuộc một liên kết hoặc lượt duyệt chờ và không có liên kết mồ côi trước khi trả chênh lệch upsert/delete.
5. **Điểm và vai trò mô hình** [E310]. TextModel fit TF-IDF char_wb 3–5 trên văn bản ứng viên và bài đến khi có ứng viên. Mặc định FastEmbed nạp `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`, chia đoạn tối đa 120 token, nhúng theo lô 16, lấy trung bình có trọng số số token rồi chuẩn hóa L2. Có cache vector theo mô hình, đường dẫn và văn bản. Khi bật mô hình và thiếu dependency, mã ném lỗi. Đây là suy diễn từ mô hình có sẵn. Khi có đủ hai điểm, text = 0,65 × semantic + 0,35 × lexical, còn lại dùng lexical. Điểm cặp là tổng có trọng số chia tổng trọng số khả dụng của văn bản 0,35, địa điểm 0,20, định danh 0,25, Jaccard phương tiện 0,10 và thời gian 0,10. Thời gian bằng 1 khi cùng ngày sự cố hoặc giảm tuyến tính theo độ lệch giờ trong bán kính. Chọn cặp đủ bằng chứng tốt nhất, xét xung đột trên toàn nhóm và kiểm tương thích bài neo. Cần độ phủ ≥0,70 cùng hỗ trợ định danh hoặc gần trùng. Để matched còn cần điểm ≥0,75, cách đối thủ ≥0,10 và text ≥0,60 với gần trùng hoặc ≥0,25 với bằng chứng định danh. Ứng viên hợp lệ chưa đạt nhưng có điểm ≥0,60 hoặc chung nơi/định danh có thể vào needs_review. Không có ứng viên và không vướng lỗi thì new_event. Đây là các ngưỡng quyết định, chưa phải độ chính xác.
6. **Tổng hợp và xử lý bất đồng** [E311]. Chọn từng trường theo thời điểm cập nhật trường rồi thời điểm đăng, ưu tiên quốc gia có căn cứ hơn mặc định từ nguồn xuất bản. Nếu nhóm mới nhất bất đồng hoặc bị cờ xung đột thì trả giá trị thiếu và lý do, với tỉnh có cơ chế dự phòng. Quận và phường chỉ lấy từ bài phù hợp tỉnh. Hợp tập phương tiện, lấy ngày đăng đầu và cuối. Thương vong chọn theo trường, tránh cộng lặp số người ở nhiều báo. Lưu bằng chứng và dấu selected để tra ngược.

### Danh mục minh chứng xử lý

| Mã | Nội dung | Loại | Đường dẫn và vị trí | Kết quả | Giới hạn |
|---|---|---|---|---|---|
| E301 | Tiếp nhận và phát | Python | `streaming/relay.py` connect_broker, envelope, relay_once, import_parquet, main | Confirm theo message, receipt theo shard, tách history-v4 | Chưa đo độ trễ quét |
| E302 | Nguồn và checkpoint | Java | `infrastructure/flink/src/main/java/org/newsplatform/Phase7Stream.java` RabbitSource, publicationState, isLate, main | ACK gắn checkpoint, ngưỡng và chiến lược khởi động lại | Không có cam kết giao dịch chung với HTTP |
| E303 | Hai tuyến Flink | Java, YAML | Cùng tệp E302, GoldSink, OrderedBuffer, OrderedDispatch, addBatches, addLegacy. `docker-compose.yml` dòng 8–12 | Đường đơn mặc định, gom lô tùy chọn | Biến môi trường có thể ghi đè |
| E304 | Xử lý HTTP | Python | `streaming/worker.py` decode, frames, StreamProcessor, quarantine, serve | Xác minh ID, chuẩn bị song song có giới hạn, ghi theo đợt và cách ly | Cần đo riêng từng chế độ |
| E305 | Danh tính và quan sát | Python, SQL | `streaming/message.py` normalize_article, `preprocessing/utils.py` dòng 140–170, `streaming/pipeline.py` clean_article, `common/state.py` signature, observed_at, ingest | Khóa theo nguồn và URL, so thời gian lấy và nội dung | URL khác có thể chỉ cùng một tin |
| E306 | Đối soát | Python, SQL | `batch/pipeline.py` process_window, BatchWindow, publish_partition, validate_inputs, cached_features, reconcile_window, run_window | Thứ tự L1 sau phân loại, thu hẹp đầu ra, L2 và chốt revision | Cần kiểm soát chi phí snapshot |
| E307 | Lịch và bù | Python | `batch/schedule.py` FrozenBronze, tick, backfill, maintain, main. `common/config.py` BATCH_SECONDS | Ngày UTC, fingerprint, pending_days, chạy lại | Chưa xác nhận tiến độ lịch trên máy |
| E308 | Lọc, làm giàu, trích xuất | Python | `common/processing.py` version, review_annotations, classify_rows, extract_rows. `classification/classifier.py` classify_article, `classification/body_fetch.py` enrich_candidate_bodies. `extraction/accident.py` extract_frame, `extraction/english.py` extract_english | Nhãn, bằng chứng, trạng thái lấy thân và xử lý song ngữ | Phụ thuộc chất lượng trang và luật |
| E309 | Bản sao | Python | `config/filters.py` dòng 14–15, `preprocessing/content_dedup.py` detect_duplicate_articles, `preprocessing/history_dedup.py` history_duplicates | Cosine hai góc nhìn và điều kiện xác nhận | IDF phụ thuộc tập fit |
| E310 | Chọn ứng viên và điểm | Python, SQL | `config/events.py` MatchConfig, `matching/repository.py` find_candidates, `matching/location.py` location_keys, `matching/adapter.py` prepare_article, `matching/similarity.py` TextModel, `matching/matching.py` _pair_score, decide_match, `matching/service.py` decide | Ghép theo bằng chứng có ngưỡng và quyền loại do xung đột | Chưa suy ra precision/recall |
| E311 | Thay đổi vụ | Python, SQL | `database/scoped.py` stream_snapshot, `matching/kernel.py` propose_gold, _diff, `common/gold.py` apply_gold, match, `matching/aggregation.py` aggregate_members | Giới hạn snapshot theo ca, xét lại neo, chọn trường có bằng chứng | Trường chọn vẫn phụ thuộc dữ liệu báo |
| E312 | Nạp lịch sử | Python | `scripts/backfill/history_runner.py` plan, publish, confirm, check_api, execute | Đối chiếu khóa và revision, kiểm phát lại pilot | Mã kiểm tra chưa chứng minh mọi ngày đã qua |
| E313 | Nhánh chạy riêng và ca hồi quy | Python, YAML | `batch/run.py` run_batch, `docker-compose.yml` lệnh schedule và batch, `tests/integration/test_stream.py`, `test_batch.py`, `test_schedule.py` cùng thư mục | Phân biệt rebuild với batch hiện hành. Có ca replay, stale capture, xung đột và bù sau lỗi | Một số ca dùng bộ nhớ giả lập, chưa xác nhận kết quả chạy qua việc đọc test |

## Thiết kế lưu trữ và cách truy nguyên kết quả

**Đã triển khai [E201–E214].** Đơn vị nhỏ nhất trong Bronze là một lần quan sát bài ở một lượt lấy tin. Silver chứa các phiên bản xử lý theo từng nhánh. Gold trực tuyến giữ trạng thái hiện hành của bài, quyết định ghép và vụ, kèm nhật ký thay đổi. Bởi vậy đếm dòng ORC, đếm URL chuẩn hóa, đếm bài tai nạn và đếm vụ trả lời bốn câu hỏi khác nhau. Bằng chứng trực tiếp của một số lần chạy được khoanh riêng ở [E215–E217]. Các đường dẫn mã ngắn trong mục này tính từ `src/news_platform/`.

### Bảng kiến trúc lưu trữ

| Kho và tổ chức | Ghi và cập nhật | Đọc và vòng đời | Căn cứ |
|---|---|---|---|
| HDFS qua WebHDFS, mặc định Compose `/a2`, trực tiếp lớp Python mặc định `/phase7` | Một NameNode, ba DataNode trong Compose. Client gửi CREATE với replication mặc định 2, cấu hình HDFS cũng đặt 2. Metadata và dữ liệu nằm trên volume riêng theo dịch vụ. | NameNode nhận yêu cầu HTTP, client chỉ theo chuyển hướng 307 tới DataNode được phép. Khi phù hợp, OPEN hoặc CREATE chưa mở được kết nối có thể thử lại loại DataNode lỗi. | E201, E202 |
| `bronze/YYYY-MM-DD` hoặc `bronze/unknown-date` | Collector lọc trùng link trong một nguồn/lượt, thêm nguồn và thời điểm crawl. Thư mục theo ngày đăng UTC, observation dạng `rss/<nguồn>/<thời điểm lấy>`. | Relay duyệt manifest, bỏ qua observation tiền tố `history-v4/`. Batch duyệt phân vùng có ngày. Tin thiếu ngày có thể vào Bronze nhưng không vào cửa sổ batch theo ngày, worker có thể loại khi chuẩn hóa. | E202, E204–E207 |
| `silver/stream/YYYY-MM-DD/HH` | Các bài có thay đổi được gom theo giờ đăng UTC trong một đợt chuẩn bị. Observation là digest JSON của nhóm có nguồn gốc. | Dùng tra lại theo manifest và khóa bài, tái sử dụng đặc trưng có kiểm tra phiên bản và dấu vân tay. | E206, E207 |
| `silver/batch/YYYY-MM-DD` | Sau phân loại, xét trùng và trích xuất, chia theo ngày đăng, dùng operation của batch làm observation. Cùng ngày có thể có nhiều bản. | Dùng đối chiếu, truy ngược từ revision. Cửa sổ batch mới đọc Bronze, có thể dùng lại đặc trưng, không đơn thuần nối tiếp mọi dòng Silver stream. | E207, E213 |
| `compact/silver/…` | Ghi thêm ORC và manifest ánh xạ nguồn, có digest vật lý và logic. | View phục vụ đọc gộp, duy trì trật tự và tham chiếu cũ. Các shard gốc vẫn chiếm chỗ. | E212 |
| MongoDB, mặc định Compose `phase7_gold` trên replica set `a2` | Worker và batch thay tài liệu theo khóa hoặc xóa theo tập khóa, tăng revision trong giao dịch. | Serving và truy vấn Mongo đọc dữ liệu nghiệp vụ. Outbox lưu biến động. Volume `mongo:/data/db`. Mặc định riêng của hàm `mongo()` khi thiếu biến môi trường là DB `a2phase7`, replica set `phase7`. | E201, E204, E208, E214 |
| DuckDB trong thư mục tạm | Worker chuẩn hóa bằng `state.duckdb`, batch dùng `articles.duckdb`, kernel tái tạo `match.duckdb` từ snapshot. | Đóng và dọn theo phạm vi tác vụ. Trong luồng này, các DB tạm chỉ phục vụ chuẩn hóa, đối soát và tính sai khác. | E205–E210 |
| HDFS phụ trợ | `flink/checkpoints` cho Flink. `quarantine/<digest>.json` chứa byte gốc bị lỗi, đuôi tệp không bảo đảm JSON hợp lệ. | Checkpoint dùng cho trạng thái job. Thông báo lỗi chỉ mang ID, đường dẫn và lý do. | E201, E206, E217 |
| HDFS `gold/snapshots/<revision>/<collection>` và `backups/gold/v1/<revision>` | Tiện ích xuất bản sao BSON theo revision, tách mảnh, đặt vào ORC, công bố descriptor sau cùng. | Đọc để xác minh trong DB tạm, có chỉ mục thành viên Silver độc lập. Chưa xác nhận lịch sao lưu đang bật. | E213 |

**Giao thức công bố [E202, E203].** Mỗi cặp tệp v2 có tên gốc là SHA-256 của chuỗi `v2:` ghép với observation trong đúng tầng và phân vùng. Đó là khóa lần xuất bản. Một checksum khác kiểm tra byte ORC. Tệp được CREATE dưới tên `.staging-<uuid>`, cấm ghi đè, sau đó RENAME và cố dọn tệp tạm. Cùng khóa đã có cùng byte được chấp nhận, khác byte bị từ chối. Xuất ORC trước, xuất manifest JSON sau. Reader duyệt manifest, đối chiếu vị trí, phiên bản, codec, checksum và số dòng. V1 còn được đọc qua cột `row_json`. V2 đòi schema đúng, nén Snappy và shard có dữ liệu. Hỏng giữa hai lần công bố có thể để lại ORC chưa được tham chiếu. Hỏng sau Silver nhưng trước commit Mongo có thể để lại Silver ngoài revision được chấp nhận. Đây là suy luận từ thứ tự ghi, cần đối chiếu với outbox khi phục dựng trạng thái.

### Từ điển dữ liệu theo tầng

Kiểu dưới đây là hợp đồng cột v2 hoặc kiểu logic của đối tượng trước khi ghi, tùy dòng. Cột ORC được khai báo có thể trống. V2 giữ toàn bộ đối tượng Bronze đã nhận dưới dạng JSON, gồm cả các khóa riêng của nguồn. Đây là bản ghi sau bước đọc RSS, không bảo đảm phục hồi nguyên văn XML hoặc HTML. Các lớp khác lưu trường mở rộng, null tường minh và giá trị lệch kiểu vào `extras_json`. Khi giải mã, khóa vắng tiếp tục vắng. Riêng thời gian, cột timestamp phục vụ truy vấn, chuỗi mới là đầu vào phục dựng [E203, E204].

| Tập dữ liệu | Trường | Kiểu | Ý nghĩa và cách đọc |
|---|---|---|---|
| Manifest | `schema_version, rows` · `layer, observation, path, sha256, format` | số nguyên · chuỗi | Phiên bản, số dòng, tầng, lần xuất, vị trí ORC, digest, định dạng `orc+snappy`. |
| ORC chung | `_schema_version, _layer, published_at, published_text` | int16, chuỗi, timestamp(ns, UTC), chuỗi | Dấu schema và tầng. Thử parse `published_at` rồi `pub_date`, giới hạn năm 1678–2261 cho timestamp. `published_text` giữ chuỗi `published_at` nếu có. |
| Bài | `article_key, source, language, link, normalized_url, feed_url` | chuỗi | Khóa logic, nguồn, ngôn ngữ, URL bài, URL chuẩn, địa chỉ feed nếu có. Khóa có thể chỉ được tạo sau Bronze. |
| Bài | `title, description, content, pub_date, system_created_at` | chuỗi ORC | Tiêu đề, mô tả, thân nếu có, ngày đăng từ nguồn và thời điểm tạo bản ghi. `crawled_at` bổ sung trong payload chỉ thời điểm lấy. |
| Bronze | `raw_payload`, `meta_title, meta_description, meta_link`, các `meta_*`, `guid, author, category, dc_creator, updated, atom_link` | JSON dạng chuỗi, các giá trị RSS thường là chuỗi tùy nguồn | Đối tượng gốc và metadata kênh, định danh, tác giả, chuyên mục, cập nhật và liên kết Atom. Các lớp Pydantic cho từng báo có tập khóa khác nhau. |
| Thông điệp v2 | `schema_version, article, article_key, bronze_reference, bronze_sha256, message_id` | số nguyên, đối tượng, bốn chuỗi | Bài, định danh URL, vị trí manifest kèm ordinal bắt đầu từ 0, checksum shard và định danh giao nhận. |
| Silver | `processing_version, input_fingerprint, bronze_reference, message_id` | chuỗi | Phiên bản xử lý, dấu nội dung chuẩn hóa, dấu vết trực tuyến. Các tham chiếu không bắt buộc xuất hiện ở batch. |
| Silver | `body_fetch_status, body_fetch_url, accident_label, filter_reason, filter_version, filter_evidence, review_override_applied` | trạng thái/URL/nhãn/lý do/phiên bản/bằng chứng dạng văn bản theo dữ liệu, cờ bool | Theo dõi làm giàu và quyết định lọc, kể cả ghi đè do rà soát. Một số trường nằm ở phần mở rộng. |
| Silver | `is_duplicate, duplicate_status, duplicate_of_article_key, duplicate_algorithm, duplicate_similarity` | bool, ba chuỗi, float64 | Có trùng, trạng thái, bài gốc, thuật toán, điểm. `duplicate_candidate_of_article_key, duplicate_candidate_similarity` là ứng viên và điểm ứng viên, tách khỏi liên kết xác nhận. |
| Silver | `country, region, province, district, city, ward, road, location_text, location, publisher_country, country_method` | chuỗi | Quốc gia, vùng, tỉnh, huyện, thành phố, phường/xã, đường, mô tả và bí danh, nước của báo, cách suy ra nước. `publisher_default` là suy đoán. |
| Silver | `incident_date, incident_time_text, extraction_version, evidence_json, extraction_evidence` | chuỗi | Ngày và diễn đạt thời gian xảy ra, phiên bản, bằng chứng JSON và bản sao cùng nội dung. |
| Silver | `fatalities, injuries` · `vehicles, incident_types, review_reasons` | int64 có thể thiếu · list<string> | Người chết, bị thương theo bài, phương tiện, loại vụ, lý do rà soát. Thiếu số lượng khác với 0. |
| Silver/Gold ORC | `extras_json` · `late_arrival` | chuỗi JSON · bool | Phần mở rộng và cờ đến muộn. Worker gán cờ trên catalog lúc commit sau khi xuất Silver. |
| Bản sao Gold | `_id, collection, event_id, anchor_article_key, decision, status, raw_fingerprint, silver_manifest, feature_manifest, operation_id, committed_at` | chuỗi ORC | Định danh, loại bản ghi, tham chiếu và metadata chiếu để đọc. BSON gốc được giữ qua `bson_base64, bson_sha256, part, parts` (hai chuỗi, hai số nguyên). |
| Bản sao Gold | `revision, article_count, total_fatalities, total_injuries` | int64 | Phiên bản và số liệu vụ nếu có. Một tài liệu có thể trải nhiều hàng do chia mảnh. |

Căn cứ từ điển [E202–E207, E211, E213]. Một số tên cột chỉ tồn tại ở mức logic. Ví dụ `url` lấy từ `normalized_url`, `location` lấy từ `location_text`. Khi truy vấn trực tiếp ORC cần kiểm tra cả phần mở rộng và tham chiếu đúng phiên bản.

### Schema và quan hệ nghiệp vụ

Các collection nghiệp vụ dưới đây được đối chiếu giữa mã ghi, DDL của kernel và danh sách trường Serving [E204, E206–E211, E214].

| Collection hoặc bảng | Định danh và quan hệ | Trường và phép biến đổi |
|---|---|---|
| `catalog` | `_id = article_key`, một phiên bản hiện hành mỗi bài | Các đặc trưng nêu trên, `raw_observation` đối tượng chuẩn hóa, `raw_fingerprint`, `bronze_reference`, `silver_manifest`, `feature_manifest` dạng chuỗi nếu có, cờ muộn và `revision` số nguyên lần sửa cuối. |
| `extracted` | `_id = article_key`, tối đa một dòng hiện hành | Dòng kết quả có nhãn accident, có thể gồm cả bài bị đánh trùng. Nếu đổi nhãn, writer xóa bản cũ khi đã có. |
| `articles` | `_id = article_key` | Ứng viên ghép vụ sau lọc trùng. Nguồn, URL, tiêu đề, mô tả, ngày đăng, địa lý, thương vong, `vehicles, flags, extraction_payload, field_timestamps` chứa dữ liệu JSON, dấu đầu vào tính trên dòng đưa vào matching. |
| `events` | `_id = event_id`, UUID v5 theo namespace và khóa bài neo khi tạo mới | `anchor_article_key`, thời điểm đăng bài neo, đăng đầu/cuối, địa lý, `location_full`, `vehicles_involved`, `article_count`, tổng chết/bị thương, `aggregation_evidence, review_reasons, aggregation_version`, ngày tạo/sửa. `languages` là chuỗi ghép các ngôn ngữ phân biệt. `time_occurred` có trong DDL nhưng chưa thấy được điền trong `refresh_event`. |
| `links` | `_id = article_key` → `event_id`, nhiều bài thuộc một vụ, mỗi bài tối đa một liên kết hiện hành | `decision` là new_event hoặc matched, `match_score` double trong [0,1] nếu có, `score_details` JSON, phiên bản, dấu cấu hình/mô hình và `assigned_at`. |
| `reviews` | Mongo dùng `_id = article_key`, DuckDB dùng PK `review_id` | Chỉ xuất pending trong diff. Lưu `source_reference, input_fingerprint, reasons, decision_details, input_payload, match_version, status, created_at`. Đây là rà soát ghép, tách khỏi nhãn uncertain ở bước lọc. |
| `head, revisions, revision_chunks` | `head._id=gold`, revision số nguyên, mảnh có ID chuỗi `<revision>:<số>` | Revision lưu `operation_id` duy nhất, `source` stream/batch, `committed_at` datetime, ánh xạ upserts/deletes, có thể có danh sách thay đổi thành viên before/after. BSON trên 8 MiB chia thành các mảnh tối đa 8 MiB, header giữ số mảnh và SHA-256. |
| `relay_receipts, quarantine_receipts, batch_schedule` | ID lần lượt là đường dẫn manifest, digest payload lỗi, `daily` | Relay lưu `sha256, published_at` sau khi phát hết manifest. Lỗi lưu `received_at`. Scheduler lưu `next` ISO, ánh xạ `hashes` theo ngày và danh sách `pending_days` cần bù. |

Các trường nghiệp vụ thời gian qua `portable` thành chuỗi ISO theo UTC cho datetime, ngày đơn thành chuỗi ngày. Thời gian điều khiển tạo trực tiếp bởi PyMongo có thể là BSON datetime. Các trường kiểu JSON từ DuckDB có thể là chuỗi JSON ở ranh giới Python. Quan hệ trên Mongo là quy ước của ứng dụng. DDL DuckDB gốc có khóa ngoại nhưng khi seed/apply, mã gỡ mệnh đề REFERENCES nhằm cho phép thay một nhóm liên kết. DDL vẫn đặt unique lên bài neo, kiểm tra số bài ít nhất một và thương vong không âm. Lược đồ gốc có migration nới ràng buộc tỉnh bắt buộc, bỏ index `event_province_time` để tránh vấn đề khi sửa bảng cha. Hai view `accident_event_summary` và `article_event_summary` lần lượt gom URL phân biệt và nối trái bài với quyết định [E208–E211].

| Bảng DuckDB phụ trợ | Khóa và nội dung | Phạm vi |
|---|---|---|
| `raw_articles` | PK article_key, payload JSON, fingerprint và bronze_reference chuỗi, first_seen/last_seen TIMESTAMPTZ | Giữ quan sát đã hợp nhất trong journal. |
| `kafka_messages` | PK (topic VARCHAR, partition_id INTEGER, offset_id BIGINT), khóa bài, status, error, raw_message, message_fingerprint | Các vị trí do mã adapter tự cấp. Worker dùng partition/offset 0 trong journal riêng, batch tăng offset cục bộ. Tên bảng kế thừa dễ gây nhầm với broker thực tế. |
| `processing_state, runtime_meta` | PK bài, published_at có index, mốc stream/batch, cờ dirty, late, duplicate, revisit, nguồn, nhãn và khóa bài trùng. Meta là khóa chuỗi → BIGINT. | Có trong DDL dùng chung, checkpoint lịch hiện tại đặt ở MongoDB. |
| `event_schema, event_runs, article_updates, article_revisions` | PK lần lượt version, run_id, article_key, revision_id. Lưu phiên bản schema, cấu hình/tóm tắt JSON và model fingerprint, thời điểm cập nhật theo trường, dấu cũ/mới và payload trước. | Bảng phụ trong DDL matching, không đồng nhất với lịch sử revision Mongo. Kernel dùng tên canonical qua repository, truyền field_timestamps về articles. |

### Bảng Data Lineage

| Nguồn → đích | Định danh và biến đổi | Mục đích, thành phần chịu trách nhiệm |
|---|---|---|
| RSS → Bronze | Giữ trường từng báo, loại link lặp trong lượt, thêm source/crawled_at, phân theo pub_date | `fetch_source, publish_source` tạo dữ liệu cho cả hai nhánh [E204]. |
| Bronze → hàng đợi | `article_key = SHA256(source + xuống dòng + normalized_url)`. `message_id` băm mảng JSON đường dẫn manifest, checksum và ordinal. Cùng bài có thể có nhiều message. | Relay tạo envelope. Worker kiểm tra danh tính, khóa và cấu trúc. Digest tham chiếu không tự chứng minh payload khớp từng byte của dòng gốc [E204–E206]. |
| Envelope/manifest → journal | Chuẩn hóa tiêu đề, mô tả, ngày và ngôn ngữ. Rút còn source/title/description/content/link/pub_date, khóa, URL chuẩn, ngôn ngữ và mốc quan sát. Băm sáu trường đầu để phát hiện thay đổi. | `State.ingest` ưu tiên lần bắt mới hơn khi biết cả hai mốc. HTML cũ có thể lấp thân còn thiếu. Bản mới thiếu thân có thể giữ thân trước, vì vậy một hàng có thể kết hợp nhiều lần lấy [E205]. |
| Journal → Silver stream | Nếu fingerprint bằng bản trước thì cập nhật quan sát mà không tính lại Silver. Bài thay đổi được lọc, làm giàu theo cấu hình, trích xuất, gắn unchecked và is_duplicate=false ban đầu. | Worker xuất provenance gồm bronze_reference và message_id trước commit. unchecked chưa kết luận tính duy nhất [E206]. |
| Bronze đóng băng → Silver batch | Đọc ngữ cảnh 24 giờ trước cửa sổ 72 giờ gia tăng, lọc, tính trùng trên nhóm accident, left join 1:1 theo khóa, bỏ phần ngữ cảnh rồi trích xuất. Chỉ dùng cache khớp phiên bản và fingerprint. | `run_window, process_window` tạo dữ liệu đã xét trùng cho đối soát. Mốc kết thúc loại trừ [E207]. |
| Silver logic → Gold | Ghi catalog, cập nhật extracted. Chọn accident không trùng vào matching, tạo bài, quyết định liên kết hoặc review. Thay bài neo có thể dẫn tới xét lại cả nhóm. | `apply_gold, propose_gold, _diff` tính cập nhật và xóa. Gold được tính từ frame đang xử lý, không đợi quét lại ORC vừa xuất [E206–E211]. |
| Bài thành viên → vụ | Chọn từng giá trị theo chứng cứ, mốc cập nhật trường rồi ngày đăng. Nước suy từ báo xếp sau chứng cứ trực tiếp. Xung đột đồng hạng có thể cho null và cờ review, tỉnh có fallback. Hợp phương tiện, lấy min/max ngày đăng. | `aggregate_members, refresh_event`. Tổng tử vong và bị thương của vụ dùng giá trị được chọn theo từng trường, tránh cộng chồng các bản tin [E210, E211]. |
| Revision → công bố/kiểm toán | Lưu thay đổi thành viên và ảnh hiện hành, cung cấp chi tiết và provenance, kiểm tra lại bằng phát lại outbox và đối chiếu digest. | `GoldStore.commit`, Serving, `storage.integrity.extract`, backup [E208, E213, E214]. |

**Cách lần ngược một kết quả.** Từ event_id tra links, lấy article_key rồi xem articles và catalog tại cùng revision quan tâm. Nếu cần lịch sử, phát lại upserts và deletes đến revision ấy. Với stream, tìm dòng theo khóa trong shard của silver_manifest và kiểm tra bronze_reference kèm ordinal. Với batch, nhận diện revision nguồn batch, lấy ngày đăng và operation_id để tìm manifest của batch. Catalog có thể giữ đường dẫn Silver stream cũ hoặc thiếu đường dẫn nếu chỉ đi qua batch. `feature_manifest` được gán từ tham chiếu stream đã lưu. Serving liệt kê `silver_ordinal` trong danh sách được trả nhưng chưa thấy writer hiện tại luôn gán trường này. Chỉ mục backup tự tính ordinal theo khóa và xác thực fingerprint [E206, E207, E213, E214].

**Đã kiểm chứng thực tế trong một mẫu [E216].** Lượt baseline01 ngày 28/12/2026 UTC cho 1.000 dòng fixture có 1.000 bản catalog, 20 extracted, 20 articles, 13 links, 7 reviews và 13 events. Đây là một ví dụ đối chiếu cấp tập hợp, trong đó 13 + 7 = 20. Artifact lưu digest theo trường, chưa đủ chuỗi bài gốc, shard, quyết định và ID vụ có thể ghép chắc chắn cho cùng một bản ghi thật. Không suy tỷ lệ toàn hệ thống từ mẫu này.

### Tính nhất quán, hiệu quả đọc và giới hạn phục hồi

- **Đã triển khai [E206–E209].** Đọc Mongo theo snapshot, ghi majority kèm journal. Trong giao dịch, kiểm tra operation_id đã có, so revision kỳ vọng với head, tăng head, thay hoặc xóa tài liệu và ghi outbox. Operation lặp cùng nguồn trả về revision cũ. Stream còn đối chiếu digest payload theo message_id, thử commit tối đa 4 vòng. Batch thử tối đa 12 lần khi xung đột commit, có backoff và kiểm tra thay đổi đầu vào sau watermark. Một revision toàn cục đơn giản hóa thứ tự công bố nhưng có thể tạo cạnh tranh giữa các writer. Đây là phân tích từ mã.
- **Đã triển khai [E208, E209].** Index duy nhất trên revisions.operation_id, index links.event_id, events theo (country, first_published_at), (first_published_at giảm, _id tăng), (province, anchor_published_at), catalog theo (is_duplicate, accident_label), articles theo (source, published_at). Bài mới có thể giới hạn ứng viên theo tỉnh và 4 giờ tính lùi từ ngày giờ đăng rồi nạp đủ thành viên. Sửa bài đã vào matching phải nạp lại bốn tập matching. Batch giới hạn catalog và extracted theo khóa đầu vào nhưng vẫn lấy toàn bộ bốn tập còn lại. Rủi ro tăng RAM và thời gian seed theo lịch sử là suy luận. Index được tạo không tự chứng minh truy vấn đã sử dụng index.
- **Đã triển khai [E212].** Scheduler gọi bảo trì sau đối soát và ghi lỗi riêng. Mặc định gom 8–128 shard, tối đa 2.048 dòng và 8 MiB JSON logic mỗi nhóm. Có reader đọc view, chưa xác nhận mọi truy vấn dùng nó. Dọn staging mặc định chỉ liệt kê tệp tạm đủ 86.400 giây, cần thực thi riêng khi dừng ghi. Chưa thấy TTL chung cho Bronze, Silver, Gold và outbox. Cần đo tăng trưởng cả tệp gốc, view, bản sao và nhật ký.
- **Đã triển khai [E213].** Snapshot ghim một phiên đọc Mongo, ghi tạm BSON của sáu tập nghiệp vụ cùng revisions, revision_chunks, batch_schedule, relay_receipts, quarantine_receipts và head. Chia BSON thành phần 512 KiB, kiểm checksum, ghép lại trong DB kiểm tra độc lập, so BSON, phát lại outbox và kiểm tra thành viên Silver. Hàm daily ghi mốc sau xác minh. Phạm vi này chưa bao trùm toàn bộ môi trường, dữ liệu mô phỏng hay bản sao vật lý của mọi shard Bronze/Silver.
- **Giới hạn [E201, E215, E217].** Có bằng chứng một block nằm trên hai DataNode. Một NameNode và replica set Mongo một thành viên vẫn phụ thuộc vào từng dịch vụ đó. Chưa có căn cứ bảo đảm sẵn sàng khi mất máy chủ, phân tán khác rack hoặc xếp worker theo vị trí block. Client đọc nội dung shard qua HTTP và giải mã trong tiến trình. Khôi phục job Flink, phục hồi Gold từ backup và khả năng chạy tiếp sau mất hạ tầng là ba phép kiểm tra riêng.

### Danh mục minh chứng lưu trữ

Đường dẫn trong bảng tính từ `src/news_platform/`, riêng `docker-compose.yml`, `infrastructure/` và `benchmarks/` tính từ gốc. Viết tắt P7 chỉ `benchmarks/phase_07_integration/reports/`.

| Mã | Nội dung | Loại | Đường dẫn và vị trí | Kết quả | Giới hạn |
|---|---|---|---|---|---|
| E201 | Bố trí kho | Cấu hình | `docker-compose.yml` x-app-env, namenode, datanode1–3, mongo, checkpoint URI · `infrastructure/hdfs/hdfs-site.xml` dfs.replication · `infrastructure/mongodb/init-mongo.js` rs.initiate | RF2, Mongo một thành viên, các volume | Mặc định có thể bị ghi đè |
| E202 | Công bố HDFS | Mã | `storage/medallion.py` WebHDFS, Medallion.publish/manifests/rows | Staging, rename, manifest, kiểm v1/v2 | Không có giao dịch chéo Mongo |
| E203 | Cột vật lý | Mã | `storage/orc_v2.py` schema, _physical, encode, decode | Snappy, cột kiểu hóa và JSON | Khai báo không bảo đảm độ phủ trường |
| E204 | Nguồn và relay | Mã | `config/schemas.py` RssBronzeBaseModel và lớp con · `ingestion/collector.py` fetch_source, publish_source · `streaming/relay.py` mongo, envelope, relay_once | Phân vùng theo ngày đăng, receipt theo manifest | Receipt chưa chứng minh Gold nhận |
| E205 | Định danh và journal | Mã, DDL | `preprocessing/utils.py` dedup_make_article_key · `streaming/message.py` normalize_article · `common/state.py` signature, State.ingest · `streaming/pipeline.py` clean_article | Chuẩn hóa, hợp nhất phiên bản | Thiếu mốc thu nhận có thể ảnh hưởng thứ tự |
| E206 | Lưu stream | Mã | `streaming/worker.py` normalize, features, StreamProcessor, quarantine | Silver theo giờ, catalog và cách ly | Chuẩn bị có thể đi trước commit |
| E207 | Lưu batch | Mã | `batch/pipeline.py` process_window, publish_partition, reconcile_window, run_window · `batch/schedule.py` FrozenBronze, tick | Cửa sổ, cache, journal tạm, xuất theo ngày | Ngày không xác định nằm ngoài vòng quét lịch |
| E208 | Giao dịch và chỉ mục | Mã | `database/gold.py` GoldStore, write_outbox, read_outbox | Head, revision, thay đổi thành viên, mảnh BSON | Majority phụ thuộc số thành viên |
| E209 | Giới hạn snapshot | Mã | `database/scoped.py` stream_snapshot, _candidates · `matching/kernel.py` _seed, _diff, portable, _enrich | Chọn tập đọc, nạp DuckDB, tính diff | Có đường nạp toàn bộ |
| E210 | Quan hệ và cập nhật | DDL, mã | `matching/repository.py` DDL, initialize, save_assignment, refresh_event · `common/gold.py` apply_gold · `batch/repository.py` TABLES | Khóa, neo, phép thay nhóm, view | FK gốc bị gỡ ở kernel |
| E211 | Nghĩa đặc trưng | Mã | `config/extractors.py` EXTRACT_SCHEMA · `common/processing.py` OUTPUT · `preprocessing/content_dedup.py` RESULT_COLUMNS · `matching/adapter.py` prepare_article · `matching/aggregation.py` aggregate_members | Kiểu, dấu đầu vào và quy tắc chọn mỗi trường | Không xác minh đúng sai thực địa |
| E212 | Gom shard | Mã | `storage/compact.py` compact_partition, read_partition, sweep_staging · `batch/schedule.py` maintain | Bản đọc gộp và dọn tạm riêng | Duy trì tệp gốc |
| E213 | Sao lưu | Mã | `storage/backup.py` COLLECTIONS, _record_refs, _silver_index, export_snapshot, verify_restore, daily · `storage/integrity.py` extract | Phục dựng BSON và đối chiếu lịch sử | Chưa xác nhận lịch chạy thật |
| E214 | Trường công bố | Mã | `serving/api.py` EVENT, ARTICLE, LINK, CATALOG, REVIEW, PROVENANCE | Danh sách trường API được phép trả | Không bảo đảm giá trị có mặt |
| E215 | Vị trí block | Artifact | `P7/phase77/rf2_probe.json` BlockLocations | Một block dài 7 byte, hai host datanode2 và datanode1, DISK, corrupt=false | Tệp không ghi giờ đo, một probe |
| E216 | Đối chiếu phiên bản | Artifact | `P7/phase77/baseline01/run.json` started_at, profile.commit và `oracle.json` counts, sources, outbox_replay | 28/12/2026 UTC, commit 5ea0e33, 1.000 revision stream, replay verified | Một fixture workload B, khác HEAD khảo sát |
| E217 | Phục hồi Flink | Artifact | `P7/restore.json` restored_checkpoint, next_checkpoint, state_bytes | 28/12/2026 UTC, từ chk-553 sang chk-554, state_bytes bằng 0 | Không kiểm tra tải trạng thái lớn hoặc restore Mongo |

## Hồ sơ thực nghiệm và kiểm chứng số liệu

**Phạm vi kết luận.** Những số liệu gắn với CSV, JSON, log là **đã kiểm chứng thực tế** trong đúng kịch bản lưu lại. Các dòng ghi “mô tả” chỉ có biên bản được đọc. Đã đọc lại dữ liệu tổng hợp và đếm lượt trong các CSV, không phát lại tải. Ngày tháng dưới đây thuộc năm 2026. Khi thiếu giờ hoặc ngày chạy, dùng tên phiên, không lấy thời gian sửa file làm ngày đo. Dấu “—” chỉ ô không áp dụng hoặc không có số hợp lệ. Bảng dùng dấu phẩy thập phân. P95 là phân vị thứ 95. Mốc bắt đầu, kết thúc và mẫu số thay đổi theo phép đo.

### Các mốc có thể bị nhầm khi so sánh

| Mốc, trạng thái | Dữ liệu, phương pháp và kết quả | Giới hạn |
|---|---|---|
| 09/11, nhật ký local E401 | Hai mục PASS, mỗi mục ghi 111 test đạt, 4 bài đầu vào ghép thành 3 vụ và 1 chờ, mục đầu có 160 bài Silver, mục sau thử 48 giờ | Cả hai ghi LIMITED, không cộng số test |
| 17/11, mô tả E402 | So bộ lọc trên 20.745 bài, phân lớp tai nạn/chờ/ngoài phạm vi từ 325/79/20.341 thành 318/33/20.394. Có 422 nhãn rà soát chọn có chủ đích. Lần rà soát rộng có agent và nhiều bài chỉ đọc tiêu đề. Trên 357 bài khác về phạm vi đánh giá (322 tai nạn và 35 chưa rõ), số bài có trường tỉnh tăng 192→225, xã 70→155, huyện 0→6, tử vong 101→113, bị thương 59→80, phương tiện 314→335, dạng va chạm 246→295 | Độ phủ trường có thể tăng ngay khi trích sai. Không lấy đây làm precision, recall hay F1 |
| 17–18/11, mô tả E403 | A2 cũ qua Kafka, 22.480 dòng lịch sử + 410 mới → 22.890 message → 21.049 URL → 21.037 sau loại 12 trùng nội dung → 341 tai nạn, 35 chờ, 20.661 ngoài phạm vi. Batch có 173 vụ | Snapshot khi chuyển đổi, khác luồng sau refactor |
| 23/12, mô tả local E404 | Chuỗi P0–P8 cũ có đối chứng 238.106 bản ghi, P1 có 10/10 lượt toàn lịch sử, P5 đối chiếu 16.800 truy vấn W6, P6 đạt 30/30 lượt nhưng cả ba mô hình vượt mục tiêu 60 giây khi nạp lịch sử. P7 chỉ đạt tiến độ 27/40, thử Polars/Spark × Kafka/Redis × giới hạn 16/512. P8 chưa chạy | Báo cáo local còn đề nghị giữ Kafka, Parquet cục bộ và DuckDB. Khác bộ Phase 0–7 bên dưới. Liên kết kết quả cũ không đủ tái lập |
| 26/12, mô tả E403 | Baseline A2 dùng Kafka một partition, Bronze Parquet, journal DuckDB, Streaming 4 giờ và Batch 72 giờ | Dùng làm mốc xác định thay đổi công nghệ |

### Thực nghiệm lựa chọn thành phần và bảng kiểm chứng số liệu

| Chỉ tiêu, mã nguồn đo | Phạm vi và cách đo | Giá trị, đơn vị | Diễn giải |
|---|---|---|---|
| Phase 1, khảo sát E405 | 10 cấu hình × 2 lượt, Windows 16 CPU logic, RAM khoảng 16,87 GB, Docker Linux, mỗi node 1 CPU/640 MiB. 13.940 dòng lịch sử và 3.211 mới. Parquet Snappy theo đợt, lần lượt Local, 1 DN RF1, 3 DN RF1/RF2/RF3 | Đọc hết 30,50 / 23,55 / 21,81 / 25,71 / 12,72 MB/s. Ghi thêm 6,21 / 4,01 / 2,07 / 4,34 / 3,64 MB/s. Dung lượng 26,06 / 26,06 / 26,06 / 52,12 / 78,18 MB | Trung bình tỷ số từng lượt, client tuần tự. Với 3 DN RF2/RF3, nhận qua mạng 52,89/79,31 MB và RAM cuối lượt 890/932 MB. Tăng DN thay đổi tổng hạn mức |
| Định dạng và bố cục E405 | Local cùng dữ liệu, JSONL không nén / Parquet Snappy / ORC Snappy gộp đợt | 51,54 / 26,06 / 25,99 MB. Đọc toàn bộ 0,730 / 0,887 / 0,490 s. Parquet gốc / đợt / ngày / giờ có 2.030 / 12 / 16 / 106 tệp, đọc 4 giờ mất 5,571 / 0,372 / 0,060 / 0,012 s | Truy vấn chọn lọc hưởng lợi khi bỏ qua file. Đọc hết theo giờ mất 2,655 s so với 0,887 s theo đợt |
| Lỗi DataNode 27/12 E405, E406 | Lần đầu RF2 chỉ đọc 2.911 dòng mỗi lượt khi lỗi. Đo lại Parquet 12 block, 2 lần/RF, dừng một node và loại địa chỉ lỗi khi thử lại | RF1 đọc 2.311 và 2.011 dòng. RF2 không retry đọc 16.251 và 15.740, RF3 đọc 2.011 và 1.500. Có retry cả RF2 và RF3 đạt 17.151/17.151 ở cả hai lượt | OPEN có thể chuyển hướng khác nhau. Sau xác nhận mất node, RF2 và RF3 đọc đủ ngay. Không kiểm tra mất ổ |
| Chốt ORC Snappy E407 | HDFS 3 DN RF2, 2 lượt, cùng 13 cột chuỗi cho từng tầng, 11 đợt mới. SHA-256 đa tập khớp từng tầng kể cả dừng một DN với retry | Bronze ghi thêm 546,8 và 4.193,3 dòng/s, gộp 12→5 tệp trung bình 9,939 s, còn 25.844.606 byte logic ở lượt 1. Silver giờ đọc 409 dòng, 5/106 file, 802.825 byte trong 0,278 s. Silver ngày đọc 12.487 dòng, 15/16 file, 24.788.765 byte trong 2,653 s | Cửa sổ 4/72 giờ. Phát hiện lỗi TB 13,918 s. Từ bật lại tới đọc kiểm tra đủ 18,758 s. Đây là phép đo bố cục, schema nghiệp vụ và chi phí NLP nằm ngoài phép đo |
| Batch v1 E408 | 16 lượt, hai worker. Thời gian trung bình theo thứ tự Polars, multiprocessing, Spark local, Hadoop LocalJobRunner | Normal 60,62 / 58,79 / 69,81 / 63,64 s. Backlog 49,64 / 50,83 / 57,77 / 52,59 s | Tách khỏi v2 |
| Batch v2 E408 | 4 CPU, 5 GiB, HDFS RF2 riêng, 2 lượt/ô, số bài khử trùng lần lượt Backlog 9.538, Normal 12.287, High 22.662, Extreme 62.015 | B0 đạt 8/8, TB 49,91 / 66,22 / 140,45 / 195,95 s, tương ứng 102,19 / 47,79 / 55,39 / 38,20 khóa mới hoặc đổi/s. B1 đạt 4/8, 50,63 / 63,74 / OOM / OOM. B2 đạt 5/8, 66,53 / 87,78 / OOM / chỉ 1 đạt. B3 đạt 8/8, 58,45 / 70,60 / 169,83 / 202,04 s | 25 lượt hoàn tất khớp B0. 7 OOM mã 137 đều qua khi gỡ trần, khác điều kiện. High B0/B3 lần lượt 145,33/187,82 CPU-s, 4,50/4,64 GiB đỉnh, ghi 185,73/1.314,31 MB. Tỷ lệ có thân và số ứng viên khác nhau |
| Streaming V1/V2 E409 | V1 có 215 lượt full đạt. CSV V2 có 304 hàng, gồm 265 official hoàn tất, 2 official lỗi S4 rate-34.7222, 1 lỗi biên S0 cross. V2 dùng Kafka, inbox, ORC và so oracle hoặc S0. Thứ tự S0 Python, S1 pool, S2 Quix, S3 Spark, S4 Flink | P95 trace gửi→ghi bền, 2 lượt/engine, V1 4.786,98 / 7.323,82 / 4.905,26 / 10.602,65 / 7.020,45 ms. V2 51 tin/lượt, 485,42 / 829,87 / 9.083,43 / 4.003,75 / 1.004,19 ms. V2 burst 100 tin P95 tương ứng 18.109 / 22.170 / 20.382 / 17.652 / 14.541 ms | “265/265” là số lượt hợp lệ theo kế hoạch. S0 đứng đầu cả 3 bộ trọng số, S4 tốt nhất tiêu chí burst. Bài thử bỏ L1, dùng nhãn cố định. Không suy rộng vượt thời lượng ổn định 120 s |
| Gold 28/12 E410 | Phiên sơ bộ 153 lượt. Bản tích lũy 474 hàng passed gồm 3 correctness, 63 smoke, 87 pilot và 321 official, không cộng hai phiên. Official 8 CPU/5 GiB. D0 tương đương, D1 ghi, D2 cửa sổ, D3 sửa, D4 truy vấn và D6 gián đoạn | D1 batch, S/M/L ban đầu 282/1.182/3.210 bài. Trung vị 3 lượt sau warm-up, DuckDB 324,4 / 130,7 / 203,8 bài/s, MongoDB 982,9 / 945,6 / 750,2, PostgreSQL 1.078 / 1.063 / 835,4 | Báo cáo chuẩn bị 27/12 đã lỗi thời. Cassandra chỉ khảo sát. Tốc độ ghi riêng chưa giải thích lựa chọn Gold |
| Broker 28/12 E411 | 6 cấu hình. Báo cáo tổng 552 lượt gồm 6 smoke, 72 pilot, 18 Q0, 456 official có warm-up. CSV msg8 có 477 lần thử Q0–Q6, 474 latest đạt và 3 lỗi Redis durable backlog_restart đã thử lại | Q0 kiểm tra 10.000/50.000/100.000 tin. Q1 gửi, Q2 nhận, Q3 dồn/bão hòa, Q4 áp lực, Q5 replay và tăng số reader, Q6 gián đoạn | RabbitMQ Streams khác hàng đợi AMQP tích hợp. Cùng tên durable không đủ bảo đảm các mức bền vững tương đương |
| Analytics 28/12 E412 | Feasibility 11 READY, 17 PARTIAL. Phiên v3-01 dừng ở 4/5 B0 do Trino. V3-02 có 139 lượt, 4 correctness, 12 pilot, 123 lần thử official gồm 120 đạt và 3 lỗi. S thật có 1.496 vụ, 3.228 bài Gold và 238.106 Silver. Tải tăng cỡ M/L là mô phỏng | Điểm V3 proposed DuckDB 79,58, MongoDB 71,43, ClickHouse 60,35, Parquet + Polars 26,80. DuckDB cũng dẫn ở constrained, freshness_first và performance_first | Lỗi DNS MongoDB và thiếu bảng log ClickHouse. Điểm tổng hợp phụ thuộc trọng số. Truy vấn trực tiếp MongoDB sau refactor cần đo riêng |

**Đối chiếu broker theo cấu hình (E411).** Q1 batch S có 10.000 tin, một writer, trung bình P95 theo 3 lượt. Q6 backlog_restart S có 100 tin, trung bình 2 lượt. Đơn vị là ms cho publish và giây cho recovery.

| Chỉ tiêu | Kafka baseline | Kafka durable | RabbitMQ durable | Redis baseline | Redis durable | Redpanda durable |
|---|---:|---:|---:|---:|---:|---:|
| Q1 publish P95 | 3,07 | 73,59 | 3,58 | 1,92 | 115,79 | 503,26 |
| Q6 phục hồi | 20,11 | 20,28 | 6,86 | 3,91 | 3,76 | 4,33 |

### Tích hợp, sự cố và giới hạn tái lập

Các lần thử Phase 7 dưới đây thuộc stack thử nghiệm tháng 12, gồm phục vụ qua bản sao DuckDB. Mốc 7.7 ghi Docker Desktop 16 CPU logic và 7,61 GiB, pilot đến 7.7.3 dùng RF3, sau đó RF2. Không lấy chênh lệch giữa chúng làm mức tăng tốc riêng của một thay đổi (E416).

| Thực nghiệm | Cách đo, kết quả và phiên bản | Giới hạn |
|---|---|---|
| 7.2–7.3, mô tả E413 | Flink 1.20.3 qua RabbitMQ, fixture trả HTTP 204, Silver accident unchecked, revision 2 có 1 link. Payload lỗi đi quarantine và DLQ, receipt sau khoảng 6,469 s. Replay lịch sử lần 1 Bronze thiếu bằng chứng nên 23 thay vì 22 bài Gold, lần 2 thêm Silver vẫn lệch 2 fingerprint, lần 3 cache cũ còn lỗi, lần 4 dùng manifest đúng phiên bản và receipt v3 khớp 5 nhóm tại revision 1389, chạy lại 67 ngày giữ kết quả | Không dùng thời gian sửa cấu hình làm latency. Phiên này khác Batch v4 |
| 7.5 ngày 28/12 E413 | Mỗi ca 24 tin tổng hợp thường, đủ ID và lineage. Theo thứ tự TaskManager, RabbitMQ, MongoDB, NameNode, DataNode (lần hai), worker, Analytics, giây từ yêu cầu bật lại tới commit là 22,28 / 20,33 / 9,98 / 55,72 / 16,95 / 27,53 / 20,25. Tới hàng đợi rỗng và checkpoint mới là 49,25 / 40,45 / 28,38 / 89,61 / 39,22 / 37,52 / 25,63 | Đối chiếu checksum và liên kết, chưa thử mất ổ |
| 7.6 ngày 28/12 E414 | 30 bài Bronze thật. B-01 dừng do tồn ACK, B-02 đủ 30 ở 1,324 bài/s, C-01 không chồng tải, C-02 hết 4 retry, C-03 tăng tối đa lên 12, đủ 30 commit trong 8,574 s chạy lệnh Batch, 2,351 bài/s, API P95 từ đầu đợt 16,391 s. Khôi phục checkpoint 553 khi hàng đợi rỗng, RUNNING sau 19,591 s và checkpoint 554 sau 22,674 s | C-03 phát lại, state khi restore 0 byte. Đo tài nguyên cũ thiếu Batch |
| 7.6 theo nhịp E414 | 6 đợt × 5 tin tổng hợp, nhịp mục tiêu 8 s. B/C/C2 đều hiện đủ 30, xả hàng 59,120 / 51,767 / 49,770 s, P95 tới API 21,343 / 11,451 / 18,422 s. C và C2 mỗi lượt có 10 commit chồng Batch | B dùng khóa mới, C/C2 phát lại. C2 mới bắt được worker ngắn hạn |
| 7.6 tải dồn E414 | 1.000 khóa RSS từ tệp thu 01/12, phủ 65 ngày đăng, 1.000 commit và quan sát API, 1,174 bài/s. Đầu đợt→Gold P95 802,51 s, Gold→API P95 2,44 s, đầu đợt→API P95 804,10 s. HTTP tổng quan P95 121,25 ms trên 1.537 mẫu. Đỉnh backlog 983, xả sau 857,397 s. 92 mẫu Docker, 11 container, đỉnh 3,30 GiB và 3,11 lõi. Cả kho 22 bài Gold, 15→12 vụ sau Batch, trong đó 13→10 vụ liên quan, membership hai kho khớp | Gồm chờ hàng đợi và polling. Kho có dữ liệu trước. Không chạy crawler và Streamlit |
| 7.7.0–3 E415 | Lượt profiling 1.000/1.000 ACK và commit, 1,254 bài/s, xả sau 807,179 s, P95 đầu đợt→API 759,18 s, HTTP tổng quan P95 109,32 ms trên 1.405 mẫu. Dựng DuckDB tạm 287,78 s (36,83% thời gian worker), chuẩn hóa 119,34 s. Pilot 11 cấu hình, tuần tự 1,083 commit/s, cấu hình 4 task, 2 worker, 16 bài, 250 ms đạt 1,937. Giới hạn phạm vi matching khớp 32 revision nhưng chỉ đạt 1,577. Gộp ghi và đổi schema đưa 32→11 shard, 244.294→166.640 byte trước replication, 1,577→1,886 commit/s. Thử compaction ngưỡng 3 trên tập cũ giảm 32→13 lần mở | Chưa tách hiệu ứng đổi schema và gộp. Mẫu ít ứng viên cũ, chưa xác nhận tốc độ B4 |
| 7.7.4 B6 ngày 28/12 E416 | S đổi khóa và ngày, tắt tải thân, 34 tin/ca kể cả tin kiểm tra cuối. Gián đoạn RabbitMQ, TaskManager, Stream, MongoDB, Analytics, DataNode 1 lần mỗi dịch vụ, giao lại 32/32/0/0/0/32. Mỗi ca 34 ACK và 34 commit duy nhất. Xả và đồng bộ sau 28,19 / 28,95 / 22,77 / 16,69 / 28,77 / 25,27 s từ yêu cầu dừng. Cuối lượt 140/140 tệp RF2 | Tính cả thời gian giữ tắt và polling, chưa tính tin cuối khi đo thời gian. Bằng chứng replay có kiểm soát trên volume giữ lại |
| 7.7.5 E416 | API ở revision 33. Phục hồi revision 67, BSON 12 collection khớp, 67 catalog, 7 bài Gold, 2 vụ, 5 links, 2 reviews, 67 thành viên/9 shard. Replay outbox khớp oracle | Lịch backup chỉ thử fixture |
| Refactor, mô tả E418 | Biên bản ghi unittest 531 test trong 143,950 s, 529 đạt, 2 bỏ qua do thiếu URI MongoDB cô lập, model offline, Polars 2 thread. CI nhẹ, đóng gói và kiểm tra import được ghi đạt | Chưa chạy lại trong khảo sát. Biên bản hoãn smoke liên dịch vụ sau đổi layout. Không chuyển số đo cũ thành cam kết của bản mới |

**Tải đồng thời RF2, ngày 28/12, từ 13:26 UTC (E417).** Mỗi chế độ một lượt, nạp 32 bài thật và 2 bài kiểm soát, sau đó dồn 128 thật và 2 kiểm soát. Batch chỉ xét 34 đầu. Tốc độ tính từ gửi đến commit cuối, P95 từ Bronze tới Analytics thấy bài. Đỉnh lấy mẫu Docker có thể bỏ sót đỉnh tức thời. B5-1 và B5-8 mỗi lượt thiếu một mẫu, đã loại giá trị null.

| Chế độ | Bài/s | P95 s | Đỉnh lõi / GiB | Batch s / commit chồng | Truy vấn đạt / QPS / P95 ms | Trễ revision |
|---|---:|---:|---|---|---|---|
| Stream riêng | 4,25 | 34,51 | 3,53 / 3,33 | — | — | — |
| B3 | 5,02 | 28,86 | 3,28 / 3,63 | 5,92 / 18 | — | — |
| B5, 1 client | 3,91 | 37,81 | 3,26 / 3,35 | 5,16 / 16 | 163 / 31,57 / 116,34 | 100% |
| B5, 4 client | 5,02 | 30,59 | 4,09 / 3,54 | 5,42 / 27 | 285 / 52,59 / 196,67 | 100% |
| B5, 8 client | 4,74 | 35,71 | 4,20 / 3,50 | 5,18 / 28 | 313 / 60,41 / 263,53 | 100% |

Chỉ đếm Q1, Q2, Q3, Q8 bắt đầu và kết thúc trong khoảng chạy chung. Cả 761 truy vấn thành công đều trả revision thấp hơn Gold ngay trước lúc gửi. Hai kho khớp cuối lượt. B3 xung đột một lần rồi thành công. Mỗi chế độ một lượt nên chưa thể kết luận Batch giúp tăng tốc. Biên bản 7.7 còn thiếu kết quả hoàn tất B1, B2, B4 và B7 (E416–E417).

### Danh mục minh chứng thực nghiệm

Đường dẫn trong cột vị trí tính từ gốc repository. Các tên file trong cùng một ô dùng chung thư mục đã ghi trước đó, trừ khi có đường dẫn khác đầy đủ.

| Mã | Nội dung | Loại | Đường dẫn và vị trí | Kết quả | Giới hạn |
|---|---|---|---|---|---|
| E401 | Test ban đầu | JSON local | `reports/project_execution_log.json`, entries | 2 mục LIMITED | Ngoài Git |
| E402 | Rà soát nhãn, trích xuất | Biên bản | `docs/history/bao_cao_ra_soat_bo_loc_2026_11_17.md`, `ra_soat_toan_bo_20745_2026_11_17.md`, `ra_soat_trich_xuat_357_2026_11_17.md`, bảng trước/sau | Có thay đổi phân lớp và độ phủ | Nhãn chưa độc lập |
| E403 | A2 | Biên bản | `benchmarks/shared/reports/a2/a2_migration_result.md`, `a2_baseline_final.md`, bảng chỉ tiêu và sơ đồ | Đường đi Kafka | Lịch sử |
| E404 | P0–P8 cũ | Markdown local | `bao_cao_benchmark_kien_truc.md`, bảng tiến độ và kết luận | P7 chưa đủ | Ngoài Git |
| E405 | Định dạng và RF | CSV, báo cáo | `benchmarks/phase_01_storage/reports/phase_1_storage.md`, `phase_1/summary.csv` | 10 cấu hình | Một máy |
| E406 | Retry | CSV và log | `benchmarks/phase_01_storage/reports/phase_1_fault/report.md`, `attempts.csv`, `placements.csv` | RF2/3 đọc đủ khi thử lại | Một DN |
| E407 | Chốt ORC | JSON, CSV | `benchmarks/phase_01_storage/reports/phase_1_final/report.md`, `run1.json`, `run2.json`, `summary.csv` | Khớp dữ liệu | Schema chung |
| E408 | Batch | Báo cáo, CSV | `benchmarks/phase_02_batch/reports/phase_2/report.md`, `v2/report.md`, `v2/summary.csv`, `v2/retries.md` | 25/32 lượt trong ngân sách | Hai lần/ô |
| E409 | Streaming | CSV | `benchmarks/phase_03_streaming/phase3/reports/official/analysis.md`, `v2/a2/reports/runs.csv`, `criteria.csv`, `analysis.md` dưới reports V2 | Đếm theo mode/status | Kafka |
| E410 | Gold | CSV | `benchmarks/phase_04_database/phase4/reports/20261228T022318878479Z/runs.csv`, `report.md`, bản trước `20261228T013559518604Z` | Đếm mode, so D1 | Microbenchmark |
| E411 | Broker | CSV | `benchmarks/phase_05_message_broker/phase5/reports/msg8/20261228T053341197434Z/attempts.csv`, `summary.csv` và `benchmarks/phase_05_message_broker/reports/phase5_broker_report.md` | latest, passed, mean | Tổng 552 theo báo cáo gồm cả pilot/smoke |
| E412 | Analytics | CSV, JSON | `benchmarks/phase_06_analytics/phase6/reports/analytics-v3-02/runs.csv`, `ranking_v3.json`, phiên `analytics-v3-01/report.md` và `benchmarks/phase_06_analytics/reports/phase6_datasets.md`, `phase6_0_feasibility_report.md` | stage, status, rankings | Một phần mô phỏng |
| E413 | Kiểm tra liên dịch vụ | Biên bản | `benchmarks/phase_07_integration/reports/phase7_2_stream_validation.md`, `phase7_3_batch_verification.md`, `phase7_5_recovery.md` | Replay và khôi phục | Fixture |
| E414 | Pilot | JSON | `benchmarks/phase_07_integration/reports/phase7_6_system_benchmark.md`, `pilot_c03.json`, `restore.json`, `rss1000.json`, `paced_B.json`, `paced_C.json`, `paced_C2.json` | Phân vị theo mốc | Khác trạng thái đầu |
| E415 | Tối ưu | Biên bản, JSON | `benchmarks/phase_07_integration/reports/phase7_7_baseline_profiling.md`, `phase7_7_stream_optimization.md`, `phase7_7_matching_optimization.md`, `phase7_7_storage_optimization.md`, `phase77/scope01.json` | Chi phí worker và pilot | RF3 |
| E416 | B6, backup, tiến độ | JSON, biên bản | `benchmarks/phase_07_integration/reports/phase77/b6-rf2.json`, `benchmarks/phase_07_integration/reports/phase7_7_broker_validation.md`, `phase7_7_progress.md`, `phase7_7_backup.md`, `phase7_7_serving.md` | 204 commit, restore | Cùng host |
| E417 | B3/B5 | JSON | `benchmarks/phase_07_integration/reports/phase77/loadrf2/summary.json`, runs.dashboard và README.md | 163 + 285 + 313 truy vấn | Một lượt mỗi chế độ |
| E418 | Sau refactor | Biên bản | `docs/refactor_report.md`, dòng 46–53 | 529 đạt, 2 skip | Smoke thật còn thiếu |

### Ma trận chỉ tiêu tính lại từ các lượt đo

**Gold (E410).** Nhóm official có repetition 1–3 theo từng cấu hình. D1 là trung vị bài/s, D2 và D3 là trung vị P95 ms, D4 là trung vị truy vấn/s, D6 là trung vị thời gian khôi phục (s). Cột n đọc là mức đồng thời cấu hình. D0 chỉ đối chiếu tính tương đương.

| Bài thử | Tập | n đọc | DuckDB | MongoDB | PostgreSQL |
| --- | --- | --- | --- | --- | --- |
| D1 batch | L | 1 | 203,82 | 750,16 | 835,43 |
| D1 batch | M | 1 | 130,69 | 945,58 | 1062,63 |
| D1 batch | S | 1 | 324,41 | 982,89 | 1078,45 |
| D1 single | L | 1 | 62,95 | 185,72 | 379,87 |
| D1 single | M | 1 | 86,76 | 185,36 | 398,59 |
| D1 single | S | 1 | 163,45 | 194,11 | 412,88 |
| D2 4 | L | 1 | 13,14 | 3,47 | 4,34 |
| D2 4 | M | 1 | 8,60 | 6,06 | 7,70 |
| D2 4 | S | 1 | 8,99 | 5,43 | 6,44 |
| D2 72 | L | 1 | 29,38 | 17,24 | 21,26 |
| D2 72 | M | 1 | 45,20 | 48,39 | 51,20 |
| D2 72 | S | 1 | 26,76 | 21,03 | 24,78 |
| D3 corrections | L | 1 | 19,96 | 9,67 | 13,63 |
| D3 corrections | M | 1 | 70,47 | 8,81 | 5,18 |
| D3 corrections | S | 1 | 10,32 | 6,61 | 3,57 |
| D4 mixed | M | 1 | 205,82 | 305,10 | 250,05 |
| D4 mixed | M | 5 | 277,76 | 329,31 | 282,44 |
| D4 mixed | M | 10 | 276,64 | 366,36 | 259,38 |
| D4 read | L | 1 | 258,32 | 929,62 | 864,31 |
| D4 read | M | 1 | 233,37 | 309,86 | 262,95 |
| D4 read | M | 5 | 283,82 | 342,41 | 280,62 |
| D4 read | M | 10 | 309,60 | 366,45 | 293,93 |
| D4 read | S | 1 | 225,72 | 316,82 | 260,60 |
| D6 after | M | 1 | 0,99 | 0,77 | 1,09 |
| D6 before | M | 1 | 0,97 | 88,39 | 1,09 |
| D6 interrupted_batch | M | 1 | 1,03 | 88,59 | 1,10 |

**Broker (E411).** Trung bình từ summary.csv, chỉ số published_s cho Q1, acked_s cho Q2–Q5 (tin/s), recovery_s cho Q6 (s). Số lần đo n lấy từ CSV. K, R, RS và RP lần lượt là Kafka, RabbitMQ Streams, Redis Streams và Redpanda. B và D là baseline và durable. Các profile có thể dùng mức song song khác nhau.

| Tải | Tin | Đọc/ghi | n | K-B | K-D | R-D | RS-B | RS-D | RP-D |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Q1 batch | 10000 | 1/1 | 3 | 42540,07 | 7403,48 | 82000,96 | 51955,75 | 4431,55 | 14798,18 |
| Q1 parallel | 50000 | 1/4 | 3 | 42197,89 | 20257,97 | 106780,79 | 67737,65 | 11204,26 | 23419,59 |
| Q1 single | 1000 | 1/1 | 3 | 1406,03 | 160,00 | 2301,25 | 6898,31 | 285,36 | 756,56 |
| Q2 batch | 10000 | 1/1 | 3 | 7933,52 | 7467,04 | 33888,84 | 21029,14 | 14467,55 | 13738,84 |
| Q2 single | 1000 | 1/1 | 3 | 640,33 | 145,73 | 1999,01 | 3742,16 | 258,84 | 741,18 |
| Q3 burst | 1000 | 2/2 | 3 | 100,07 | — | — | 100,07 | — | — |
| Q3 burst | 1000 | 4/4 | 3 | — | 99,98 | 100,06 | — | 100,00 | 100,06 |
| Q3 high | 100 | 2/2 | 3 | 10,10 | — | — | 10,10 | — | — |
| Q3 high | 100 | 4/4 | 3 | — | 10,09 | 10,09 | — | 10,08 | 10,09 |
| Q3 saturation | 100000 | 2/2 | 3 | 4159,73 | — | — | 4124,66 | — | — |
| Q3 saturation | 100000 | 4/4 | 3 | — | 3805,37 | 4172,58 | — | 1736,23 | 4047,42 |
| Q3 stress | 10000 | 2/2 | 3 | 999,84 | — | — | 999,98 | — | — |
| Q3 stress | 10000 | 4/4 | 3 | — | 989,70 | 999,44 | — | 997,60 | 999,80 |
| Q3 trace | 1000 | 2/2 | 3 | 724,11 | — | — | 725,64 | — | — |
| Q3 trace | 1000 | 4/4 | 3 | — | 706,24 | 724,78 | — | 719,31 | 723,61 |
| Q4 pressure | 1200 | 1/2 | 3 | 40,13 | — | — | 40,13 | — | — |
| Q4 pressure | 1200 | 1/4 | 3 | — | 40,11 | 40,13 | — | 40,11 | 40,12 |
| Q5 scale | 50000 | 1/1 | 3 | 14146,89 | 14093,82 | 23168,09 | 18625,12 | 12584,12 | 15181,06 |
| Q5 scale | 50000 | 2/1 | 3 | 20860,83 | 20279,01 | 22584,93 | 20122,36 | 17388,57 | 25344,13 |
| Q5 scale | 50000 | 4/1 | 3 | 23644,46 | 23783,04 | 22292,61 | 20626,08 | 20017,87 | 21246,40 |
| Q5 scale | 50000 | 8/1 | 3 | 24883,79 | 24401,65 | 23590,70 | 20563,57 | 20185,39 | 21653,15 |
| Q6 after_ack | 100 | 1/1 | 2 | 1,12 | 1,15 | 0,06 | 0,01 | 0,06 | 0,57 |
| Q6 backlog_restart | 100 | 1/1 | 2 | 20,11 | 20,28 | 6,86 | 3,91 | 3,76 | 4,33 |
| Q6 before_ack | 100 | 1/1 | 2 | 0,80 | 1,10 | 0,06 | 0,02 | 0,08 | 0,53 |
| Q6 broker_crash | 100 | 1/1 | 2 | 20,29 | 20,15 | 7,30 | 3,84 | 3,92 | 4,39 |
| Q6 producer_crash | 100 | 1/1 | 2 | 1,60 | 1,64 | 0,08 | 0,01 | 0,09 | 1,04 |
| Q6 reclaim | 100 | 1/1 | 2 | 1,09 | 1,10 | 0,06 | 0,01 | 0,05 | 0,54 |

**Analytics (E412).** Trung bình từ ba lượt official PASS mỗi ô. Mỗi ô ghi P95 ms / truy vấn thành công mỗi giây. Riêng refresh ghi thời gian làm mới toàn phần tính bằng ms. isolated đo riêng, e2e đo luồng tích hợp. Cold và warm có tập yêu cầu khác nhau, tránh chia thời gian hai hàng để kết luận tác dụng cache.

| Tải | Tập | Client | Phạm vi | MongoDB | Parquet + Polars | DuckDB | ClickHouse |
| --- | --- | --- | --- | --- | --- | --- | --- |
| cold | S | 1 | isolated | 11,42 / 86,71 | 63,32 / 17,00 | 8,54 / 127,24 | 11,19 / 87,78 |
| mixed | S | 1 | e2e | 335,74 / 17,22 | 887,73 / 6,06 | 60,35 / 71,36 | 92,99 / 39,33 |
| mixed | S | 4 | e2e | 337,49 / 62,95 | 834,61 / 24,58 | 119,84 / 150,52 | 498,89 / 30,73 |
| mixed | S | 8 | e2e | 2066,76 / 23,00 | 1054,38 / 36,60 | 282,06 / 139,25 | 1031,05 / 30,26 |
| read_write | S | 4 | e2e | 33,55 / 152,19 | 615,57 / 12,22 | 36,92 / 62,36 | 50,28 / 46,73 |
| refresh | S | 1 | e2e | — | 2200,35 | 3529,97 | 2292,59 |
| scale | L | 1 | isolated | 3112,01 / 1,78 | 1475,97 / 3,20 | 160,42 / 36,07 | 225,38 / 17,72 |
| scale | M | 1 | isolated | 1017,49 / 5,78 | 1370,77 / 3,64 | 97,07 / 53,11 | 123,31 / 29,25 |
| sync | S | 1 | e2e | 707,90 / 1,42 | 13503,11 / 0,07 | 1809,00 / 0,55 | 2269,62 / 0,44 |
| warm | S | 1 | isolated | 331,69 / 17,43 | 680,59 / 7,14 | 59,71 / 71,83 | 90,30 / 40,24 |

## Đối chiếu các phiên bản và kết quả bổ sung

| Mốc và nguồn | Phép kiểm, phạm vi và kết quả | Giới hạn diễn giải |
|---|---|---|
| 07/11, develop 61f10d0 [E016] | 45/45 unit test. 410 dòng bảy báo → 160 dòng ba nguồn hỗ trợ → 4 bài trích xuất. Chạy lại 18 frame không đổi. Lệch +7 giờ ở 60/60 VnExpress và 50/50 VietnamPlus. | Các ca dấu nháy, thiếu mô tả, author null, đánh giá rỗng và feed 503 có ca tái hiện riêng. 09/11 log ghi 160/160 đúng UTC. Cần kiểm tra hồi quy theo bản. |
| 10–11/11 Redis [E016] | Docker 10/11 đạt 123/123 test, replay một bài 0,061 s. Ngày 11/11 tại 6ad565a đạt 164/164 trong 79,929 s kể tải model. Harness 820 message trong 14,192 s cho 30 new_event, 7 needs_review, 148 already_processed, 631 not_accident, 4 uncertain. Batch 23 vụ thiếu time_occurred. | Producer phát từ tệp, chưa tự nối crawler. Đợt kiểm tay 160 bài mới 10/11 phát hiện ca “tai nạn giữa” bị đưa vào uncertain. Không suy ra độ chính xác từ nhãn 0 accident. |
| 18/11 [E017] | Audit 52 pending có 45 thiếu tỉnh, 41/45 có thân, 20/45 có cờ nhiều vụ. V3.4 mở rộng ngữ cảnh hiện trường. Chạy lại 269 bài → 199 vụ, 221 liên kết và 48 chờ, còn 39 thiếu tỉnh. | Có tải lại thân bài. Không tách được tác dụng từng luật. Snapshot E006 có 49 chờ, khác đợt công bố. |
| 28/11 [E017] | Run 20261128-012203-02b41ba7 lấy 3.999 dòng mới từ 36/36 nguồn. Kafka committed/end 31.651/31.651 gồm lịch sử 337 snapshot, 0 cách ly. Silver 25.299 trừ 171 bản trùng, còn 360 accident, 41 uncertain, 24.652 not_accident, 75 skipped_video. 277 liên kết, 83 chờ, 237 vụ. Hai AppTest đạt theo log. | Không cộng 3.999 thêm lần nữa. Công nghệ và thứ tự L1 thuộc phiên này. |
| 27/12 Phase 0.1 [E018] | 11:24:55 UTC+7, 2.404.214 dòng Parquet gồm 931.869 dòng khám phá. 1.471.171 hợp lệ, 1.418.382 URL duy nhất, 1.433.313 khóa nguồn + URL. 33.465 URL lặp, 4.040 đổi tiêu đề, 386 xung đột ngày. | Quy tắc ưu tiên ngày, lần thu rồi độ dài khác inventory v4. 237.985 URL giao Silver cũ, 121 mục Silver không khớp. Khoảng cách giữa các lớp chưa phải backlog. |
| Tốc độ và độ phủ [E018] | 17 khoảng hoạt động, 689 tệp, bình quân hoạt động RSS 7,90 dòng/s, đỉnh bình quân 31,31. Lịch sử 13,28 và 49,42. Trung vị trễ đăng–thu Việt 94,45 giờ, Anh 26,45 giờ. Thăm dò 347 miền, 247 miền có ngày năm 2026, 92.411 URL gồm 79.717 sitemap, 7.014 RSS và 5.680 API. | Dữ liệu website lấy mẫu có thể khác kho. Tần suất theo khoảng có dữ liệu, không phải lịch chạy liên tục. Ngày 26/12 thấy ít nhất 17.607 URL tại 212 miền. |

### Công nghệ và quyết định thiết kế

| Quyết định | Căn cứ và phương án đã xét | Ý nghĩa và đánh đổi theo phân tích |
|---|---|---|
| HDFS, ORC Snappy, RF2 | E201–E203, E405–E407. Đã đo JSONL, Parquet, ORC, local và RF khác nhau. | Bản sao hỗ trợ đọc khi mất một DN trong ca có retry. RF tăng byte đĩa và mạng. Phân giờ có lợi khi đọc phạm vi nhỏ, nhiều tệp làm tăng chi phí quét. Chưa chứng minh data locality của Python qua WebHDFS, HA NameNode hay chịu mất host. |
| Python, Polars, DuckDB và SQLite | E013, E205, E207, E408. Có so Spark, Hadoop và nhiều tiến trình. | Polars cho biến đổi cột, DuckDB cho trạng thái làm việc và SQL, SQLite giữ tiến độ kiểm kê. Giảm nhu cầu một cụm riêng cho batch. Tập làm việc vẫn phụ thuộc bộ nhớ và đĩa máy chạy. |
| RabbitMQ và Flink | E301–E304, E409, E411. Có tiền lệ Redis/Kafka và phép thử engine khác. | Có confirm, ACK và checkpoint. Có chi phí HTTP, tuần tự tại nguồn và xử lý phát lại. Kết quả broker Streams hoặc engine với Kafka chưa giải thích đầy đủ quyết định tích hợp AMQP. |
| MongoDB cho Gold và truy vấn | E010, E208, E410, E412, E417. README benchmark nêu mục tiêu đọc cùng revision. | Hạn chế lệch bản sao giữa commit và phân tích, đổi lại có thể cạnh tranh tài nguyên với ghi. PostgreSQL có ô ghi nhanh hơn, DuckDB dẫn xếp hạng truy vấn. Chưa đo lại độ tươi đầu cuối sau đổi đường đọc. |
| Luật, TF-IDF và embedding | E308–E311. Kết hợp chứng cứ văn bản, định danh, địa điểm và thời gian. | Giữ lý do quyết định và cho phép trì hoãn khi mơ hồ. Chi phí mô hình, thiếu thân và khác ngôn ngữ cần đánh giá riêng. Chưa thấy bằng chứng nhóm huấn luyện mô hình nền. |
| Streamlit và hai API | E010–E012. Tách tổng hợp và truy nguyên theo khóa, có tiền lệ snapshot cục bộ. | Có thể kiểm tra phiên bản kết quả. Nhiều request liên tiếp vẫn có thể đọc khác revision. Chưa xác định đầy đủ động cơ lựa chọn framework. |

### Sổ minh chứng chung

| Mã | Nội dung | Loại | Tệp và vị trí | Kết quả | Giới hạn |
|---|---|---|---|---|---|
| E001 | Mốc khảo sát | Git và kiểm kê | HEAD, git status --short --ignored, git ls-files, git log -5 | Merge #14, 2.389 tệp trước bàn giao | Tệp ngoài Git phụ thuộc máy |
| E002 | WBS và đề tài | DOCX local | IT4931 - BTL Lưu trữ xử lý dữ liệu (1).docx, word/document.xml, Bảng chia việc, Date Log và 1.1–5.3 | Phân công và kỳ vọng nhóm | Thiếu rubric chính thức |
| E003 | Thu RSS | Mã và JSON | P/config/crawlers.py RSS_SOURCES, publisher_feeds.json, schemas.py RssBronzeBaseModel, P/ingestion/rss_crawler.py crawl_rss, collector.py collect/main | Đếm status và feeds, truy lời gọi | Không poll lại |
| E004 | Anh và nguồn lịch sử | Mã và biên bản | P/config/article_sources.py, english_publisher_feeds.json, scripts/maintenance/crawl_english_sources.py, expand_english_corpus.py, docs/history/english_393_crawl_report.txt và english_expansion_report.txt | Đã đếm registry và đối chiếu log | Các URL có thể trùng giữa tập |
| E005 | Thu thực tế | Parquet và JSON local | data/bronze/*/*.parquet, data_artifacts/a2/last_crawl.json, sources/records | 316 tệp, 26.530 dòng, 410 ở lượt nêu trên | Link thô, có lịch sử |
| E006 | Bài và vụ | SQL chỉ đọc local | data_artifacts/dashboard_snapshots/a2_20261118_084426_52d66784/articles.parquet và gold/batch/canonical.duckdb, canonical_events, canonical_event_articles, canonical_articles, canonical_match_reviews | JOIN và GROUP BY đếm 206 vụ, 232 liên kết | Snapshot cũ |
| E007 | Topology | YAML và CLI | docker-compose.yml services, volumes, x-app-env. docker compose --profile "*" config --services và docker ps | Parse được 18 service, không kết nối pipe Linux Engine | Không biết số container live |
| E008 | Dựng lại | Hướng dẫn, workflow | docs/setup.md, docs/operations.md, infrastructure/flink/submit-stream.ps1, .github/workflows/ci.yml jobs.checks, pyproject.toml | CI Python 3.11, Ruff, import, hai tệp pytest và Compose | Khác toàn bộ unittest |
| E009 | Hạ tầng | Cấu hình | docker-compose.yml dòng 28–307, infrastructure/hdfs/core-site.xml, hdfs-site.xml, infrastructure/mongodb/init-mongo.js | Volume, cổng và hạn mức | Có thể ghi đè |
| E010 | Analytics | Mã | P/analytics/api.py pin, execute_query, _report, do_GET, do_POST, capture_metrics. mongo_queries.py run, integration/contracts.py Request, calendar.py | Snapshot, truy vấn và bộ lọc | Chưa gọi live |
| E011 | Dashboard | Mã, tài liệu | P/dashboard/analytics.py main, render_map, app.py main, P/analytics/geo.py, docs/operations.md mục Dashboard, docs/history/details/preprocessor_eda.md | Bản đồ SVG, hai đường đọc và EDA | Hình tĩnh không xác nhận dịch vụ |
| E012 | Tra cứu | Mã | P/serving/api.py lookup, _position, _page, response | Tra cứu theo khóa, phân trang theo revision | Chưa xác nhận vận hành |
| E013 | Inventory và nạp thật | Mã, snapshot tiến độ | scripts/backfill/history_inventory.py prepare/main, history_runner.py execute, docs/phase7/historical_backfill.md và historical_backfill_progress.md | Revision 122, 115 ngày | Thiếu status.json live |
| E014 | Mô phỏng | Mã, snapshot tiến độ | scripts/simulation/sim_variants.py, sim_direct.py, sim_review.py, sim_publish.py, docs/phase7/sim124.md và sim124_progress.md | Đối chiếu tổng mốc 240 | Có ghi thẳng và phân bổ nhân tạo |
| E015 | Di chuyển kiến trúc | Git, biên bản | docs/refactor_report.md, docs/refactor_paths.md, git log b10187c, benchmarks/README.md | PR đã merge dù biên bản ghi chưa merge. Runner Redis/Kafka cũ bị bỏ | Merge chưa xác nhận triển khai |
| E016 | Hồi quy cũ | Log và biên bản | data/diagnostics/report.md, docker_streaming_20261110_122457/report.md, verification_20261111/report.md cùng cây, docs/PROJECT_EXECUTION_LOG.md, docs/history/details/e2e_20261110.md | 45, 123, 164 test theo phiên và ca sai UTC | Cấu hình cũ, phần lớn ngoài Git |
| E017 | Chất lượng và RSS | Kết quả lưu | docs/history/review_location_audit_20261118.md, extraction_v34_scene_fix.md và full_pipeline_36_result_20261128.txt | Phân tích chờ duyệt và 36 nguồn | Khác snapshot |
| E018 | Nền tải và nguồn | CSV, biên bản | benchmarks/phase_00_data_analysis/reports/phase_0_1_data_and_system_analysis.md mục 1–3 và phase_0_1/by_domain.csv, domain_by_day.csv, website_status.csv, capture_lag.csv | Tổng lại n trên 312 miền được 1.418.382 | Khác kho live |

## Tra cứu theo từng miền nguồn [E003, E004, E018]

<details>
<summary>Danh bạ và phạm vi quan sát theo miền, mở để tra cứu</summary>

Ghép đúng chuỗi domain, giữ cả miền chỉ có ở một nguồn. Cột cấu hình ghi ngôn ngữ danh bạ, trạng thái và số mục feed tại commit. Các cột kho là URL riêng và số có ngày trong toàn bộ kho Phase 0.1 ngày 27/12/2026. Khoảng min–max publication_day chỉ tính năm 2026, gồm 1.413.533 URL của 303 miền so với 1.416.989 URL có ngày ở mọi năm. Cột web là distinct_2026 của phép khảo sát website cùng ngày, có thể chỉ phủ vài ngày. Dấu — là thiếu dòng tương ứng hoặc thiếu ngày. Không cộng cột web với kho. Nhịp riêng từng miền, quyền dùng lại và dung lượng byte riêng khi chưa có phép đo đều chưa xác định.

| Miền | Registry / feed | URL kho | Có ngày | Ngày đăng năm 2026 | Web 2026 |
|---|---|---:|---:|---|---:|
| 1011now.com | en unverified / 0 | 764 | 763 | 2026-11-20 → 2026-12-27 | 11 |
| 24h.com.vn | vi unverified / 0 | 10294 | 10294 | 2026-01-01 → 2026-12-27 | 271 |
| 2sao.vn | vi unverified / 0 | 429 | 429 | 2026-11-27 → 2026-12-27 | 162 |
| 6abc.com | en verified_english / 1 | 10820 | 10801 | 2026-01-01 → 2026-12-27 | 9781 |
| 7news.com.au | en verified_english / 1 | 8578 | 8577 | 2026-01-01 → 2026-12-27 | 102 |
| 939theeagle.com | en verified_english / 1 | 64 | 35 | 2026-11-25 → 2026-12-25 | 12 |
| abc13.com | en verified_english / 1 | 9124 | 9115 | 2026-01-01 → 2026-12-27 | 8567 |
| abc17news.com | en unverified / 0 | — | — | — | 0 |
| abc7.com | en verified_english / 1 | 9893 | 9893 | 2026-01-01 → 2026-12-27 | 9068 |
| abcnews.com | en unverified / 0 | 3055 | 3054 | 2026-11-19 → 2026-12-27 | 1000 |
| abcnews4.com | en unverified / 0 | 299 | 298 | 2026-11-17 → 2026-12-26 | 0 |
| agustincomotto.com | en unverified / 0 | 35 | 0 | — | 0 |
| alaskasnewssource.com | en unverified / 0 | 669 | 667 | 2026-11-03 → 2026-12-27 | 1 |
| amarujala.com | en language_unverified / 0 | 2293 | 2282 | 2026-11-27 → 2026-12-27 | 700 |
| amp.doisongphapluat.com.vn | vi alias / 0 | — | — | — | 0 |
| amp.laodong.vn | vi alias / 0 | — | — | — | 0 |
| aol.ca | en unverified / 0 | 2 | 0 | — | 0 |
| aol.com | en unverified / 0 | 8358 | 8354 | 2026-02-06 → 2026-12-25 | 6122 |
| arashlaw.com | en verified_english / 1 | 321 | 320 | 2026-01-06 → 2026-12-26 | 28 |
| asiaone.com | en unverified / 0 | 41 | 40 | — | 0 |
| auburnexaminer.com | en verified_english / 1 | 376 | 376 | 2026-01-06 → 2026-12-26 | 100 |
| audacy.com | en unverified / 0 | 2197 | 2196 | 2026-01-03 → 2026-12-22 | 0 |
| bakersfieldnow.com | en unverified / 0 | 462 | 461 | 2026-10-09 → 2026-12-26 | 0 |
| bangordailynews.com | en unverified / 0 | 8532 | 8532 | 2026-01-01 → 2026-12-26 | 34 |
| baobacninhtv.vn | vi unverified / 0 | — | — | — | 0 |
| baocantho.com.vn | vi unverified / 0 | — | — | — | 0 |
| baochinhphu.vn | vi active / 1 | 55 | 55 | 2026-10-24 → 2026-12-01 | 96 |
| baodauthau.vn | vi active / 1 | 11728 | 11728 | 2026-01-14 → 2026-12-27 | 116 |
| baogialai.com.vn | vi active / 2 | 11834 | 11834 | 2026-01-16 → 2026-12-27 | 186 |
| baogiaothong.vn | vi alias / 0 | — | — | — | 0 |
| baohatinh.vn | vi active / 3 | 13256 | 13256 | 2026-01-01 → 2026-12-27 | 290 |
| baolaocai.vn | vi active / 3 | 9876 | 9876 | 2026-01-19 → 2026-12-27 | 234 |
| baoquangngai.vn | vi unverified / 0 | — | — | — | 0 |
| baothanhhoa.vn | vi active / 3 | 26875 | 26875 | 2026-01-01 → 2026-12-27 | 606 |
| baoxaydung.vn | vi active / 2 | 13422 | 13422 | 2026-01-01 → 2026-12-27 | 239 |
| bayarea.binnews.com | en unverified / 0 | 29 | 0 | — | 0 |
| bbc.co.uk | en unverified / 0 | 1418 | 1414 | 2026-01-02 → 2026-12-27 | 0 |
| bbntimes.com | en unverified / 0 | 124 | 123 | 2026-10-28 → 2026-11-29 | 120 |
| beavercountyradio.com | en verified_english / 1 | 2336 | 2335 | 2026-01-01 → 2026-12-24 | 26 |
| belfastlive.co.uk | en verified_english / 1 | 7813 | 7812 | 2026-01-06 → 2026-12-27 | 45 |
| beloitdailynews.com | en unverified / 0 | 359 | 359 | 2026-01-07 → 2026-12-25 | 0 |
| binnews.com | en unverified / 0 | 25 | 0 | — | 0 |
| birminghamworld.uk | en verified_english / 1 | 248 | 248 | 2026-11-27 → 2026-12-27 | 47 |
| blueprint.ng | en verified_english / 1 | 2040 | 2039 | 2026-01-01 → 2026-12-01 | 367 |
| bocongan.gov.vn | vi active / 1 | 4999 | 4999 | 2026-06-18 → 2026-12-25 | 10 |
| bongdaplus.vn | vi unverified / 0 | — | — | — | 0 |
| brantbeacon.ca | en verified_english / 1 | 1043 | 1033 | 2026-01-06 → 2026-12-26 | 10 |
| briefly.co.za | en verified_english / 1 | 937 | 934 | 2026-01-01 → 2026-12-27 | 55 |
| bromsgrovestandard.co.uk | en unverified / 0 | 40 | 40 | 2026-10-01 → 2026-11-28 | 0 |
| brooklyneagle.com | en unverified / 0 | — | — | — | 0 |
| ca.news.yahoo.com | en verified_english / 1 | 10831 | 10830 | 2026-01-01 → 2026-12-27 | 376 |
| ca.style.yahoo.com | en unverified / 0 | 10847 | 10846 | 2026-01-02 → 2026-12-27 | 307 |
| cafef.vn | vi active / 1 | 10045 | 10045 | 2026-01-01 → 2026-12-27 | 60 |
| cambridge-news.co.uk | en verified_english / 1 | 5204 | 5202 | 2026-01-01 → 2026-12-27 | 25 |
| canberratimes.com.au | en verified_english / 1 | 8301 | 8296 | 2026-01-01 → 2026-12-27 | 43 |
| cand.vn | vi active / 3 | 10665 | 10665 | 2026-01-01 → 2026-12-27 | 213 |
| carnegieendowment.org | en unverified / 0 | 31 | 20 | 2026-03-16 → 2026-11-24 | 0 |
| carrazcolawapc.com | en verified_english / 1 | 691 | 691 | 2026-01-02 → 2026-12-27 | 17 |
| castanet.net | en verified_english / 8 | 225 | 224 | 2026-11-21 → 2026-12-27 | 55 |
| cbc.ca | en verified_english / 5 | 176 | 175 | 2026-09-14 → 2026-12-27 | 59 |
| cbs12.com | en unverified / 0 | 489 | 488 | 2026-10-20 → 2026-12-26 | 0 |
| cbs6albany.com | en unverified / 0 | 500 | 499 | 2026-06-26 → 2026-12-26 | 0 |
| cbsnews.com | en verified_english / 8 | 63329 | 63323 | 2026-06-01 → 2026-12-27 | 203 |
| channel3000.com | en unverified / 0 | 501 | 501 | 2026-01-02 → 2026-12-26 | 0 |
| chch.com | en verified_english / 1 | 5416 | 5413 | 2026-01-01 → 2026-12-25 | 1 |
| chicagotribune.com | en unverified / 0 | 65948 | 65948 | 2026-01-01 → 2026-12-26 | 421 |
| chichester.co.uk | en unverified / 0 | — | — | — | 0 |
| chroniclelive.co.uk | en verified_english / 1 | 7790 | 7788 | 2026-01-01 → 2026-12-27 | 108 |
| citizen.com | en unverified / 0 | 178 | 173 | 2026-01-24 → 2026-12-26 | 0 |
| cleveland19.com | en unverified / 0 | 778 | 775 | 2026-03-15 → 2026-12-27 | 6 |
| clickorlando.com | en verified_english / 4 | 428 | 427 | 2026-01-05 → 2026-12-27 | 101 |
| coloradolaw.net | en unverified / 0 | 143 | 135 | 2026-01-21 → 2026-12-17 | 0 |
| complex.com | en unverified / 0 | 17059 | 17059 | 2026-01-01 → 2026-12-27 | 4754 |
| congan.com.vn | vi unverified / 0 | — | — | — | 0 |
| congan.danang.gov.vn | vi unverified / 0 | — | — | — | 0 |
| congan.dongnai.gov.vn | vi unverified / 0 | 999 | 999 | 2026-11-14 → 2026-12-26 | 120 |
| congan.hatinh.gov.vn | vi unverified / 0 | 1811 | 1811 | 2026-01-01 → 2026-12-26 | 30 |
| congan.laichau.gov.vn | vi active / 1 | 446 | 446 | 2026-02-24 → 2026-12-26 | 30 |
| congan.phutho.gov.vn | vi unverified / 0 | — | — | — | 0 |
| congly.vn | vi unverified / 0 | 9592 | 9592 | 2026-01-01 → 2026-12-27 | 181 |
| corkbeo.ie | en verified_english / 1 | 5828 | 5827 | 2026-01-01 → 2026-12-26 | 25 |
| courier-journal.com | en unverified / 0 | — | — | — | 0 |
| cp24.com | en unverified / 0 | 3867 | 3865 | 2026-04-20 → 2026-12-26 | 61 |
| crashnews.abellawfirm.com | en verified_english / 1 | 498 | 498 | 2026-01-06 → 2026-12-24 | 10 |
| crosstimbersgazette.com | en verified_english / 1 | 1598 | 1598 | 2026-01-01 → 2026-12-27 | 14 |
| cw34.com | en unverified / 0 | 741 | 740 | 2026-04-15 → 2026-12-26 | 0 |
| daidoanket.vn | vi active / 1 | 11445 | 11445 | 2026-01-01 → 2026-12-26 | 100 |
| dailybulletin.com | en unverified / 0 | 31912 | 31912 | 2026-01-01 → 2026-12-26 | 224 |
| dailydispatch.com | en verified_english / 1 | 2709 | 2708 | 2026-01-07 → 2026-12-18 | 12 |
| dailyexcelsior.com | en unverified / 0 | 3810 | 3808 | 2026-01-01 → 2026-12-27 | 50 |
| dailynews.com | en unverified / 0 | 31889 | 31889 | 2026-01-01 → 2026-12-26 | 219 |
| dailypioneer.com | en unverified / 0 | 9759 | 9758 | 2026-01-01 → 2026-12-27 | 382 |
| dailystar.co.uk | en verified_english / 1 | 8276 | 8275 | 2026-07-02 → 2026-12-27 | 165 |
| dangcongsan.org.vn | vi unverified / 0 | — | — | — | 0 |
| dantri.com.vn | vi active / 2 | 19528 | 19528 | 2026-01-01 → 2026-12-27 | 567 |
| dayton247now.com | en unverified / 0 | 640 | 639 | 2026-09-10 → 2026-12-26 | 0 |
| deccanchronicle.com | en verified_english / 1 | 1717 | 1716 | 2026-11-25 → 2026-12-27 | 440 |
| delta-optimist.com | en verified_english / 1 | 97 | 95 | 2026-10-26 → 2026-12-01 | 0 |
| denverpost.com | en unverified / 0 | 15048 | 15048 | 2026-01-01 → 2026-12-26 | 109 |
| desmoinesregister.com | en unverified / 0 | — | — | — | 0 |
| doanhnghiepcuocsong.vn | vi active / 3 | 3449 | 3449 | 2026-01-03 → 2026-12-27 | 362 |
| docnhanh.vn | vi active / 2 | 10193 | 10193 | 2026-01-01 → 2026-12-27 | 187 |
| doisongphapluat.com.vn | vi unverified / 0 | 10134 | 10134 | 2026-01-01 → 2026-12-27 | 400 |
| dublinlive.ie | en verified_english / 1 | 6988 | 6986 | 2026-01-01 → 2026-12-24 | 2 |
| en.vijesti.me | en unverified / 0 | 41 | 37 | 2026-07-11 → 2026-11-28 | 0 |
| english.gujaratsamachar.com | en unverified / 0 | 1768 | 1727 | 2026-01-07 → 2026-12-27 | 98 |
| english.nepalnews.com | en verified_english / 1 | 99 | 74 | 2026-11-27 → 2026-12-27 | 140 |
| english.ratopati.com | en verified_english / 1 | 196 | 191 | 2026-11-27 → 2026-12-27 | 30 |
| eva.vn | vi unverified / 0 | 8946 | 8946 | 2026-01-01 → 2026-12-27 | 81 |
| exploreclarion.com | en unverified / 0 | 3553 | 3530 | 2026-01-01 → 2026-12-27 | 10 |
| explorejeffersonpa.com | en verified_english / 1 | 4674 | 4673 | 2026-01-01 → 2026-12-27 | 39 |
| expressandstar.com | en verified_english / 1 | 1117 | 1117 | 2026-11-27 → 2026-12-27 | 325 |
| fallriverreporter.com | en verified_english / 1 | 129 | 126 | 2026-01-03 → 2026-12-27 | 20 |
| farminglife.com | en verified_english / 1 | 84 | 84 | 2026-11-25 → 2026-12-25 | 11 |
| fcfreepresspa.com | en verified_english / 1 | 1489 | 1489 | 2026-01-10 → 2026-12-27 | 78 |
| fox10tv.com | en unverified / 0 | 864 | 862 | 2026-07-07 → 2026-12-27 | 17 |
| fox13news.com | en verified_english / 1 | 10204 | 10204 | 2026-01-02 → 2026-12-27 | 25 |
| fox17.com | en unverified / 0 | 536 | 534 | 2026-06-26 → 2026-12-26 | 0 |
| fox5ny.com | en verified_english / 7 | 2611 | 2610 | 2026-01-01 → 2026-12-27 | 91 |
| fox5vegas.com | en unverified / 0 | 816 | 812 | 2026-11-21 → 2026-12-27 | 24 |
| foxcarolina.com | en unverified / 0 | 807 | 804 | 2026-07-07 → 2026-12-27 | 14 |
| foxsanantonio.com | en unverified / 0 | 486 | 485 | 2026-09-14 → 2026-12-26 | 0 |
| fr.laodong.vn | vi foreign_language / 0 | — | — | — | 0 |
| freepressjournal.in | en verified_english / 1 | 12885 | 12883 | 2026-06-16 → 2026-12-27 | 655 |
| gazettelive.co.uk | en verified_english / 1 | 7743 | 7742 | 2026-01-01 → 2026-12-27 | 35 |
| giadinh.suckhoedoisong.vn | vi active / 1 | 9715 | 9715 | 2026-01-01 → 2026-12-27 | 203 |
| gocnhinphaply.nguoiduatin.vn | vi active / 3 | 6123 | 6123 | 2026-01-01 → 2026-12-27 | 123 |
| goerie.com | en unverified / 0 | — | — | — | 0 |
| greensboro.com | en unverified / 0 | 279 | 278 | 2026-11-20 → 2026-12-26 | 0 |
| greenspans-law.com | en verified_english / 1 | 363 | 363 | 2026-02-04 → 2026-12-21 | 50 |
| gulfcoastnewsnow.com | en unverified / 0 | 109 | 68 | 2026-11-28 → 2026-12-27 | 17 |
| hangthat.thuonghieucongluan.com.vn | vi unverified / 0 | 128 | 128 | 2026-11-28 → 2026-12-27 | 0 |
| hawaiinewsnow.com | en unverified / 0 | 862 | 858 | 2026-11-22 → 2026-12-27 | 26 |
| hebrides-news.com | en unverified / 0 | 40 | 0 | — | 0 |
| hindustantimes.com | en verified_english / 8 | 16361 | 16360 | 2026-03-01 → 2026-12-27 | 1698 |
| home.vn | vi unverified / 0 | 395 | 395 | 2026-01-01 → 2026-12-23 | 0 |
| hometownstation.com | en verified_english / 1 | 4757 | 4755 | 2026-01-01 → 2026-12-27 | 39 |
| hoodline.com | en verified_english / 1 | 309 | 300 | 2026-11-28 → 2026-12-27 | 50 |
| hulldailymail.co.uk | en verified_english / 1 | 7361 | 7360 | 2026-01-01 → 2026-12-27 | 25 |
| ictnews.vietnamnet.vn | vi unverified / 0 | — | — | — | 0 |
| iharare.com | en verified_english / 1 | 4126 | 4125 | 2026-01-03 → 2026-12-26 | 66 |
| illawarramercury.com.au | en verified_english / 1 | 4454 | 4438 | 2026-01-02 → 2026-12-27 | 29 |
| independent.co.uk | en verified_english / 2 | 9525 | 9523 | 2026-01-01 → 2026-12-27 | 336 |
| indiatoday.in | en verified_english / 9 | 1264 | 1263 | 2026-06-06 → 2026-12-26 | 302 |
| irishmirror.ie | en verified_english / 1 | 7715 | 7713 | 2026-01-01 → 2026-12-27 | 76 |
| irishtimes.com | en unverified / 0 | 7063 | 7060 | 2026-07-01 → 2026-12-27 | 81 |
| ja.laodong.vn | vi foreign_language / 0 | — | — | — | 0 |
| jgmarkslaw.com | en unverified / 0 | 34 | 2 | 2026-12-22 → 2026-12-22 | 0 |
| juneauindependent.com | en verified_english / 1 | 3772 | 3766 | 2026-01-01 → 2026-12-27 | 20 |
| kashmirlife.net | en verified_english / 1 | 429 | 427 | 2026-01-01 → 2026-12-27 | 267 |
| katu.com | en unverified / 0 | 495 | 493 | 2026-06-26 → 2026-12-26 | 0 |
| katv.com | en unverified / 0 | 555 | 553 | 2026-10-09 → 2026-12-26 | 0 |
| kbhbradio.com | en verified_english / 1 | 437 | 436 | 2026-01-03 → 2026-12-27 | 100 |
| kcci.com | en unverified / 0 | 116 | 75 | 2026-11-28 → 2026-12-27 | 15 |
| kcra.com | en unverified / 0 | 134 | 93 | 2026-11-28 → 2026-12-27 | 21 |
| kenh14.vn | vi active / 1 | 8777 | 8777 | 2026-01-01 → 2026-12-27 | 60 |
| keyc.com | en unverified / 0 | 671 | 669 | 2026-08-30 → 2026-12-27 | 1 |
| kgns.tv | en unverified / 0 | 699 | 696 | 2026-11-22 → 2026-12-27 | 12 |
| khaleejtimes.com | en verified_english / 9 | 6493 | 6492 | 2026-02-20 → 2026-12-27 | 354 |
| khoahocdoisong.vn | vi active / 1 | 12793 | 12793 | 2026-01-01 → 2026-12-27 | 50 |
| khq.com | en unverified / 0 | 301 | 301 | 2026-01-13 → 2026-12-25 | 0 |
| kienthuc.net.vn | vi active / 2 | 29266 | 29266 | 2026-01-01 → 2026-12-27 | 94 |
| kiprinform.com | en language_unverified / 0 | 7024 | 7023 | 2026-01-03 → 2026-12-27 | 161 |
| kjzz.com | en unverified / 0 | 682 | 681 | 2026-02-27 → 2026-12-26 | 0 |
| kkco11news.com | en unverified / 0 | 330 | 327 | 2026-11-22 → 2026-11-29 | 0 |
| kktv.com | en unverified / 0 | 374 | 370 | 2026-11-22 → 2026-11-29 | 0 |
| kltv.com | en unverified / 0 | 825 | 819 | 2026-01-06 → 2026-12-27 | 8 |
| kmvt.com | en unverified / 0 | 363 | 360 | 2026-11-22 → 2026-11-29 | 0 |
| kmyu.tv | en unverified / 0 | 649 | 648 | 2026-11-13 → 2026-12-26 | 0 |
| ko.laodong.vn | vi foreign_language / 0 | — | — | — | 0 |
| kob.com | en verified_english / 1 | 3148 | 3147 | 2026-01-01 → 2026-12-27 | 27 |
| kplctv.com | en unverified / 0 | 788 | 785 | 2026-07-07 → 2026-12-27 | 13 |
| kptv.com | en unverified / 0 | 738 | 735 | 2026-11-22 → 2026-12-27 | 11 |
| krcgtv.com | en unverified / 0 | 589 | 587 | 2026-10-09 → 2026-12-27 | 0 |
| ksat.com | en verified_english / 8 | 395 | 394 | 2026-02-09 → 2026-12-27 | 80 |
| ksla.com | en unverified / 0 | 752 | 750 | 2026-07-07 → 2026-12-27 | 5 |
| ktre.com | en unverified / 0 | 725 | 721 | 2026-01-06 → 2026-12-27 | 5 |
| kutv.com | en unverified / 0 | 431 | 430 | 2026-10-20 → 2026-12-26 | 0 |
| kxii.com | en unverified / 0 | 673 | 670 | 2026-11-22 → 2026-12-27 | 5 |
| kxly.com | en unverified / 0 | 390 | 390 | 2026-01-01 → 2026-12-26 | 0 |
| ky3.com | en unverified / 0 | 811 | 808 | 2026-11-10 → 2026-12-27 | 17 |
| laodong.vn | vi unverified / 0 | — | — | — | 0 |
| latestly.com | en unverified / 0 | — | — | — | 0 |
| lawtext.in | en unverified / 0 | 2 | 0 | — | 0 |
| lecourrier.vn | vi foreign_language / 0 | — | — | — | 63 |
| legit.ng | en verified_english / 1 | 3326 | 3325 | 2026-01-01 → 2026-12-27 | 151 |
| lifestyle.zingnews.vn | vi active / 1 | 50 | 50 | — | 0 |
| limerickleader.ie | en verified_english / 1 | 218 | 218 | 2026-11-27 → 2026-12-27 | 42 |
| limerickpost.ie | en verified_english / 1 | 4179 | 4178 | 2026-01-01 → 2026-12-27 | 43 |
| live5news.com | en unverified / 0 | 794 | 792 | 2026-07-07 → 2026-12-27 | 11 |
| local21news.com | en unverified / 0 | 504 | 502 | 2026-06-15 → 2026-12-26 | 0 |
| longislandpress.com | en verified_english / 1 | 3084 | 3083 | 2026-01-01 → 2026-12-27 | 36 |
| loveballymena.online | en verified_english / 1 | 1523 | 1522 | 2026-01-01 → 2026-12-26 | 20 |
| m.tinnhanhchungkhoan.vn | vi active / 1 | 211 | 211 | 2026-11-27 → 2026-12-27 | 50 |
| mcall.com | en unverified / 0 | 57193 | 57193 | 2026-01-01 → 2026-12-26 | 374 |
| metro.co.uk | en verified_english / 5 | 8366 | 8365 | 2026-09-14 → 2026-12-27 | 175 |
| metrolaw.com | en verified_english / 1 | 809 | 807 | 2026-01-01 → 2026-12-25 | 0 |
| mocoshow.com | en verified_english / 1 | 7288 | 7287 | 2026-01-01 → 2026-12-27 | 78 |
| moneycontrol.com | en verified_english / 1 | 1479 | 1439 | 2026-07-30 → 2026-12-27 | 320 |
| montrealgazette.com | en unverified / 0 | 5858 | 5857 | 2026-01-01 → 2026-12-27 | 177 |
| mundoamerica.com | en verified_english / 1 | 26 | 25 | 2026-11-24 → 2026-12-23 | 2 |
| myhorrynews.com | en unverified / 0 | 263 | 263 | 2026-01-23 → 2026-12-25 | 0 |
| nbcmontana.com | en unverified / 0 | 481 | 480 | 2026-10-20 → 2026-12-26 | 0 |
| nemoskva.net | en language_unverified / 0 | 4492 | 4491 | 2026-01-01 → 2026-12-27 | 100 |
| neoskosmos.com | en unverified / 0 | — | — | — | 0 |
| newportdispatch.com | en verified_english / 2 | 8947 | 8945 | 2026-01-13 → 2026-12-27 | 125 |
| news.corksafetyalerts.com | en verified_english / 1 | 4624 | 4624 | 2026-01-01 → 2026-12-27 | 15 |
| news.ssbcrack.com | en verified_english / 2 | 64 | 63 | 2026-11-28 → 2026-12-01 | 800 |
| news.stv.tv | en verified_english / 1 | 5464 | 5461 | 2026-01-01 → 2026-12-27 | 102 |
| news3lv.com | en unverified / 0 | 354 | 352 | 2026-05-08 → 2026-12-26 | 0 |
| news4sanantonio.com | en unverified / 0 | 365 | 364 | 2026-10-21 → 2026-12-26 | 0 |
| nghean24h.vn | vi unverified / 0 | 116 | 116 | 2026-12-24 → 2026-12-27 | 100 |
| nguoidothi.net.vn | vi unverified / 0 | — | — | — | 0 |
| nguoiduatin.vn | vi active / 3 | 11101 | 11101 | 2026-01-01 → 2026-12-27 | 174 |
| noivuxahoi.dantri.com.vn | vi active / 3 | 977 | 977 | 2026-01-02 → 2026-12-26 | 180 |
| northantstelegraph.co.uk | en verified_english / 1 | 157 | 157 | 2026-11-25 → 2026-12-26 | 12 |
| northernirelandworld.com | en verified_english / 1 | 196 | 196 | 2026-11-25 → 2026-12-27 | 14 |
| northernnewsnow.com | en unverified / 0 | 709 | 707 | 2026-11-21 → 2026-12-27 | 2 |
| northumberlandgazette.co.uk | en verified_english / 1 | 144 | 144 | 2026-11-19 → 2026-12-26 | 13 |
| nottinghampost.com | en verified_english / 1 | 7812 | 7811 | 2026-01-02 → 2026-12-27 | 36 |
| nwitimes.com | en unverified / 0 | 114 | 114 | 2026-02-13 → 2026-12-26 | 0 |
| nz.news.yahoo.com | en unverified / 0 | 31 | 31 | 2026-11-19 → 2026-11-28 | 0 |
| oberonreview.com.au | en verified_english / 1 | 1172 | 1171 | 2026-01-02 → 2026-12-24 | 20 |
| okehampton-today.co.uk | en verified_english / 1 | 60 | 54 | 2026-05-22 → 2026-12-27 | 4 |
| onmanorama.com | en verified_english / 4 | 5884 | 5883 | 2026-03-23 → 2026-12-27 | 103 |
| pacificattorneygroup.com | en unverified / 0 | 4 | 4 | 2026-10-01 → 2026-10-01 | 0 |
| patch.com | en unverified / 0 | 9800 | 9798 | 2026-01-01 → 2026-12-27 | 139 |
| phunumoi.net.vn | vi active / 1 | 992 | 992 | 2026-11-27 → 2026-12-26 | 452 |
| pressenterprise.com | en unverified / 0 | 31960 | 31960 | 2026-01-01 → 2026-12-26 | 225 |
| punchng.com | en verified_english / 1 | 101 | 100 | 2026-11-21 → 2026-12-01 | 0 |
| qdnd.vn | vi unverified / 0 | 9160 | 9160 | 2026-09-24 → 2026-12-27 | 0 |
| radiokerry.ie | en verified_english / 1 | 5328 | 5326 | 2026-01-15 → 2026-12-27 | 30 |
| radiotamazuj.org | en verified_english / 1 | 5154 | 5153 | 2026-01-01 → 2026-12-26 | 12 |
| reflector.com | en unverified / 0 | 1386 | 1386 | 2026-01-01 → 2026-12-26 | 0 |
| renfrewshire24.co.uk | en verified_english / 1 | 1805 | 1805 | 2026-01-21 → 2026-12-27 | 10 |
| richmond-news.com | en verified_english / 1 | 98 | 96 | 2026-10-30 → 2026-12-01 | 0 |
| riverreporter.com | en unverified / 0 | 40 | 40 | 2026-02-07 → 2026-11-27 | 0 |
| rlsmedia.com | en unverified / 0 | 31 | 30 | 2026-01-01 → 2026-11-27 | 0 |
| sanfernandosun.com | en verified_english / 1 | 1726 | 1726 | 2026-01-01 → 2026-12-24 | 28 |
| severeinjurylawyers.com | en verified_english / 1 | 285 | 282 | 2026-01-01 → 2026-11-29 | 10 |
| seymourtelegraph.com.au | en unverified / 0 | 41 | 40 | 2026-04-13 → 2026-11-28 | 0 |
| socialnews.xyz | en verified_english / 1 | 9287 | 9285 | 2026-11-28 → 2026-12-27 | 1000 |
| sports.yahoo.com | en verified_english / 1 | 12938 | 12937 | 2026-10-18 → 2026-12-27 | 7000 |
| srpske.rs | en language_unverified / 0 | 9835 | 9834 | 2026-05-25 → 2026-12-18 | 30 |
| standardmedia.co.ke | en verified_english / 7 | 952 | 938 | 2026-05-10 → 2026-12-27 | 361 |
| suckhoedoisong.vn | vi active / 2 | 10665 | 10665 | 2026-01-01 → 2026-12-27 | 214 |
| sussexexpress.co.uk | en verified_english / 1 | 433 | 433 | 2026-11-27 → 2026-12-27 | 35 |
| sydenhamcurrent.ca | en verified_english / 1 | 4936 | 4935 | 2026-01-01 → 2026-12-26 | 50 |
| talksport.com | en verified_english / 1 | 233 | 231 | 2026-11-26 → 2026-12-01 | 0 |
| tavistock-today.co.uk | en verified_english / 1 | 65 | 59 | 2026-05-22 → 2026-12-27 | 4 |
| tcpalm.com | en unverified / 0 | — | — | — | 0 |
| tech.zingnews.vn | vi alias / 0 | — | — | — | 0 |
| techz.vn | vi unverified / 0 | — | — | — | 0 |
| thanhnien.vn | vi active / 3 | 15093 | 15093 | 2026-01-01 → 2026-12-27 | 511 |
| thanhnienviet.vn | vi active / 1 | 10304 | 10304 | 2026-01-01 → 2026-12-27 | 92 |
| thebaynet.com | en unverified / 0 | — | — | — | 0 |
| theglobalfilipinomagazine.com | en verified_english / 1 | 949 | 948 | 2026-01-02 → 2026-12-27 | 78 |
| thehansindia.com | en verified_english / 1 | 7929 | 7928 | 2026-01-01 → 2026-12-27 | 1840 |
| thehindu.com | en verified_english / 1 | 1756 | 1754 | 2026-04-17 → 2026-12-27 | 645 |
| thenevadaglobe.com | en verified_english / 1 | 1228 | 1226 | 2026-01-02 → 2026-12-27 | 14 |
| thenews.com.pk | en verified_english / 9 | 826 | 825 | 2026-06-10 → 2026-12-01 | 0 |
| thenightly.com.au | en verified_english / 1 | 8519 | 8518 | 2026-01-01 → 2026-12-27 | 101 |
| thenorthernstar.ng | en unverified / 0 | — | — | — | 0 |
| theoaklandpress.com | en unverified / 0 | 16779 | 16779 | 2026-01-01 → 2026-12-26 | 107 |
| theolivepress.es | en verified_english / 1 | 4901 | 4901 | 2026-01-01 → 2026-12-27 | 32 |
| theoutlookonline.com | en verified_english / 1 | 2221 | 2220 | 2026-01-01 → 2026-12-25 | 10 |
| theshaderoom.com | en verified_english / 1 | 3072 | 3071 | 2026-01-02 → 2026-12-27 | 34 |
| thesun.ie | en verified_english / 1 | 31 | 30 | 2026-11-28 → 2026-12-01 | 0 |
| thesun.ng | en verified_english / 1 | 1476 | 1475 | 2026-01-01 → 2026-12-27 | 677 |
| thieuhoa.thanhhoa.gov.vn | vi unverified / 0 | — | — | — | 0 |
| tienphong.vn | vi active / 3 | 21589 | 21589 | 2026-01-01 → 2026-12-27 | 452 |
| timeslive.co.za | en unverified / 0 | 1 | 0 | — | 28 |
| timesofindia.indiatimes.com | en unverified / 0 | 8528 | 8514 | 2026-11-27 → 2026-12-27 | 659 |
| tmz.com | en verified_english / 1 | 10273 | 10271 | 2026-02-14 → 2026-12-27 | 43 |
| todaysnorthumberland.ca | en verified_english / 1 | 8183 | 8182 | 2026-01-01 → 2026-12-27 | 13 |
| triblive.com | en verified_english / 1 | 146 | 143 | 2026-10-01 → 2026-12-27 | 255 |
| tuko.co.ke | en verified_english / 1 | 1270 | 1266 | 2026-01-01 → 2026-12-27 | 135 |
| tuoitre.vn | vi active / 3 | 14089 | 14089 | 2026-01-01 → 2026-12-27 | 419 |
| turnto10.com | en unverified / 0 | 309 | 308 | 2026-10-09 → 2026-12-26 | 0 |
| ua.news | en unverified / 0 | 8098 | 8097 | 2026-01-01 → 2026-12-26 | 1453 |
| uk.news.yahoo.com | en verified_english / 1 | 11279 | 11278 | 2026-01-01 → 2026-12-27 | 1043 |
| ullaw.ca | en verified_english / 1 | 3759 | 3759 | 2026-01-01 → 2026-12-27 | 143 |
| unfilteredwithkiran.com | en unverified / 0 | 1090 | 1090 | 2026-01-05 → 2026-12-25 | 10 |
| uppermichiganssource.com | en unverified / 0 | 754 | 752 | 2026-09-30 → 2026-12-27 | 1 |
| usa.streetsblog.org | en verified_english / 1 | 783 | 782 | 2026-01-01 → 2026-12-24 | 7 |
| usatoday.com | en unverified / 0 | — | — | — | 0 |
| vietnam.vn | vi unverified / 0 | 32550 | 32550 | 2026-01-13 → 2026-12-27 | 11016 |
| vietnamnet.vn | vi active / 1 | 11878 | 11878 | 2026-01-09 → 2026-12-27 | 1331 |
| vietnamplus.vn | vi active / 3 | 15997 | 15997 | 2026-01-01 → 2026-12-27 | 265 |
| vnexpress.net | vi active / 2 | 550 | 550 | 2026-10-30 → 2026-12-27 | 120 |
| voh.com.vn | vi unverified / 0 | 7918 | 7918 | 2026-02-28 → 2026-12-27 | 238 |
| vovgiaothong.vn | vi active / 1 | 1632 | 1632 | 2026-10-15 → 2026-12-27 | 5 |
| vtcnews.vn | vi active / 1 | 11015 | 11015 | 2026-02-01 → 2026-12-27 | 304 |
| vtv.vn | vi active / 2 | 8447 | 8447 | 2026-01-01 → 2026-12-27 | 221 |
| vtvgo.vn | vi unverified / 0 | — | — | — | 0 |
| wabi.tv | en unverified / 0 | 761 | 759 | 2026-11-21 → 2026-12-27 | 11 |
| wach.com | en unverified / 0 | 375 | 374 | 2026-10-12 → 2026-12-26 | 0 |
| walb.com | en unverified / 0 | 741 | 739 | 2026-07-07 → 2026-12-27 | 18 |
| walesonline.co.uk | en verified_english / 1 | 8186 | 8184 | 2026-09-17 → 2026-12-27 | 185 |
| wbaltv.com | en unverified / 0 | 74 | 33 | 2026-11-28 → 2026-12-27 | 9 |
| wbay.com | en unverified / 0 | 821 | 818 | 2026-11-22 → 2026-12-27 | 6 |
| wbrc.com | en unverified / 0 | 754 | 750 | 2026-11-21 → 2026-12-27 | 16 |
| wbtv.com | en unverified / 0 | 770 | 766 | 2026-11-22 → 2026-12-27 | 8 |
| wbtw.com | en verified_english / 2 | 166 | 165 | 2026-10-27 → 2026-12-27 | 27 |
| wcax.com | en unverified / 0 | 850 | 845 | 2026-06-19 → 2026-12-27 | 19 |
| wcjb.com | en unverified / 0 | 741 | 736 | 2026-11-22 → 2026-12-27 | 3 |
| wcti12.com | en unverified / 0 | 406 | 404 | 2026-10-20 → 2026-12-26 | 0 |
| wctv.tv | en unverified / 0 | 717 | 715 | 2026-11-22 → 2026-12-27 | 14 |
| wdam.com | en unverified / 0 | 767 | 765 | 2026-07-07 → 2026-12-27 | 13 |
| wdrbwave.com | en unverified / 0 | 807 | 804 | 2026-11-22 → 2026-12-27 | 2 |
| wdwnt.com | en verified_english / 1 | 10118 | 10117 | 2026-01-01 → 2026-12-27 | 100 |
| weartv.com | en unverified / 0 | 250 | 249 | 2026-10-20 → 2026-12-26 | 0 |
| wect.com | en unverified / 0 | 753 | 748 | 2026-11-10 → 2026-12-27 | 1 |
| wesh.com | en unverified / 0 | 146 | 105 | 2026-11-28 → 2026-12-27 | 23 |
| westernadvocate.com.au | en verified_english / 1 | 2569 | 2549 | 2026-01-01 → 2026-12-24 | 20 |
| wgal.com | en unverified / 0 | 127 | 85 | 2026-11-28 → 2026-12-27 | 17 |
| wgem.com | en unverified / 0 | 737 | 734 | 2026-11-22 → 2026-12-27 | 7 |
| whec.com | en verified_english / 1 | 4137 | 4136 | 2026-01-02 → 2026-12-27 | 44 |
| whky.com | en unverified / 0 | 2738 | 2738 | 2026-05-16 → 2026-12-26 | 10 |
| who13.com | en verified_english / 1 | 185 | 184 | 2026-11-27 → 2026-12-27 | 24 |
| wibc.com | en verified_english / 1 | 5770 | 5769 | 2026-01-01 → 2026-12-26 | 30 |
| wibw.com | en unverified / 0 | 797 | 793 | 2026-11-21 → 2026-12-27 | 7 |
| wisconsinrightnow.com | en verified_english / 1 | 438 | 436 | 2026-01-09 → 2026-12-25 | 63 |
| wistv.com | en unverified / 0 | 806 | 801 | 2026-07-07 → 2026-12-27 | 9 |
| witn.com | en unverified / 0 | 808 | 806 | 2026-11-21 → 2026-12-27 | 8 |
| wjcl.com | en unverified / 0 | 124 | 83 | 2026-11-28 → 2026-12-27 | 15 |
| wjla.com | en unverified / 0 | 225 | 224 | 2026-10-09 → 2026-12-26 | 0 |
| wkyt.com | en unverified / 0 | 901 | 894 | 2026-11-22 → 2026-12-27 | 22 |
| wlky.com | en unverified / 0 | 111 | 70 | 2026-11-28 → 2026-12-27 | 18 |
| wmbfnews.com | en unverified / 0 | 718 | 716 | 2026-09-28 → 2026-12-27 | 12 |
| wmur.com | en unverified / 0 | 101 | 60 | 2026-11-28 → 2026-12-27 | 16 |
| wnyt.com | en verified_english / 1 | 4077 | 4076 | 2026-01-02 → 2026-12-27 | 23 |
| worthingherald.co.uk | en unverified / 0 | — | — | — | 0 |
| wsaz.com | en unverified / 0 | 706 | 700 | 2026-05-13 → 2026-12-27 | 9 |
| wsmv.com | en unverified / 0 | 872 | 869 | 2026-10-09 → 2026-12-27 | 15 |
| wtae.com | en unverified / 0 | 100 | 59 | 2026-11-28 → 2026-12-27 | 10 |
| wtoc.com | en unverified / 0 | 894 | 892 | 2026-07-07 → 2026-12-27 | 15 |
| wtva.com | en unverified / 0 | 750 | 748 | 2026-07-07 → 2026-12-27 | 4 |
| wtvy.com | en unverified / 0 | 643 | 641 | 2026-11-22 → 2026-12-27 | 3 |
| wvtm13.com | en unverified / 0 | 75 | 34 | 2026-11-28 → 2026-12-27 | 11 |
| wwaytv3.com | en verified_english / 1 | 274 | 260 | 2026-01-01 → 2026-12-27 | 20 |
| wxii12.com | en unverified / 0 | 101 | 59 | 2026-11-28 → 2026-12-27 | 14 |
| wyff4.com | en unverified / 0 | 109 | 67 | 2026-11-28 → 2026-12-27 | 17 |
| xanhx.vn | vi unverified / 0 | 2663 | 2663 | 2026-01-01 → 2026-12-25 | 229 |
| yahoo.com | en unverified / 0 | 12571 | 12555 | 2026-08-17 → 2026-12-27 | 1000 |
| yen.com.gh | en verified_english / 1 | 1525 | 1524 | 2026-01-01 → 2026-12-27 | 35 |
| yoursourceone.com | en unverified / 0 | 345 | 345 | 2026-01-02 → 2026-12-25 | 0 |

</details>

## Thẩm định để thiết kế báo cáo sau này

### Danh mục hình và bảng có thể khai thác

| Tư liệu | Cách sử dụng | Phạm vi ghi dưới hình |
|---|---|---|
| Bốn sơ đồ Mermaid trong hồ sơ | Chọn theo câu hỏi logic, bố trí, đường dữ liệu hoặc điều kiện khởi động | Mã b10187c, cấu hình Compose [E007] |
| Bảng nguồn và ví dụ Tiền Phong | Minh họa chuyển đơn vị quan sát → bài → vụ | Snapshot local 18/11, ID rút gọn [E005–E006] |
| phase_00_data_analysis/reports/phase_0_1/ gồm sites.png, months.png, load.png, space.png, events.png | Đối chiếu với bảng domain và khảo sát tải trước khi dùng | Kiểm kê ngày 27/12 [E018], nguồn không phủ đều |
| phase_01_storage/reports/phase_1/ gồm formats.png, filesystems.png, layouts.png | So byte, tốc độ và số tệp theo phạm vi đọc | Ghi codec, nhóm đo và RF [E405] |
| phase_1_fault/access.png, recovery.png và phase_1_final/reads.png trong cùng reports | Quan hệ giữa replica và retry | Một DataNode lỗi trong Docker [E406–E407] |
| Bảng dữ liệu, lineage, cấu hình và ma trận đo trong hồ sơ | Tự vẽ độ trễ theo client cạnh tỷ lệ stale, hoặc chi phí đọc theo cửa sổ | Tách phép thử từng thành phần và cả hệ thống [E410–E417]. Các đường dẫn phase ở trên tính từ benchmarks/. |

### Khoảng trống, mâu thuẫn và câu hỏi cần xác nhận

| Vấn đề | Cách xử lý hiện tại | Câu hỏi cho nhóm |
|---|---|---|
| Đề cương, rubric và phân công [E002] | Giữ WBS như tài liệu nhóm. | Có văn bản yêu cầu cuối kỳ, mẫu và bảng công việc thực hoàn thành đã được xác nhận không? |
| Biên bản viết trước merge và trạng thái máy live [E007, E015] | Mốc Git xác nhận merge, trạng thái triển khai chưa xác định. | Image digest, commit, cấu hình override, số host, replica và checkpoint nào đang chạy? |
| Registry Anh 204 so với 217, quyền dùng lại [E004] | Giữ hai mốc. | Có nhật ký thu hồi feed, chính sách cấp phép và thời hạn lưu của từng nguồn không? |
| Kiểm kê Phase 0, khóa v4, snapshot local, Merged [E006, E013, E014, E018] | Tách phạm vi và khóa đếm. | Có thể cung cấp inventory, manifest cuối, status hoàn tất, revision chỉ dữ liệu thật và đối chiếu theo ngày không? |
| Sai số extraction, trùng và matching [E017, E402] | Phân biệt coverage, review và độ đúng. | Có tập nhãn giữ riêng, hướng dẫn gán nhãn, người phân xử và mẫu liên ngôn ngữ không? |
| Khôi phục và độ tươi sau refactor [E416–E418] | Giữ kết quả cũ theo cấu hình gốc. | Có raw logs B1/B2/B4/B7, lịch backup thật, restore ngoài máy và truy vấn trực tiếp Mongo sau merge không? |

**Phân tích học thuật.** Nên đi từ cách định nghĩa một vụ và một lần quan sát đến khóa, phân vùng, điều kiện ghi hợp lệ, cách xử lý lại rồi mới diễn giải truy vấn. HDFS và ORC cho phép phân tích chi phí lưu bản sao và bỏ qua tệp. Cửa sổ và cache liên quan trực tiếp đến chi phí tính lại. Quyết định L2 và tổng hợp thương vong giải thích vì sao số bài, liên kết, review và vụ khác nhau. Cần giải thích khóa và lineage một lần rồi dùng lại khi bàn về replay, tránh mô tả lặp cả pipeline tại từng dịch vụ. Nên dành nhiều chỗ cho đối chứng RF và retry, kết quả B5 về độ tươi, ca 3 bài một vụ và đánh đổi giữa độ phủ với bằng chứng. Chỉ cần nêu ngắn Redis/Kafka cũ, thuật toán ứng viên và harness đã thay thế. Loại khỏi kết luận các tuyên bố về tốc độ vượt trội chung, sử dụng Spark trong batch hiện hành, huấn luyện AI, dự báo tai nạn, số vụ xã hội và chịu lỗi đa máy khi chưa có kiểm chứng tương ứng.

**Đề xuất bổ sung trước khi viết.** Trên stack cô lập cùng commit và tài nguyên cố định, khóa manifest, checksum, model, seed, cờ enrich và thứ tự phát. Đo riêng cold/warm, lặp mỗi cấu hình ít nhất ba lần, công bố cả lần lỗi và phân tán. Gắn mốc thu, publish, nhận, commit, revision trả về và hiển thị để tính P50/P95/P99, số bài/s, độ trễ revision, byte logic/vật lý, CPU-s, RAM đỉnh, I/O và mạng. Thay một yếu tố mỗi lần, giữ tổng tài nguyên khi tăng worker, đánh dấu giới hạn nguồn đơn. Phát tin lặp, trễ, sửa nội dung, ngắt sau commit trước phản hồi và phục hồi volume trên host riêng. Đối chiếu tập ID, băm, liên kết mồ côi, mất dữ liệu và thời gian phục hồi. Với chất lượng, lấy mẫu theo báo, ngôn ngữ, thiếu thân và ca nhiều vụ, tách theo cụm vụ và thời gian, hai người gán nhãn độc lập rồi phân xử. Đo precision/recall/F1 từng lớp, từng trường, từng cặp cùng vụ và tỷ lệ gộp nhầm/tách nhầm, kể cả ca đưa đi review. Các phép đo này chưa được tiến hành trong đợt khảo sát.

**Kết luận thẩm định.** Đủ căn cứ phân tích một hệ thống dữ liệu theo vụ có đường thu, lưu phân tầng, xử lý lai, giao dịch công bố và truy nguyên. Thử nghiệm đã cho thấy tình huống đọc được khi một DataNode lỗi có điều kiện, và tình huống truy vấn thành công nhưng chậm phiên bản. Phạm vi bảo vệ được là cấu hình và tập đo đã ghi. Trạng thái live sau refactor, độ chính xác trên tổng thể và khả năng chịu mất máy vẫn cần bằng chứng.

### Bảng xác nhận độ bao phủ sau kiểm toán

| Nhóm | Độ bao phủ | Căn cứ và giới hạn |
|---|---|---|
| Phạm vi, kiểm kê | Đầy đủ | Kiểm kê toàn bộ danh sách Git tại mốc, tách local, ignored và phụ thuộc ngoài [E001]. |
| A · Học phần | Một phần | Có WBS, thiếu đề chính thức và rubric [E002]. |
| B · Nguồn | Một phần | Có bảng theo miền, kích thước cục bộ và nhịp quan sát. Thiếu quyền sử dụng, lịch liên tục và byte mỗi miền [E003–E006, E018]. |
| C · Kiến trúc | Đầy đủ | Bốn sơ đồ và danh sách dịch vụ ở mức triển khai khai báo [E007–E009]. |
| D · Truyền tải | Đầy đủ | Đường nhận, xác nhận, lỗi, phát lại và giới hạn ngữ nghĩa [E301–E305]. |
| E · Lưu trữ | Một phần | Có schema, khóa, phiên bản và thử lỗi. Retention vận hành và locality thực tế chưa xác minh [E201–E217]. |
| F · Xử lý | Đầy đủ | Hai đường chạy chính, chế độ phụ, lịch và thuật toán ở mức mã [E306–E313]. |
| G · Lineage | Một phần | Nối được một bản thật qua snapshot cũ. Thiếu ID qua toàn stack mới [E006, E216]. |
| H · Vận hành | Một phần | Có trình tự, mạng, tài nguyên và log cũ. Thiếu kiểm tra live [E007–E009]. |
| I · Quyết định | Một phần | Có phương án và phép đo, chưa xác nhận mọi động cơ [E405–E417]. |
| J · Phân tích | Một phần | Có EDA, chỉ tiêu, truy vấn, ví dụ và giới hạn nhãn [E006, E010–E011, E018]. |
| K · Đánh giá | Một phần | Có các họ thử và ma trận tính lại. Thiếu một số workload, mẫu tài nguyên và lặp độc lập [E401–E418]. |
| L · Sản phẩm | Một phần | Truy được hợp đồng API, UI, dữ liệu thật và mô phỏng. Chưa smoke live sau merge [E010–E014]. |
| M · Lịch sử | Một phần | Các mốc có Git, biên bản, thử thất bại và sửa lỗi. Một số log ngoài repo [E015–E017]. |
| Notebook, SQL độc lập | Không tồn tại | Không có tệp .ipynb hoặc .sql tracked ở mốc này. SQL nhúng đã được xét [E001, E205, E210]. |
| Triển khai đa máy và nghiệm thu chính thức | Không thể xác minh | Thiếu inventory host, log live và biên bản chấm [E002, E007]. |
