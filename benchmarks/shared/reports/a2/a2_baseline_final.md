# A2 Incremental Medallion · Baseline vận hành

Ngày kiểm tra 26/12/2026. Nhánh `feat/a2-incremental-medallion`, mốc trước sửa `63fc5b4`. Mục đích là đo được từng thành phần khi thay công nghệ về sau, đồng thời giữ cùng cách nhận dạng bài, ghép vụ và công bố kết quả.

## Sơ đồ

```mermaid
flowchart TD
    C[Crawler RSS · 5 phút] --> B[Bronze Parquet bất biến]
    H[Crawler lịch sử độc lập] --> B
    B --> P[Quét 5 giây · so phiên bản]
    P --> K[Kafka · 1 partition]
    K --> N[Consumer · chuẩn hóa URL, thời gian và nguồn]
    N --> J[(DuckDB Journal · Bronze chuẩn hóa)]
    subgraph Streaming
        J --> F[Lọc và trích xuất bài thay đổi]
        F --> S[Silver stream theo ngày UTC]
        S --> M[MatchingService · 4 giờ]
        M --> A[Tổng hợp theo bằng chứng]
        A --> V[(Provisional Gold)]
    end
    subgraph Batch
        T[Python · 24 giờ] --> W[72 giờ gần nhất hoặc ngày lịch sử cần đối soát]
        J --> W
        S --> D[Khử trùng nội dung]
        W --> D
        D --> X[Dùng lại kết quả hợp lệ hoặc lọc và trích xuất]
        X --> Y[Silver batch theo ngày UTC]
        Y --> G[MatchingService · 72 giờ]
        G --> E[Tổng hợp theo bằng chứng]
        E --> Z[(Canonical Gold)]
    end
    V --> U[Serving · đối chiếu liên kết]
    S --> U
    Z --> U
    U --> R[(Merged DuckDB)]
    R --> I[Snapshot đã đóng và manifest]
    I --> UI[Streamlit]
```

Batch dùng bản Bronze chuẩn hóa đã lưu trong journal. Khi Kafka ngừng, các file mới vẫn nằm ở Bronze nhưng chưa đến Batch. Dịch vụ xử lý trong một tiến trình, có một writer. Chỉ tác vụ crawl RSS chạy ở luồng nền. Số giờ ở hai nhánh là giới hạn tìm ứng viên, độc lập với lịch chạy.

Batch mặc định kiểm tra sau 24 giờ (86.400 giây) khi có dữ liệu cần đối soát. Khoảng cách này tính theo tiến trình, không cố định vào nửa đêm. Cửa sổ ghép Batch vẫn là 72 giờ. Các lệnh đối soát ngay, backfill và phục hồi vẫn có thể chạy trước hạn.

## Hợp đồng dữ liệu

| Thành phần | Đầu vào | Đầu ra và điều kiện |
|---|---|---|
| Crawler | Nguồn RSS hoặc trang lịch sử | Shard Parquet chứa nguồn, tiêu đề, mô tả, URL, ngày đăng, nội dung khi có và thông tin thu thập |
| Producer | Bronze, checkpoint file và phiên bản URL | Kafka JSON gồm `schema_version`, `article`, `bronze_reference`, `bronze_sha256`, `sent_at`. Chỉ chốt phiên bản sau ACK. Tin RSS thiếu body không xóa body đã có |
| Consumer | Message, topic, partition, offset | Journal lưu phiên bản theo nguồn và URL chuẩn, fingerprint, offset và trạng thái. Lỗi định dạng vào quarantine. Cùng offset khác payload bị chặn |
| Streaming | Bản ghi có `stream_dirty` | Silver với `duplicate_status=unchecked`, nhãn và trích xuất. Chỉ nhãn `accident` được xét ghép |
| Batch | Journal và Silver theo thời gian đăng | Kiểm tra bản sao bằng TF-IDF, cosine và bằng chứng. Tái sử dụng kết quả khi khóa, fingerprint và phiên bản xử lý khớp. Bài trùng được giữ dấu ở Silver và loại khỏi Gold |
| Matching | Bài đủ điều kiện, ứng viên cùng vùng thời gian và địa điểm | `new_event`, `matched` hoặc `needs_review`. Cả bài neo và thành viên làm bằng chứng phải nằm trong [t − 4h, t] hoặc [t − 72h, t]. Không có ngoại lệ follow-up |
| Aggregation | Các bài thuộc sự kiện bị tác động | Một bản tổng hợp có bằng chứng. Nhiều nguồn cùng ghi 2 người chết không làm tổng tăng thành 4 |
| Serving | Nền Canonical, các thay đổi đang chờ và liên kết Provisional | Một kho hợp nhất theo khóa bài. Bài chung không đủ để tự động ghép. Nếu đích không được MatchingService xác nhận, chuyển sang review |
| Dashboard | Con trỏ JSON và snapshot bất biến | Đọc một file Gold. Số bài tai nạn gồm bài đã liên kết và bài chờ ghép, khác số vụ. Nhãn `uncertain` thuộc bước lọc |

### Thời gian, bài muộn và sửa dữ liệu

- Thời gian dùng để xếp partition là ngày đăng UTC. Thời gian chụp được dùng để chặn bản cũ ghi đè bản mới. Khi thiếu thông tin chụp, dùng thứ tự Kafka để cho phép sửa ngày đăng lùi lại.
- Streaming xử lý theo thứ tự đăng trong mỗi phần thay đổi. Bài đến trễ không dùng tin tương lai làm ứng viên. Kết quả tạm có thể tách vụ cho tới kỳ đối soát.
- Batch thường đọc [hiện tại − 72 giờ, hiện tại]. Bài cũ hơn đi theo các ngày UTC còn thay đổi, từ sớm đến muộn. Có thể đọc thêm 24 giờ trước làm ngữ cảnh tìm bản sao qua ranh giới ngày. Khi có bài tai nạn muộn, đánh dấu các bài tai nạn có thể bị ảnh hưởng trong 72 giờ tiếp sau. Giới hạn ghép từng bài luôn giữ nguyên.
- Liên kết tới bản gốc đã ra khỏi cửa sổ được giữ khi cả hai phiên bản vẫn còn hợp lệ. Khi bản gốc thay đổi, các bản sao phụ thuộc được đánh dấu lại. Di chuyển ngày đăng cập nhật cả partition cũ và mới. Bài bị loại rời liên kết và hàng chờ hiện hành. Khi mất bài neo, các thành viên còn lại được xét lại.
- Một nhóm mới đến trong 4 giờ có thể nhập thẳng vào vụ Canonical ở bản phục vụ. Batch hoàn tất sẽ đặt lại nền và áp dụng các thay đổi chưa đối soát, kể cả bài mang ngày tương lai. Dashboard không cộng số liệu từ hai kho.

## Cấu trúc lưu trữ

| Vị trí | Hợp đồng |
|---|---|
| `data/bronze/<nguồn>/`, `history_YYYY/<tên miền>/`, `english/rss/`, `english/expanded/` | File đầu vào bất biến. URL chỉ mới phát hiện chưa được xem là bài |
| `data/silver/a2/<run>/{stream,batch}/YYYY-MM-DD.parquet` | Dòng theo `article_key`, nguồn, tiêu đề, mô tả, nội dung, URL, `published_at`, nhãn, trạng thái trùng, địa điểm, ngày xảy ra, phương tiện, thương vong, bằng chứng, fingerprint và phiên bản |
| `data/gold/a2/<run>/state.duckdb` | `raw_articles`, `kafka_messages`, `processing_state` và `runtime_meta`. Theo dõi riêng trạng thái chờ và ngày ghi của từng nhánh |
| `data/gold/a2/<run>/{provisional,canonical}.duckdb` | Các bảng có tiền tố tương ứng cho articles, events, event_articles và match_reviews. Giao dịch kiểm tra số bài, liên kết và review |
| `data/gold/a2/<run>/merged.duckdb` | Kho làm việc của Serving dùng schema canonical. Mã `a2_content` thay đổi cùng giao dịch cập nhật Gold |
| `data_artifacts/a2/<run>/` | `bronze_outbox.json`, `bronze_outbox.duckdb`, `materialization.json`, `metrics.json` |
| `data_artifacts/dashboard_current.json` | Trỏ tới `dashboard_snapshots/<id>/manifest.json` và `gold/merged.duckdb`. Snapshot A2 không yêu cầu `articles.parquet` |

Khi chỉ số liệu ngoài Gold thay đổi, snapshot mới dùng hard link tới bản bất biến cũ nếu hệ thống file hỗ trợ, nếu không thì sao chép. Không tạo hard link tới DB đang ghi. Khi cả kết quả và trạng thái công bố không đổi, không xuất bản lại. Khi nội dung Gold thay đổi vẫn có chi phí sao chép cả file.

<a id="van-hanh"></a>
## Vận hành và khôi phục

Dùng Python 3.10 trở lên, môi trường ảo đã cài dự án theo README. Lần đầu dùng mô hình embedding cần có model cục bộ hoặc cho phép tải model. Các lệnh sau dùng PowerShell từ thư mục gốc.

```powershell
$env:PYTHONPATH = 'src'
$env:PYTHONUTF8 = '1'
docker compose up -d --wait kafka
.venv/Scripts/python.exe -m main
```

Ở terminal khác, chạy `.venv/Scripts/python.exe -m streamlit run src/dashboard/app.py`. Gửi yêu cầu dừng bằng `.venv/Scripts/python.exe -m main --stop`. Kiểm tra `data_artifacts/a2/live_status.json` và đợi writer thoát trước khi mở lại.

| Tình huống | Cách xử lý |
|---|---|
| Chuyển từ layout cũ hoặc processing version không khớp | `.venv/Scripts/python.exe -m main --rebuild --history --once` tạo topic, group và kho mới. Giữ nguyên dữ liệu cũ. Sau đó chạy daemon bình thường |
| Nhập thêm shard lịch sử | Dùng `--history --once` trên thế hệ hiện tại. Dùng `--history` để tiếp tục quét lịch sử khi daemon chạy |
| Muốn thử một đợt RSS | `--crawl-once --once`. Có thể thêm `--no-network-enrichment` để bỏ tải bổ sung |
| Dừng giữa lúc ghi | Khởi động lại cùng thế hệ. Với backfill dùng lại `--history --once`. Không dùng `--rebuild` cho một lần khởi động lại bình thường |
| Mất volume Kafka hoặc offset bị tái sử dụng | Dừng writer. Khôi phục volume đúng với journal hoặc tạo thế hệ mới từ Bronze. Không sửa offset thủ công |
| Crawler đang hoạt động | Đọc `data_artifacts/history_500k/progress.json`. `accepted` gồm cả bộ đệm, `saved` là số đã lưu. Mục tiêu 1 triệu chỉ là giới hạn. Giữ nguyên file checkpoint và tiền tố `backfill500k_` |

Journal ghi payload, phiên bản và offset cùng giao dịch. Thay partition bằng file tạm, rồi cập nhật Gold và checkpoint từng nhánh. Cờ phục hồi phục vụ việc đặt lại nền nếu dừng giữa kỳ đối soát. Luồng liên tục công bố phần Streaming và commit offset trước khi vào Batch. Chế độ drain có thể đợi Batch trước khi commit. Khi có lỗi giữa các kho, lần chạy lại xử lý phần còn chờ. Từng DB có giao dịch riêng. Tính nhất quán trên dashboard dựa vào việc đổi con trỏ sau cùng.

## Đo lường

`metrics.json` theo tiến trình, ghi sau lượt drain hoặc hoạt động nhận tin và đối soát. Thời gian mỗi bước dùng đồng hồ đơn điệu và trừ bước lồng nhau. Số lượt theo bước có thể lớn hơn số bài duy nhất vì một bài đi qua producer, consumer, hai nhánh và Serving. `articles_per_second` dùng số lần thêm hoặc cập nhật chia thời gian tiến trình đo, gồm thời gian chờ. CPU tính từ thời gian CPU của tiến trình, RSS là bộ nhớ ở thời điểm ghi nếu có psutil.

P50 và P95 dùng tối đa 10.000 mốc Kafka gần nhất tới khi Streaming đã xử lý và công bố nếu cần. Chỉ số không bao gồm thời gian từ khi trang báo đăng tới lần crawl, hay lúc trình duyệt vẽ xong. `stream_blocked_ms` là khoảng tiến trình bị chiếm bởi Batch gần nhất. `max_batch_wait_ms` ước lượng phần chờ còn lại từ timestamp của tin đến trong kỳ Batch tới khi kết thúc kỳ đó. Đồng hồ máy gửi cần đồng bộ. Lag đo tại broker so với offset đã xác nhận.

## Chạy kiểm thử độc lập

```powershell
docker run --rm -d --name a2-check -p 127.0.0.1:39092:9092 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:39092 -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 apache/kafka:3.9.1
$env:PYTHONPATH = 'src;tests'
$env:PYTHONUTF8 = '1'
$env:KAFKA_BOOTSTRAP_SERVERS = '127.0.0.1:39092'
$env:A2_TEST_KAFKA = '1'
.venv/Scripts/python.exe -m unittest discover -v -s tests
.venv/Scripts/python.exe scripts/a2_smoke.py
docker stop a2-check
```

Chờ broker sẵn sàng trước khi chạy. Smoke dùng file Bronze có sẵn của ngày 24–25/12/2026, tạo topic riêng, chỉ ghi kho tạm và kiểm tra bằng hàm đọc dashboard. Không chạy các lệnh sản xuất với biến môi trường broker thử nghiệm.

## Kết quả vận hành thử ngày 26/12/2026

### Kiểm tra chức năng

Lần chạy cuối trên thư mục tests hiện có kết thúc trong 201,169 giây. Tổng cộng 491 ca, 486 đạt, 0 lỗi, 5 bỏ qua vì yêu cầu Redis của luồng cũ. Hai ca tích hợp Kafka thật đã chạy. Các bộ benchmark đã bị gỡ khỏi cây làm việc từ trước không nằm trong số này.

| Nhóm | Điều đã kiểm chứng |
|---|---|
| Biên thời gian | Ghi nhận ứng viên qua truy vấn repository thật tại đúng 4 giờ và 72 giờ. Quá biên 1 giây không tự động ghép. Đủ điều kiện thời gian chưa đảm bảo cùng vụ |
| Thứ tự và sửa bài | Đến muộn qua nửa đêm, sửa số tử vong, đổi ngày tiến và lùi, thu hồi bài, giữ bản sao khi cửa sổ trượt |
| Reconciliation | Một bài mới vào đúng vụ Canonical. Một liên kết qua bài chung có neo Canonical quá 4 giờ chuyển review trong DuckDB. Kiểm tra riêng quyết định mâu thuẫn và trường hợp khác đích bằng unit test |
| Phục hồi | Phát lại cùng offset, lỗi khi công bố, lỗi đặt lại nền, mở lại journal, khởi động lại consumer thật giữ đúng offset |
| Không thay đổi | Chạy lại không tạo snapshot, mất checkpoint công bố được nhận diện qua manifest, thêm bài thường dùng lại Gold, kiểm kê Bronze không phụ thuộc catalog |
| Kafka thật | Broker Apache Kafka 3.9.1 độc lập ở cổng 39092. Tin đầu được công bố và ACK trước Batch. Gửi tin thứ hai giữa một lượt Batch thật có chèn 150 ms chờ. Lag từ 1 về 0, offset từ 1 lên 2. Thời gian chặn 1.099,91 ms, phần chờ ước tính của tin thứ hai 836,17 ms |
| Giao diện | Chạy thêm Streamlit AppTest trên snapshot merged riêng trước và sau Batch. Cả hai lần chọn `merged.duckdb`, hiện 1 vụ, 2 tử vong, số bị thương chưa rõ, 1 quốc gia, 1 địa phương |

Hai lỗi phát hiện trong lần chạy đầu đã được sửa. Bài thường đến muộn từng kích hoạt xét lại các vụ cũ. Một kiểm thử giao diện cũ đọc nhầm ô địa phương là số vụ hôm nay sau khi thêm cột quốc gia. Kiểm thử hiện xác nhận cả quốc gia, địa phương và hai hàng thời gian theo nhãn.

### Smoke trên Bronze thật

Dữ liệu lấy từ bốn nguồn, gồm 256 bài tiếng Việt và 256 bài tiếng Anh. Script ưu tiên vài từ khóa tai nạn trước khi lấy mẫu, tắt tải thêm thân bài và dùng cấu hình mô hình mặc định. Đây là phép thử tích hợp có chọn mẫu. Không suy ra tỷ lệ tai nạn của toàn bộ kho hay độ chính xác NLP từ kết quả này.

| Điểm kiểm tra | Kết quả |
|---|---:|
| Bản ghi Bronze đưa qua Kafka | 512 |
| Consumer nhận / thêm / quarantine | 512 / 512 / 0 |
| Silver theo khóa bài | 512 |
| Bản sao nội dung bị loại | 0 |
| Tai nạn / chưa rõ phạm vi / ngoài phạm vi | 18 / 203 / 291 |
| Bài đưa vào Gold trước và sau Batch | 18 / 18 |
| Bài đã ghép / chờ ghép | 4 / 14 |
| Số vụ trước và sau Batch | 4 / 4 |
| Consumer lag cuối lượt | 0 |
| Message phát sinh khi quét lại cùng input | 0 |

Đọc lại snapshot qua `dashboard.data.read_database` xác nhận khóa bài và mã vụ duy nhất. Tổng số liên kết và review bằng số bài Gold. Không có bản sao trong mẫu thật để chứng minh khả năng loại bản sao. Kiểm thử riêng dùng hai bài có cùng nội dung để xác nhận Batch hiệu chỉnh kết quả tạm. Các ca thu hồi bài, sửa ngày, review khi mâu thuẫn và nhiều nguồn cùng nêu một con số thương vong cũng dùng dữ liệu kiểm thử kiểm soát được.

### Thời gian và tài nguyên

[Số đo gốc đã loại nội dung bài báo](a2_smoke_20261226.json). Lượt smoke chạy đồng thời với crawler và kiểm thử khác trên máy Windows. Các giá trị này kiểm tra được việc thu số đo, chưa phải kết quả so sánh công nghệ hay dự báo cho một triệu bài.

| Bước | Giây |
|---|---:|
| Đọc Bronze | 0,022 |
| Kafka Producer / Consumer | 0,829 / 0,522 |
| Chuẩn hóa và giao dịch journal | 40,724 |
| Khử trùng nội dung | 2,160 |
| Lọc | 1,471 |
| Trích xuất | 18,658 |
| Matching / lấy hoặc tạo TextModel | 0,147 / 0,001 |
| Aggregation | 0,075 |
| Ghi Silver / Gold | 0,086 / 2,460 |
| Serving / xuất bản | 0,957 / 0,462 |

- Tổng thời gian đo 69,709 giây, tốc độ 7,345 bài thay đổi/giây. Batch chiếm 3,900 giây trong lượt này. Thời gian Batch bao gồm nhiều bước trong bảng nên không cộng thêm vào tổng.
- P50 là 60,294 giây, P95 là 64,576 giây trên 512 message. Cả lượt được drain và công bố chung. Đây không phải độ trễ khi nhận từng bài lẻ.
- Tiến trình dùng 50,703 giây CPU, tương đương 72,74% của một lõi trong thời gian đo. RSS cuối lượt 678,8 MiB. File merged có 3.682.304 byte.
- 203 bài chưa rõ phạm vi và 14 bài tai nạn chưa ghép là hai hàng chờ khác nhau. Cần kiểm tra thêm bằng nhãn chuẩn trước khi kết luận về chất lượng. Không đổi quy tắc nghiệp vụ để giảm số review.

## Những thay đổi và phạm vi xác nhận

| Vấn đề | Cách xử lý |
|---|---|
| Tin mới đợi Batch đến hạn | Công bố trước, commit trước Batch ở vòng live. Đo thời gian bị chặn và thời gian chờ của tin thực sự đến trong Batch |
| Ghép nhầm qua bài chung | Đối chiếu quyết định dịch vụ với danh sách đích. Trường hợp xung đột, nhiều đích hoặc ngoài cửa sổ phải xem xét |
| Chi phí TF-IDF và embedding | Giữ cache encoder và vector của `events/similarity.py`. Dùng LRU tối đa 32 TextModel theo đúng tập văn bản, model và thư mục cache. Giữ cách chấm điểm trong `events/matching.py` và giới hạn ứng viên trong `events/repository.py` |
| Bản sao xuất hiện lại khi cửa sổ trượt | Giữ quan hệ gốc và bản sao hợp lệ, đối soát lại khi gốc thay đổi |
| Bài muộn hoặc đổi ngày | Sửa thứ tự theo thời điểm chụp, cập nhật partition cũ và mới, đánh dấu bài liên quan cần xem lại |
| Sao chép Gold khi không đổi | Token giao dịch, bỏ công bố lặp, dùng lại snapshot đã đóng, tránh thay partition Batch giống hệt |
| Script phụ thuộc catalog đã bỏ | Inventory quét Bronze và đọc thêm catalog cũ nếu còn. Crawler đọc riêng các shard backfill khi tiếp tục. Tiện ích đọc bài tai nạn dùng payload từ merged. Script dựng lại lịch sử kiểu cũ dừng có hướng dẫn khi gặp A2 |

### Giới hạn còn lại

1. Một tiến trình vẫn không poll Kafka trong một công việc Batch đang chạy. Backfill chia theo ngày nhưng các ngày chạy liên tiếp. Quét lịch sử lớn, enrichment qua mạng và drain dài cũng có thể làm tin mới chờ. Không có cam kết SLA.
2. Thay đổi Gold thật vẫn cần sao chép DB khi đổi nền và khi xuất bản. Cần theo dõi dung lượng các thế hệ lưu trữ. Không có tác vụ tự xóa.
3. Thử nghiệm bao gồm lỗi chèn tại các mốc phục hồi và khởi động lại với Kafka thật. Chưa mô phỏng hỏng ổ, mất đồng thời broker và journal, hoặc khôi phục sau sự cố điện vật lý.
4. Chưa chạy lại toàn bộ Bronze, chưa đo tải dài hạn, chưa so sánh kiến trúc. Mẫu chỉ có 4 sự kiện và ít ứng viên. Chưa đủ cơ sở kết luận hiệu quả cache khi có nhiều ứng viên.
5. Các script legacy dựng dashboard toàn lịch sử chỉ dành cho thế hệ cũ. Không chạy các lệnh publish legacy trên thế hệ merged.

### File thay đổi

- Runtime và xử lý gồm `src/a2/runtime.py`, `producer.py`, `state.py`, `processing.py`, `windows.py`, `gold.py`, `serving.py` và `metrics.py` trong cùng thư mục.
- Crawl và công cụ gồm `scripts/history_inventory.py`, `crawl_history_500k.py`, `run_history_2026.py`, `crawl_accident_bodies.py`, `evaluate_geography.py` và `a2_smoke.py`.
- Kiểm thử gồm `tests/test_a2_incremental.py`, `tests/test_history_2026.py`, `tests/test_bilingual_publication.py`.
- Hướng dẫn và bằng chứng gồm `README.md`, `docs/a2_baseline_final.md`, `docs/a2_smoke_20261226.json`, `docs/a2_live_pipeline.md`, `docs/setup.md`, `docs/flow.md` và `docs/details/streaming.md`.
