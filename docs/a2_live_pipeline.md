# A2 · Từ bài báo đến sự kiện tai nạn

Streaming đưa tin mới lên dashboard ngay sau khi xử lý. Batch kiểm tra lại nội dung và cách ghép sự kiện mỗi 15 phút khi có thay đổi. Ví dụ, hai báo đăng cùng một bản tin cách nhau 6 giờ có thể tạo hai vụ tạm. Batch có thể loại một bản sao hoặc ghép hai bài vào cùng vụ dựa trên bằng chứng. Hai bài cùng nêu 2 người chết không làm tổng tăng thành 4.

## Sơ đồ vận hành

```mermaid
flowchart TD
  RSS[Python RSS · 5 phút] --> B[Bronze Parquet]
  H[Lịch sử theo năm] --> B
  B --> P[Producer · quét 5 giây · kiểm tra phiên bản]
  P --> K[Kafka]
  K --> C[Consumer · chuẩn hóa URL và ngày đăng]
  C --> J[DuckDB journal · bản Bronze chuẩn hóa và offset]
  J --> F[Chỉ bài thay đổi · lọc và trích xuất]
  F --> S[Silver stream · Parquet theo ngày UTC]
  S --> M[MatchingService · 4 giờ trước bài]
  M --> V[Provisional Gold · DuckDB]
  T[Python scheduler · 15 phút] --> D
  J --> D[Đọc cửa sổ 72 giờ hoặc ngày lịch sử cần xử lý]
  S --> D
  D --> X[Khử trùng nội dung · kiểm tra fingerprint và phiên bản]
  X --> A[Lọc và trích xuất lại khi cần]
  A --> Y[Silver batch · Parquet theo ngày UTC]
  Y --> G[MatchingService · tối đa 72 giờ]
  G --> Z[Canonical Gold · DuckDB]
  V --> U[Serving · nền canonical và thay đổi đang chờ]
  S --> U
  Z --> U
  U --> I[Snapshot bất biến và manifest]
  I --> W[Streamlit]
```

## Cách đọc hai nhánh

| Bước | Streaming | Batch |
|---|---|---|
| Đầu vào | Bài mới hoặc thay đổi từ Kafka | Bản Bronze đã chuẩn hóa trong journal và Silver của các ngày liên quan |
| Trùng lặp | Offset, URL chuẩn hóa, nguồn, fingerprint. Nội dung mang trạng thái `unchecked` | Thuật toán khử trùng nội dung hiện có, gồm TF-IDF, cosine và kiểm tra dữ kiện |
| Lọc và trích xuất | Chạy cho bài thay đổi | Dùng lại khi cùng khóa, fingerprint và processing_version. So sánh nội dung sau bổ sung thân bài |
| Thời gian | Từ lúc đăng trừ 4 giờ tới lúc đăng | Cửa sổ chạy thông thường từ hiện tại trừ 72 giờ tới hiện tại. Mỗi bài tìm ứng viên tối đa 72 giờ về trước |
| Đầu ra | Sự kiện tạm hoặc yêu cầu xem xét | Sự kiện đã đối soát hoặc yêu cầu xem xét |

Cả hai nhánh giới hạn cả thời điểm bài neo lẫn thành viên làm bằng chứng. Tham số mở rộng cho tin cập nhật cũng bị giới hạn ở 4 hoặc 72 giờ. Mô hình so sánh dùng văn bản của bài và các ứng viên liên quan. Chỉ các nhóm bị tác động được tổng hợp lại bằng `aggregate_members`. Khi bài neo bị rút, các thành viên còn lại được xét lại.

Batch dùng chung đầu vào đã chuẩn hóa với consumer. Nếu Kafka ngừng, Bronze mới vẫn được giữ trên đĩa nhưng Batch chưa thấy bài đó cho tới khi consumer ghi journal. Bài quá 72 giờ được đối soát theo ngày UTC tăng dần, có thêm ngày trước để so sánh bản sao qua nửa đêm. Cờ `late` cho biết bài đã đi qua đường lịch sử. Bài mang ngày tương lai được giữ tạm đến khi tới thời điểm đăng. Khi sửa ngày đăng, cả partition cũ và mới được cập nhật.

## Kho và phục hồi

| Đường dẫn | Nội dung |
|---|---|
| `data/bronze/<nguồn>/`, `history_YYYY/`, `english/rss/`, `english/expanded/` | Parquet gốc chỉ đọc. Các file phát hiện URL chưa có bài bị bỏ qua |
| `data_artifacts/a2/<run>/bronze_outbox.{json,duckdb}` | Dấu vết snapshot và phiên bản bài đã được Kafka xác nhận |
| `data/gold/a2/<run>/state.duckdb` | `raw_articles`, `kafka_messages`, `processing_state`, `runtime_meta` |
| `data/silver/a2/<run>/{stream,batch}/YYYY-MM-DD.parquet` | Khóa bài, nguồn, URL, tiêu đề, mô tả, nội dung, thời gian UTC, nhãn, trạng thái trùng, địa điểm, ngày xảy ra, phương tiện, thương vong, bằng chứng, fingerprint và phiên bản |
| `data/gold/a2/<run>/{provisional,canonical}.duckdb` | Bảng có tiền tố tương ứng cho articles, events, event_articles và match_reviews |
| `data/gold/a2/<run>/merged.duckdb` | Bản phục vụ dashboard, dùng schema canonical |
| `data_artifacts/dashboard_current.json` | Trỏ tới thư mục snapshot gồm manifest, số liệu từng bước và bản sao Gold hợp nhất |

Một tiến trình giữ khóa ghi. Producer đánh dấu phiên bản sau ACK. Consumer ghi offset và thay đổi bài trong cùng giao dịch journal. Hai cờ chờ xử lý độc lập được xóa sau khi ghi partition và Gold thành công. Kafka chỉ được commit sau khi xuất bản thành công cho lượt đó. Nếu dừng giữa chừng, chạy lại cùng thế hệ để phát lại an toàn. Offset cũ mang nội dung khác sẽ bị chặn. Bài lỗi định dạng được giữ trong journal để kiểm tra.

Serving áp dụng thay đổi mới lên nền Canonical bằng cửa sổ 4 giờ. Nếu hai nhánh chọn bài neo khác nhau, liên kết Provisional với một nhóm đã xác nhận được dùng để nhận diện cùng vụ qua bài chung. Khi Batch xong, Serving lấy lại nền Canonical và áp dụng phần còn chờ. Dashboard đọc một kho duy nhất. Con trỏ chỉ đổi sau khi bản sao đã đóng và manifest đã ghi xong.

## Vận hành trên PowerShell

Chỉ chạy các lệnh xử lý dưới đây khi muốn đưa dữ liệu vào A2. Crawler lịch sử chạy độc lập, theo dõi ở `data_artifacts/history_500k/progress.json`. Tên thư mục giữ nguyên để dùng lại checkpoint dù mục tiêu đã tăng lên 1 triệu.

```powershell
$env:PYTHONPATH = 'src'
$env:PYTHONUTF8 = '1'
docker compose up -d --wait kafka
# Lần đầu chuyển từ kiến trúc cũ, tạo thế hệ mới và nhập lịch sử
.venv/Scripts/python.exe -m main --rebuild --history --once
# Chạy liên tục trên thế hệ vừa tạo
.venv/Scripts/python.exe -m main
```

Mở terminal thứ hai để chạy dashboard.

```powershell
$env:PYTHONPATH = 'src'
.venv/Scripts/python.exe -m streamlit run src/dashboard/app.py
```

- Dừng A2 bằng `.venv/Scripts/python.exe -m main --stop`. Lệnh này không dừng crawler lịch sử độc lập.
- Tiếp tục backfill bị ngắt bằng `--history --once` trên cùng thế hệ. Dùng `--history` nếu muốn daemon tiếp tục quét cả thư mục lịch sử.
- `--crawl-once --once` thu thêm một đợt RSS và đối soát ngay. `--no-network-enrichment` bỏ truy vấn bổ sung thân bài.
- Theo dõi `data_artifacts/a2/live_status.json`. Các tham số thời gian nằm trong `src/a2/config.py`. Khi phiên bản xử lý thay đổi, tạo thế hệ mới để tránh trộn kết quả.

## Kiểm thử và giới hạn

```powershell
$env:PYTHONPATH = 'src;tests'
.venv/Scripts/python.exe -m unittest test_a2 test_a2_incremental test_event_database test_event_matching test_event_retrieval test_dashboard_a2_generations
```

Kiểm thử Kafka thật dùng broker riêng trên 127.0.0.1 cổng 39092, đặt `KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:39092` và `A2_TEST_KAFKA=1` trước khi chạy. Dữ liệu kiểm thử nằm trong thư mục tạm, tắt embedding và tải thân bài cho các ca A2 gia tăng.

Silver thay từng file ngày bị tác động. Snapshot dashboard vẫn sao chép file Gold hợp nhất khi công bố, nên cần theo dõi dung lượng. Các thế hệ cũ được giữ lại. Hai nhánh dùng chung một tiến trình nên Batch dài có thể làm chậm lượt nhận tin tiếp theo. Chưa đo hiệu năng với một triệu bài.

### Kết quả ngày 26/12/2026

Đã chạy 126 kiểm thử, 121 đạt, 5 bỏ qua do cần Redis của luồng cũ. Cả 7 ca trong `test_a2_incremental.py` đều đạt, gồm Kafka thật trên broker riêng, khởi động lại, phát lại, lỗi giữa lúc công bố, lỗi khi chuyển nền Batch, thay đổi ngày đăng, rút bài, kiểm tra biên 4 giờ và 72 giờ, giữ lịch sử và tránh cộng trùng thương vong. Chưa chạy trên bộ dữ liệu sản xuất.

### Các file thay đổi

- `src/a2/config.py`, `producer.py`, `state.py`, `runtime.py` quản lý lịch, phiên bản đầu vào, checkpoint và thứ tự xử lý.
- `src/a2/processing.py`, `windows.py`, `gold.py`, `serving.py` tách nghiệp vụ chung, Silver theo ngày, ghép sự kiện và công bố.
- `src/events/repository.py` cho phép đọc theo khóa và giới hạn thời gian thành viên.
- `src/dashboard/accidents.py` và `src/dashboard/data.py` nhận diện kho hợp nhất.
- `tests/test_a2.py`, `tests/test_a2_incremental.py` kiểm tra lịch chạy và phục hồi.
- `docs/a2_live_pipeline.md` mô tả kiến trúc và vận hành. `scripts/crawl_history_500k.py` là script crawl độc lập đã tăng mục tiêu lên một triệu.
