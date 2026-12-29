# Phase 7 — Đơn giản hóa vận hành ngày 28/12/2026

## Quyết định

Trước đây, Analytics đọc bản sao DuckDB được đồng bộ từ MongoDB Gold. Giờ Dashboard gọi Analytics API đọc trực tiếp MongoDB Gold. Serving cũng đọc Gold để tra cứu chi tiết. Mục tiêu là bỏ bước đồng bộ và một nguồn sai lệch revision. Các kết quả so sánh Phase 1–6 vẫn phản ánh kiến trúc tại thời điểm đo. Thay đổi này không chứng minh MongoDB nhanh hơn DuckDB.

Mỗi yêu cầu dùng một MongoDB snapshot để đọc head, thời điểm commit và dữ liệu nghiệp vụ. API dùng aggregation pipeline, giữ xử lý Python cho tìm kiếm có chuẩn hóa và dùng Polars cho một số báo cáo phức tạp. Kiểm kê Bronze vẫn đọc HDFS. Health trả backend và revision, lỗi MongoDB trả HTTP 503. Đã loại bỏ worker, tệp analytics.duckdb, cấu hình bộ nhớ và đường dẫn riêng, volume Analytics cùng chỉ số độ trễ đồng bộ. Không xóa volume cũ.

## Batch v4

Trước đây L1 chạy trước lọc. Nay luồng là chuẩn hóa → lọc → L1 trên tin tai nạn → trích xuất → Silver Batch → L2 → tổng hợp → commit MongoDB theo CAS. L1 giữ ngữ cảnh 24 giờ trước cửa sổ. Chỉ dùng lại Silver khớp fingerprint và phiên bản xử lý. Tin ngoài phạm vi vẫn có trong Silver và không giữ liên kết trùng cũ. Chữ ký scheduler chứa phiên bản hợp đồng nên checkpoint v3 không chặn đối soát mới.

Streaming giữ cửa sổ 4 giờ, không chạy L1. Batch chạy mỗi 24 giờ khi có thay đổi, cửa sổ L2 là 72 giờ. RSS vẫn mỗi 5 phút. DuckDB còn dùng nội bộ trong A2 kernel, matching và journal A2 cũ.

## Kiểm chứng

Chạy trên project Docker riêng `a2phase7-smoke-mongo28`, database `smoke28`, HDFS `/smoke28`. Không bật collector, scheduler hoặc backfill. Đã chạy 37 kiểm thử chọn lọc, tất cả đạt.

| Kiểm tra | Kết quả | Bằng chứng |
|---|---|---|
| 1. Thứ tự Batch | PASS | 12 bài, 1 kết quả Streaming dùng lại, 11 lần lọc mới. L1 chỉ nhận 3 tin tai nạn. 2 lần trích xuất mới. 1 tin trùng giữ bằng chứng, 2 tin khác nội dung ghép thành 1 vụ. Chạy lại không nhân đôi. |
| 2. MongoDB Analytics | PASS | API thật trên database tạm. Thêm, sửa, xóa qua revision 1, 2, 3 cho số vụ 2, 2, 1 và tử vong 1, 3, 1. Đã kiểm tra thời gian, địa phương, phương tiện, mức độ, nguồn, tìm kiếm, phân trang, chi tiết và chất lượng. Không sinh tệp DuckDB. Container Analytics không có volume, import Analytics và Serving không nạp duckdb. |
| 3. End-to-end | PASS | 1 bài thử qua HDFS Bronze → RabbitMQ → Flink → Silver Streaming → MongoDB → Batch → Silver Batch → MongoDB. GET đầu tiên thấy revision 1 rồi 2. Cùng sự kiện `0824061c-a36e-5e94-b4ed-bbbdd2c763c3`. Replay giữ revision 2. Streamlit AppTest trên máy gọi API Docker thật, tổng quan và tìm kiếm cùng hiện 1 vụ. 28/28 báo cáo trả kết quả. |

Flink job `dffd55ec6a57d6d59fdeb9bb1833ae17`. HDFS fsck báo HEALTHY, 2 bản sao/block cho Bronze, cả hai lớp Silver và checkpoint. Kiểm thử chỉ xác nhận fixture nhỏ. Chưa đo hiệu năng, chưa kiểm lại toàn bộ lịch sử hay giao diện trên từng trình duyệt. Các yêu cầu HTTP riêng có thể thấy revision khác nhau khi có commit xen giữa.

## Khởi động và tái lập

Từ thư mục gốc, sau khi chuẩn bị hạ tầng và JAR theo [hướng dẫn](../../infrastructure/README.md), chạy PowerShell với Docker Desktop.

```powershell
$c = @('compose','-f','docker-compose.yml','--profile','stream','--profile','analytics','--profile','serving','--profile','dashboard')
docker @c build stream
docker @c build dashboard
docker @c --profile schedule up -d --no-build
powershell -ExecutionPolicy Bypass -File infrastructure/flink/submit-stream.ps1
Invoke-RestMethod http://127.0.0.1:18084/health
```

Dashboard Phase 7 mở ở http://127.0.0.1:18501. Để chạy smoke, dùng project Compose mới, database trống và prefix HDFS riêng. Đặt các biến sau **trước** lúc khởi động, dùng cổng trống, model đã có trong volume riêng. Bỏ profile schedule, không bật collector. Chỉ chạy lệnh ghi fixture một lần.

```powershell
$env:COMPOSE_PROJECT_NAME='a2phase7-smoke-new'
$env:PHASE7_MONGO_DB='smoke_new'
$env:PHASE7_HDFS_ROOT='/smoke_new'
$env:PHASE7_ENRICH='0'
$env:PYTHONPATH='src;tests'
$env:PHASE7_ANALYTICS_URL='http://127.0.0.1:18084'
$env:PHASE7_TEST_MONGO_URI='mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2'
docker @c up -d --no-build --wait
powershell -ExecutionPolicy Bypass -File infrastructure/flink/submit-stream.ps1
.venv/Scripts/python -m unittest tests.integration.test_batch tests.integration.test_stream tests.integration.test_schedule tests.integration.test_lineage tests.integration.test_analytics tests.integration.test_serving tests.integration.test_recovery tests.integration.test_capabilities.CapabilityTests.test_live_dashboard_contract tests.integration.test_capabilities.CapabilityTests.test_bronze_capture_dates_are_not_publication_dates
.venv/Scripts/python -m tests.integration.check_analytics
docker @c --profile batch run --rm --no-deps -T --entrypoint python -e PHASE7_ANALYTICS_URL=http://analytics:8084 -e HF_HUB_OFFLINE=1 batch -m tests.end_to_end.check_end_to_end --timeout 120 --isolated
.venv/Scripts/python -m tests.end_to_end.check_end_to_end --isolated --dashboard-revision 2
.venv/Scripts/python -m phase7.check_reports --output data_artifacts/smoke-new-reports.json
```

## Tệp thay đổi

- Trong `phase7/` có `analytics.py`, `mongo_queries.py`, `gold.py`, `serving.py`, `dashboard.py`, `batch.py`, `check_analytics.py`, `check_end_to_end.py`, `check_reports.py`, `test_analytics.py`, `test_batch.py`, `test_schedule.py`, `test_capabilities.py`, `test_recovery.py`. Các script `profile_b1.py`, `profile_load.py`, `profile_recovery.py`, `profile_sweep.py`, `system_benchmark.py` bỏ phụ thuộc cấu hình Analytics cũ.
- Mã dùng chung gồm `src/a2/processing.py`, `phase6/engines/performance.py`, `phase6/engines/duckdb.py`, `phase6/inventory.py`. Adapter DuckDB cũ chỉ nạp thư viện khi được gọi.
- Triển khai gồm `docker-compose.yml`, `Dockerfile.dashboard` và README tại đó. Tài liệu gồm README gốc, báo cáo này, `phase7_0_architecture_contract.md`, `phase7_0_batch_contract.md`, `phase7_0_duckdb_contract.md` và `phase7_7_serving.md`.
