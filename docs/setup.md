# Cài đặt và chạy trên máy phát triển

Các lệnh dùng PowerShell tại thư mục chứa [docker-compose.yml](../docker-compose.yml). Chuẩn bị Git, Python 3.11, Docker Compose v2 với Linux containers, JDK 17 và Maven. Lần dựng đầu cần mạng để tải image, thư viện và mô hình khi bật làm giàu thông tin.

## 1. Tách môi trường

```powershell
docker compose ls
docker ps --format "table {{.Names}}  {{.Ports}}"
Get-ChildItem Env: | Where-Object Name -Match '^(COMPOSE_|PHASE7)' | Select-Object Name
```

Kiểm tra các cổng máy chủ 19877, 5677, 27027, 18081, 18084, 18092 và 18501. Nếu đã có hệ thống dùng các cổng này, dùng máy khác hoặc chuẩn bị cấu hình cổng riêng trước khi bắt đầu. Tên project tách volume nhưng không giải quyết xung đột cổng. Biến môi trường của shell có thể ghi đè tệp cấu hình.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Kiểm tra `.env` bằng [mẫu phát triển](../.env.example). Dùng `COMPOSE_PROJECT_NAME=news-dev` và đặt `PHASE7_APPS_IMAGE=news-dev-apps:local`, `PHASE7_DASHBOARD_IMAGE=news-dev-dashboard:local` để tách image ứng dụng. Đặt đồng thời `PHASE7_RABBIT_USER` và `PHASE7_RABBIT_PASSWORD` bằng giá trị an toàn cho URL trước khi tạo volume broker. Giữ bí mật trong môi trường cục bộ. Compose đọc `.env`, còn ứng dụng chạy trực tiếp trên máy có thể cần biến trong shell.

[Mẫu live](../configs/live.env.example) dành cho người vận hành đã xác nhận đúng project, volume, tên database và thư mục HDFS. Khi cần kiểm tra cấu hình đó, tạo `configs/live.env` riêng từ mẫu và dùng `docker compose --env-file configs/live.env config --quiet`. Tránh dùng môi trường live cho smoke test.

## 2. Dựng các thành phần

```powershell
docker compose config --quiet
mvn -f infrastructure/flink/pom.xml package
docker compose build jobmanager
docker compose --profile stream build stream
docker compose --profile analytics --profile dashboard build dashboard
```

Dừng ở bước có mã thoát khác 0. Image của JobManager được dùng cho TaskManager. Các dịch vụ Python dùng chung image ứng dụng, dashboard cần image đó trước khi build.

## 3. Khởi động và kiểm tra

```powershell
$profiles = @('--profile','stream','--profile','analytics','--profile','dashboard','--profile','serving','--profile','schedule')
docker compose @profiles up -d --no-build
docker compose @profiles ps -a
docker compose exec -T namenode hdfs dfsadmin -report
Invoke-RestMethod http://127.0.0.1:18084/health
Invoke-RestMethod http://127.0.0.1:18092/health
Invoke-RestMethod http://127.0.0.1:18081/jobs/overview
```

Chờ đủ 3 DataNode, `mongo-init` và `gold-init` thoát thành công, worker và API sẵn sàng. Nếu API chưa phản hồi, kiểm tra log theo [hướng dẫn vận hành](operations.md). Trên cụm mới chưa có job, gửi JAR một lần.

```powershell
& ./infrastructure/flink/submit-stream.ps1
(Invoke-RestMethod http://127.0.0.1:18081/jobs/overview).jobs
```

Xác nhận job ở trạng thái `RUNNING`. Khi khôi phục cụm cũ, cần chọn checkpoint phù hợp trước khi gửi job. Việc khởi động container Flink chỉ dựng dịch vụ quản lý và thực thi.

## 4. Nhận tin và xem dữ liệu

Chỉ bật collector khi muốn tải tin từ mạng và ghi vào môi trường đã chọn. Để lấy một lượt, chạy lệnh dưới đây.

```powershell
docker compose --profile collector run --rm collector python -m news_platform.ingestion.collector --once
```

Để thu thập liên tục, dùng `docker compose --profile collector up -d --no-build collector`. Mở [giao diện phân tích](http://127.0.0.1:18501). Lần đầu có thể chưa có vụ nào nếu bài chưa đến worker hoặc chưa đủ điều kiện ghép.

Dừng các dịch vụ phát triển bằng `docker compose @profiles --profile collector stop` trong cùng shell và đúng project. Giữ volume để tiếp tục sử dụng. Xem thêm [cấu hình hạ tầng](../infrastructure/README.md) và [quy trình xử lý](data_pipeline.md).
