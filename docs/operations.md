# Vận hành và xử lý sự cố

Lệnh trong tài liệu dùng môi trường phát triển đã chuẩn bị theo [hướng dẫn cài đặt](setup.md). Trước thao tác ghi, kiểm tra project Compose, địa chỉ MongoDB, database, thư mục HDFS và tiến trình đang chạy. Với cấu hình live, sử dụng đúng tệp môi trường cho toàn bộ lệnh trong phiên. Giữ nguyên volume, file dữ liệu, marker và checkpoint cũ.

## Kiểm tra chỉ đọc

```powershell
docker compose ls
docker compose --profile "*" ps -a
docker compose exec -T namenode hdfs dfsadmin -report
docker compose exec -T rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
(Invoke-RestMethod http://127.0.0.1:18081/jobs/overview).jobs
Invoke-RestMethod http://127.0.0.1:18084/health
Invoke-RestMethod http://127.0.0.1:18092/revision
docker compose --profile "*" logs --tail 80 collector relay stream schedule analytics serving
```

| Hiện tượng | Kiểm tra tiếp |
| --- | --- |
| Không có tin mới | So sánh `published` và `errors` trong log collector, manifest mới nhất trong Bronze, sau đó đến biên nhận relay. Bài đăng cũ vẫn có thể vừa được thu thập. |
| Hàng đợi tăng | Xem số consumer, trạng thái job và checkpoint trên [Flink](http://127.0.0.1:18081). Kiểm tra worker, mô hình, độ trễ ghi HDFS và lỗi giao dịch MongoDB. |
| Nhiều tin lỗi | Đối chiếu `a2.phase7.invalid` với `quarantine_receipts` và dữ liệu cách ly. Giữ nguyên bằng chứng trước khi xử lý lại. |
| Batch chưa cập nhật | Kiểm tra `batch_schedule.next` theo UTC, `pending_days` và log `schedule`. Dữ liệu không đổi có thể không tạo revision mới. |
| API trả 503 hoặc dashboard trống | Kiểm tra health, replica set, URL API, revision, phạm vi ngày và nguồn dữ liệu đã chọn. Không quy lỗi truy vấn thành số vụ bằng 0. |

## Dashboard và tra cứu

- **Cổng 18501** chạy [giao diện Compose](../src/news_platform/dashboard/analytics.py). Cấu hình mặc định trong container gọi `http://analytics:8084`. Từ máy chủ dùng `http://127.0.0.1:18084`. Kiểm tra override của `PHASE7_ANALYTICS_URL` trước khi xuất báo cáo. API Merged của môi trường mô phỏng có thể dùng cổng 18086.
- **Cổng 8501** dành cho [giao diện cục bộ](../src/news_platform/dashboard/app.py) dùng bộ dữ liệu đã công bố. Chỉ chạy khi có dữ liệu tương ứng và cổng trống.

```powershell
.\.venv\Scripts\python.exe -m streamlit run src/news_platform/dashboard/app.py --server.address 127.0.0.1 --server.port 8501
```

Giao diện cục bộ đọc con trỏ `data_artifacts/dashboard_current.json` hoặc con trỏ trong thư mục dữ liệu. Hai nguồn Canonical và Provisional dùng snapshot DuckDB. Khi có `data_artifacts/phase7/sim124/merged.ready`, giao diện hỗ trợ Merged qua MongoDB `phase7_live` với kết nối `PHASE7_DASHBOARD_MONGO_URI`. Merged bao gồm dữ liệu mô phỏng. Kiểm tra [phạm vi số liệu](data_schema.md) trước khi so sánh các chế độ.

Serving trên cổng 18092 hỗ trợ `/revision`, `/events/{id}`, `/events/{id}/members`, `/articles/{key}`, `/articles/{key}/provenance` và `/reviews`. Khi phân trang, gửi cùng `revision` kèm `cursor` và `limit`. Nếu nhận HTTP 409, lấy revision mới và đọc lại từ trang đầu.

## Chạy một lượt đối soát

Các lệnh dưới đây **ghi dữ liệu**. Chọn một lệnh phù hợp trên môi trường riêng, sau khi xác nhận không có job lịch sử hoặc lịch tự động cùng ghi phạm vi này.

```powershell
# Kiểm tra một nhịp của lịch
docker compose --profile schedule run --rm schedule python -m news_platform.batch.schedule --once

# Đối soát với mốc chốt UTC chỉ định
docker compose --profile batch run --rm batch --cutoff 2026-11-10T00:00:00+00:00

# Xử lý bù các ngày từ 7 đến hết 9 tháng 11 theo UTC
docker compose --profile schedule run --rm schedule python -m news_platform.batch.schedule --backfill 2026-11-07 2026-11-10
```

Theo dõi kết quả và revision trước khi thử lại. Với nạp lịch sử dài, giữ nguyên manifest đầu vào, nhật ký, cấu hình và checkpoint của phiên chạy. Kiểm tra chữ ký mã và sự tương thích của checkpoint trước khi chuyển từ bản triển khai cũ sang bản đã tổ chức lại.

## Khôi phục và sao lưu

**Flink.** Xác nhận job cũ đã dừng. Chọn checkpoint hoàn tất trên đúng namespace HDFS, đối chiếu JAR và cấu hình. Dùng `& ./infrastructure/flink/submit-stream.ps1 -Restore $checkpointUri` với URI đã xác minh dạng `hdfs://namenode:8020/.../flink/checkpoints/<job>/chk-<id>`. Xác nhận job chạy, checkpoint tiếp theo hoàn tất và hàng đợi giảm. Tránh gửi job mới không có trạng thái khi đang khôi phục.

**Gold.** [Công cụ backup](../src/news_platform/storage/backup.py) xuất các collection đã khai báo sang HDFS, lưu thông tin tại `backups/gold/v1` dưới root đã chọn. Ví dụ trên môi trường phát triển có dịch vụ `stream` đang chạy.

```powershell
docker compose --profile stream exec -T stream python -m news_platform.storage.backup --export
```

Lấy đúng giá trị `manifest` trả về làm `$manifest`. Kiểm tra phục hồi trong database tách biệt bằng `docker compose --profile stream exec -T stream python -m news_platform.storage.backup --verify-restore $manifest --isolated`. Chỉ ghi nhận thành công khi công cụ xác minh xong. Công cụ này có phạm vi Gold chuẩn, chưa bao gồm toàn bộ `canonical_sim_*` hoặc các view Merged. Kiểm tra tương thích khi `head` có thêm khóa mô phỏng. Cần phương án sao lưu riêng cho dữ liệu giả lập, file HDFS, checkpoint và cấu hình ngoài máy chủ.

## Bổ sung Bronze năm 2026

Từ gốc dự án, dùng môi trường đã cài package và chạy `python -m scripts.maintenance.crawl_history_500k --supplement-2026 --workers 48`. Chế độ này chỉ thu thập, không thay đổi inventory, checkpoint backfill hay Gold. Cần có `data_artifacts/phase7/historical_backfill/inventory.json` và đầy đủ Parquet trong `input/`. Chương trình kiểm đếm đầu vào rồi lập chỉ mục URL từ tập cố định và các lô bổ sung đã lưu.

- Đầu ra là `data/bronze/supplement/history_2026/<domain>/supplement_*.parquet`. Dùng ngày đăng từ nguồn, không dùng lastmod của sitemap. Một số bản ghi chỉ có metadata. Kiểm tra trường `date_basis` và `content` trước khi phân tích.
- Theo dõi `data_artifacts/supplement_2026/progress.json`. `accepted` gồm cả bộ nhớ đệm, `saved` là số hàng đã ghi ở lần cập nhật. `requests` và `sources` cho biết tình trạng thu thập. Các nguồn gặp lỗi, bị chặn hoặc thiếu kho công khai có thể không đủ bài.
- Tạo tệp `data_artifacts/supplement_2026/STOP` để yêu cầu ghi nốt rồi dừng. Khi chạy lại, bỏ tệp STOP và dùng lại lệnh trên. Crawler khám phá lại các nguồn và bỏ qua URL đã ghi. Chạy lại sau khi kết thúc năm để lấy các ngày còn lại và các bài xuất bản muộn.
- Không giới hạn số bài trong chế độ bổ sung. Vẫn áp dụng robots.txt, giới hạn theo miền, kiểm tra năm đăng và ngưỡng dừng khi ổ đĩa còn dưới 8 GiB. Không đồng nhất số URL mới với số nội dung duy nhất hay số vụ tai nạn.
