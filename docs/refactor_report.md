# Bàn giao cấu trúc nền tảng tin tai nạn

Ngày 29/12/2026 · Nhánh `refactor/platform-layout` · [PR #14](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/pull/14) vào `feat/a2-incremental-medallion`.

Mốc trước thay đổi là `5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec`, có tag cục bộ `backup/pre-platform-refactor-5c7e4d9`. Bản mã và hướng dẫn được kiểm tra tại `f74cf1d07a446f71dab7afe6d6e7243024eb8abc`. Sau đó `9461c0d9f168f1edf6e6554efe8bc49310a979cf` sửa đường dẫn dashboard trong launcher backfill, đã xác minh tệp đích, cú pháp và Ruff. Chưa triển khai hoặc merge.

## Kiểm kê và phạm vi

Bản gốc có 2.364 tệp Git. Sau khi thêm báo cáo và bảng đường dẫn có 2.389 tệp. Khi kiểm kê, `data/` có 57.842 tệp, `data_artifacts/` có 30.190 tệp. Đây là số tệp trên máy lúc kiểm tra, không phải số bài báo. Giữ nguyên thư mục gốc, thay đổi chưa commit của báo cáo tiến độ và test_frames, môi trường ảo, cache, nhật ký, database, checkpoint và volume. Thực hiện trong worktree riêng. Kiểm tra bằng Git, AST, tìm kiếm symbol, import động, lệnh Compose, lịch chạy và test. Giữ lại các công cụ vận hành có người gọi ngoài tiến trình chính.

| Vai trò | Trước | Sau |
|---|---|---|
| Production | Các package ngang hàng trong src, phase7 và một phần phase6 | src/news_platform và job Java trong infrastructure/flink |
| Thử nghiệm | Các phase, infra, scripts, tests, docs phân tán | [benchmarks](../benchmarks/README.md) |
| Vận hành và mô phỏng | scripts và phase7 | scripts/maintenance, scripts/backfill, scripts/simulation |
| Kiểm thử | tests và phase7 | tests/unit, tests/integration, tests/end_to_end |
| Triển khai | infra/phase7 và Compose Kafka ở gốc | docker-compose.yml, infrastructure, configs |
| Tài liệu | Hướng dẫn nhiều phiên bản cùng cấp | README, docs theo chức năng, docs/history và báo cáo trong benchmarks |

[Đối chiếu chi tiết](refactor_paths.md) ghi 258 đường dẫn. Các phần truy vấn, lịch, lược đồ và giao diện dashboard cần từ phase6 được tách vào `analytics`. Phần đối chiếu bản sao Gold từ profile_oracle vào `storage.integrity`. Mã thực nghiệm vẫn giữ ở bản lưu. Job Flink và BatchHarness chuyển nguyên cấu trúc Maven sang `infrastructure/flink`.

| Chỉ số | Trước | Sau |
|---|---:|---:|
| Tệp Python ứng dụng | 130 | 126 |
| Dòng vật lý Python, gồm dòng trống và chú thích | 17.072 | 21.037 |

Đếm toàn bộ tệp Python thuộc package ứng dụng ở hai mốc. Trước gồm src, module runtime phase7, profile_oracle và 16 tệp phase6 cung cấp truy vấn. Sau gồm src/news_platform. Không đếm Java, script, test, dữ liệu hoặc bản lưu thực nghiệm. Ruff tách các biểu thức dài thành nhiều dòng. Thay đổi số dòng không đo hiệu năng.

Có 2.022 tệp Git trong benchmarks, trong đó kiểm tra danh sách băm đạt 2.017 tệp, gồm 244 module Python. Giữ đường dẫn gốc trong manifest và mã đã khóa. Dùng `python benchmarks/shared/workspace.py --check` kiểm tra và `--prepare ../news-benchmark-checkout` để tạo checkout lịch sử đúng đường dẫn. Không chạy lại phép đo.

## Thành phần loại khỏi cây chạy

Các đường dẫn sau còn khôi phục được từ mốc Git gốc.

- `src/main.py`, `src/config/streaming.py`, `src/streaming/{consumer,producer,queue,replay,run}.py` thuộc luồng Redis cũ. Worker hiện dùng RabbitMQ và Flink.
- `src/a2/{bulk_state,producer,runtime}.py` thuộc runner Kafka cũ. Giữ journal DuckDB, khóa ghi, kernel matching, projection và trình đọc dữ liệu đã xuất. Tên bảng lịch sử và tên hàng đợi giữ nguyên để tương thích.
- `scripts/{a2_smoke,run_historical_pipeline,run_history_2026,smoke_streaming,verify_a2_replay}.py` gọi runner đã bỏ. Dùng nhóm backfill và kiểm tra tích hợp mới.
- `tests/{test_a2,test_a2_incremental,test_bulk_state,test_streaming}.py` kiểm tra riêng các runner trên. Test tham chiếu với tập S thuộc bản lưu phase_07_integration. Bộ test hiện hành giữ fixture ngoại tuyến và các kiểm tra MongoDB có điều kiện.
- `infra/phase7/Dockerfile.apps.dockerignore` trùng vai trò danh sách cho phép ở gốc. Thay `infra/phase7/live.env` bằng mẫu không chứa thông tin đăng nhập. Compose Kafka chuyển sang benchmarks/shared.
- Bỏ dependency runtime `redis` và `kafka-python`. Pika, PyMongo và thư viện được import trực tiếp khai báo trong pyproject. Tách dev, test, benchmark và map-build.

## Chạy và kiểm tra

Cài `python -m pip install -e ".[dev]"`, xem [cài đặt](setup.md) và [vận hành](operations.md). Thay `phase7.collector` bằng `news_platform.ingestion.collector`, relay và stream bằng `news_platform.streaming.relay` và `news_platform.streaming.worker`, batch và schedule bằng `news_platform.batch.pipeline` và `news_platform.batch.schedule`. API dùng `news_platform.analytics.api` và `news_platform.serving.api`. Compose dùng dashboard/analytics.py, giao diện cục bộ 8501 dùng `streamlit run src/news_platform/dashboard/app.py`.

- Ruff check và format đạt với src, scripts và tests. Kiểm tra AST cấm import ngược từ benchmark. Wheel chứa đủ 144 tệp Python và tài nguyên. [CI trên GitHub](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/actions/runs/52451614312) đạt cài đặt, pip check, import, unit test nhẹ và cấu hình Compose.
- Compose kiểm tra được 18 dịch vụ với các profile, mẫu môi trường và override mô phỏng. Ba script PowerShell qua parser. Maven biên dịch offline và chạy BatchHarness thành công.
- `python -m unittest discover -s tests -t .` chạy 531 test trong 143,950 giây, 529 đạt, 2 bỏ qua vì thiếu `PHASE7_TEST_MONGO_URI` cô lập. Dùng model cache bản sao, `HF_HUB_OFFLINE=1`, `POLARS_MAX_THREADS=2` và Pika 1.3.2 cài riêng. Bao gồm kiểm tra chín CLI qua `--help`, dashboard fixture, L1/L2, Silver, replay, xung đột revision và dispatch. Có cảnh báo runpy do nạp lại module khi kiểm tra CLI.
- Không có kết quả đầy đủ trước refactor để so tỷ lệ pass. Không chạy benchmark, huấn luyện hoặc crawl trực tiếp.

## Giới hạn triển khai

Backfill `a2-history-v4`, MongoDB, HDFS, analytics và API Merged đang hoạt động ở môi trường gốc khi kiểm tra. Không khởi động lại dịch vụ. Hoãn smoke test liên dịch vụ RSS → HDFS → RabbitMQ → Flink → Gold, Batch v4 trên HDFS, replay thật, MongoDB replica set, API và dashboard nối trực tiếp vì chưa có stack cô lập và backfill đang chạy. Test fixture không xác nhận khả năng phục hồi trên cluster thực.

**Giữ backfill hiện tại trên bản đã khởi chạy.** Chữ ký processing tính từ byte mã nguồn nên thay đổi khi đổi import và format. Không ghi đè chữ ký hoặc ép resume checkpoint cũ bằng bản mới. Khi chuyển phiên bản cần thử với bản sao cô lập và kiểm tra lại điều kiện replay, mã băm tài nguyên và hợp đồng bản sao Gold trước khi triển khai. Không dùng Merged có bản ghi giả lập làm số liệu thực. Xem [lược đồ](data_schema.md) và [mô phỏng](phase7/sim124.md).
