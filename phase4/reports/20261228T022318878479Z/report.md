# Phase 4 · Gold Database

474 lượt đã ghi, kể cả khởi động và lỗi.

[Từng lượt](runs.csv) · [Trung vị, nhỏ nhất và lớn nhất](summary.csv)

Chỉ nhóm official cô lập qua D0, một lượt khởi động và ba lượt đo đúng mới đủ điều kiện so sánh. Các phân vị là trung vị của phân vị từng lượt. D0 chỉ kiểm tra một lần. Số 0 ở cột lỗi chưa đủ để chứng minh tính tương đương nếu thiếu lượt.

N/A khi chỉ số không áp dụng, không đo được ở mọi lượt hoặc nhóm chưa hợp lệ. Không gộp cấu hình hay checksum khác nhau. Cassandra đang ở mức khảo sát, ngoài xếp hạng. Báo cáo này không tự động chọn database.

## gold1 · correctness · PRELIMINARY_NON_ISOLATED

2cpu-1073741824bytes · `b8666b02a3d64991438baac470c20a006371bef23692eaa6b8b2d8e0eeb8f8b5`

Số liệu sơ bộ, không dùng để xếp hạng.

| Kịch bản · số luồng đọc · DB | SHA dữ liệu | Đo | Lỗi | Trạng thái | Bài/s | Truy vấn/s | P95 ms | Phục hồi s |
|---|---|---:|---:|---|---:|---:|---:|---:|
| D0 · smoke · equivalence · 1 · duckdb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | N/A |
| D0 · smoke · equivalence · 1 · mongodb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | N/A |
| D0 · smoke · equivalence · 1 · postgres | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | N/A |

![Kiểm tra tính đúng và phục hồi · lượt lỗi](1-D06-failures.svg)

## gold1 · official · OFFICIAL_ISOLATED

8cpu-5368709120bytes · `b8666b02a3d64991438baac470c20a006371bef23692eaa6b8b2d8e0eeb8f8b5`

| Kịch bản · số luồng đọc · DB | SHA dữ liệu | Đo | Lỗi | Trạng thái | Bài/s | Truy vấn/s | P95 ms | Phục hồi s |
|---|---|---:|---:|---|---:|---:|---:|---:|
| D0 · S · equivalence · 1 · duckdb | 41cb08d91b0e | 1 | 0 | Đạt | N/A | N/A | N/A | N/A |
| D0 · S · equivalence · 1 · mongodb | 41cb08d91b0e | 1 | 0 | Đạt | N/A | N/A | N/A | N/A |
| D0 · S · equivalence · 1 · postgres | 41cb08d91b0e | 1 | 0 | Đạt | N/A | N/A | N/A | N/A |
| D0 · M · equivalence · 1 · duckdb | fa6bd7ad475c | 1 | 0 | Đạt | N/A | N/A | N/A | N/A |
| D0 · M · equivalence · 1 · mongodb | fa6bd7ad475c | 1 | 0 | Đạt | N/A | N/A | N/A | N/A |
| D0 · M · equivalence · 1 · postgres | fa6bd7ad475c | 1 | 0 | Đạt | N/A | N/A | N/A | N/A |
| D0 · L · equivalence · 1 · duckdb | 2279025cbcf6 | 1 | 0 | Đạt | N/A | N/A | N/A | N/A |
| D0 · L · equivalence · 1 · mongodb | 2279025cbcf6 | 1 | 0 | Đạt | N/A | N/A | N/A | N/A |
| D0 · L · equivalence · 1 · postgres | 2279025cbcf6 | 1 | 0 | Đạt | N/A | N/A | N/A | N/A |
| D1 · S · batch · 1 · duckdb | 41cb08d91b0e | 3 | 0 | Đạt | 324.4 | N/A | 26.08 | N/A |
| D1 · S · batch · 1 · mongodb | 41cb08d91b0e | 3 | 0 | Đạt | 982.9 | N/A | 8.049 | N/A |
| D1 · S · batch · 1 · postgres | 41cb08d91b0e | 3 | 0 | Đạt | 1,078 | N/A | 7.834 | N/A |
| D1 · S · single · 1 · duckdb | 41cb08d91b0e | 3 | 0 | Đạt | 163.5 | N/A | 9.338 | N/A |
| D1 · S · single · 1 · mongodb | 41cb08d91b0e | 3 | 0 | Đạt | 194.1 | N/A | 6.939 | N/A |
| D1 · S · single · 1 · postgres | 41cb08d91b0e | 3 | 0 | Đạt | 412.9 | N/A | 4.71 | N/A |
| D1 · M · batch · 1 · duckdb | fa6bd7ad475c | 3 | 0 | Đạt | 130.7 | N/A | 88.08 | N/A |
| D1 · M · batch · 1 · mongodb | fa6bd7ad475c | 3 | 0 | Đạt | 945.6 | N/A | 9.814 | N/A |
| D1 · M · batch · 1 · postgres | fa6bd7ad475c | 3 | 0 | Đạt | 1,063 | N/A | 7.264 | N/A |
| D1 · M · single · 1 · duckdb | fa6bd7ad475c | 3 | 0 | Đạt | 86.76 | N/A | 52.97 | N/A |
| D1 · M · single · 1 · mongodb | fa6bd7ad475c | 3 | 0 | Đạt | 185.4 | N/A | 10.37 | N/A |
| D1 · M · single · 1 · postgres | fa6bd7ad475c | 3 | 0 | Đạt | 398.6 | N/A | 6.127 | N/A |
| D1 · L · batch · 1 · duckdb | 2279025cbcf6 | 3 | 0 | Đạt | 203.8 | N/A | 45.06 | N/A |
| D1 · L · batch · 1 · mongodb | 2279025cbcf6 | 3 | 0 | Đạt | 750.2 | N/A | 14.11 | N/A |
| D1 · L · batch · 1 · postgres | 2279025cbcf6 | 3 | 0 | Đạt | 835.4 | N/A | 10.72 | N/A |
| D1 · L · single · 1 · duckdb | 2279025cbcf6 | 3 | 0 | Đạt | 62.95 | N/A | 29.77 | N/A |
| D1 · L · single · 1 · mongodb | 2279025cbcf6 | 3 | 0 | Đạt | 185.7 | N/A | 8.377 | N/A |
| D1 · L · single · 1 · postgres | 2279025cbcf6 | 3 | 0 | Đạt | 379.9 | N/A | 7.056 | N/A |
| D2 · S · 4 · 1 · duckdb | 41cb08d91b0e | 3 | 0 | Đạt | N/A | 187.6 | 8.987 | N/A |
| D2 · S · 4 · 1 · mongodb | 41cb08d91b0e | 3 | 0 | Đạt | N/A | 329.5 | 5.426 | N/A |
| D2 · S · 4 · 1 · postgres | 41cb08d91b0e | 3 | 0 | Đạt | N/A | 282.7 | 6.441 | N/A |
| D2 · S · 72 · 1 · duckdb | 41cb08d91b0e | 3 | 0 | Đạt | N/A | 69.75 | 26.76 | N/A |
| D2 · S · 72 · 1 · mongodb | 41cb08d91b0e | 3 | 0 | Đạt | N/A | 89.47 | 21.03 | N/A |
| D2 · S · 72 · 1 · postgres | 41cb08d91b0e | 3 | 0 | Đạt | N/A | 74.98 | 24.78 | N/A |
| D2 · M · 4 · 1 · duckdb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 254 | 8.598 | N/A |
| D2 · M · 4 · 1 · mongodb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 454.6 | 6.056 | N/A |
| D2 · M · 4 · 1 · postgres | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 406.7 | 7.696 | N/A |
| D2 · M · 72 · 1 · duckdb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 64.94 | 45.2 | N/A |
| D2 · M · 72 · 1 · mongodb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 67.19 | 48.39 | N/A |
| D2 · M · 72 · 1 · postgres | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 64.52 | 51.2 | N/A |
| D2 · L · 4 · 1 · duckdb | 2279025cbcf6 | 3 | 0 | Đạt | N/A | 174.6 | 13.14 | N/A |
| D2 · L · 4 · 1 · mongodb | 2279025cbcf6 | 3 | 0 | Đạt | N/A | 628.8 | 3.474 | N/A |
| D2 · L · 4 · 1 · postgres | 2279025cbcf6 | 3 | 0 | Đạt | N/A | 565.1 | 4.341 | N/A |
| D2 · L · 72 · 1 · duckdb | 2279025cbcf6 | 3 | 0 | Đạt | N/A | 76.54 | 29.38 | N/A |
| D2 · L · 72 · 1 · mongodb | 2279025cbcf6 | 3 | 0 | Đạt | N/A | 181.9 | 17.24 | N/A |
| D2 · L · 72 · 1 · postgres | 2279025cbcf6 | 3 | 0 | Đạt | N/A | 145.3 | 21.26 | N/A |
| D3 · S · corrections · 1 · duckdb | 41cb08d91b0e | 3 | 0 | Đạt | N/A | N/A | 10.32 | N/A |
| D3 · S · corrections · 1 · mongodb | 41cb08d91b0e | 3 | 0 | Đạt | N/A | N/A | 6.614 | N/A |
| D3 · S · corrections · 1 · postgres | 41cb08d91b0e | 3 | 0 | Đạt | N/A | N/A | 3.569 | N/A |
| D3 · M · corrections · 1 · duckdb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | N/A | 70.47 | N/A |
| D3 · M · corrections · 1 · mongodb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | N/A | 8.805 | N/A |
| D3 · M · corrections · 1 · postgres | fa6bd7ad475c | 3 | 0 | Đạt | N/A | N/A | 5.18 | N/A |
| D3 · L · corrections · 1 · duckdb | 2279025cbcf6 | 3 | 0 | Đạt | N/A | N/A | 19.96 | N/A |
| D3 · L · corrections · 1 · mongodb | 2279025cbcf6 | 3 | 0 | Đạt | N/A | N/A | 9.671 | N/A |
| D3 · L · corrections · 1 · postgres | 2279025cbcf6 | 3 | 0 | Đạt | N/A | N/A | 13.63 | N/A |
| D4 · S · read · 1 · duckdb | 41cb08d91b0e | 3 | 0 | Đạt | N/A | 225.7 | 26.73 | N/A |
| D4 · S · read · 1 · mongodb | 41cb08d91b0e | 3 | 0 | Đạt | N/A | 316.8 | 20.12 | N/A |
| D4 · S · read · 1 · postgres | 41cb08d91b0e | 3 | 0 | Đạt | N/A | 260.6 | 24.79 | N/A |
| D4 · M · mixed · 1 · duckdb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 205.8 | 23.53 | N/A |
| D4 · M · mixed · 1 · mongodb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 305.1 | 17.61 | N/A |
| D4 · M · mixed · 1 · postgres | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 250.1 | 21.1 | N/A |
| D4 · M · mixed · 5 · duckdb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 277.8 | 78.36 | N/A |
| D4 · M · mixed · 5 · mongodb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 329.3 | 67.4 | N/A |
| D4 · M · mixed · 5 · postgres | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 282.4 | 71.33 | N/A |
| D4 · M · mixed · 10 · duckdb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 276.6 | 133.2 | N/A |
| D4 · M · mixed · 10 · mongodb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 366.4 | 94.3 | N/A |
| D4 · M · mixed · 10 · postgres | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 259.4 | 142.6 | N/A |
| D4 · M · read · 1 · duckdb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 233.4 | 20.1 | N/A |
| D4 · M · read · 1 · mongodb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 309.9 | 16.12 | N/A |
| D4 · M · read · 1 · postgres | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 263 | 20.54 | N/A |
| D4 · M · read · 5 · duckdb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 283.8 | 69.55 | N/A |
| D4 · M · read · 5 · mongodb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 342.4 | 65.14 | N/A |
| D4 · M · read · 5 · postgres | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 280.6 | 71.01 | N/A |
| D4 · M · read · 10 · duckdb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 309.6 | 118.9 | N/A |
| D4 · M · read · 10 · mongodb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 366.5 | 98.08 | N/A |
| D4 · M · read · 10 · postgres | fa6bd7ad475c | 3 | 0 | Đạt | N/A | 293.9 | 120.5 | N/A |
| D4 · L · read · 1 · duckdb | 2279025cbcf6 | 3 | 0 | Đạt | N/A | 258.3 | 13.94 | N/A |
| D4 · L · read · 1 · mongodb | 2279025cbcf6 | 3 | 0 | Đạt | N/A | 929.6 | 3.588 | N/A |
| D4 · L · read · 1 · postgres | 2279025cbcf6 | 3 | 0 | Đạt | N/A | 864.3 | 4.995 | N/A |
| D6 · M · after · 1 · duckdb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | N/A | N/A | 0.9939 |
| D6 · M · after · 1 · mongodb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | N/A | N/A | 0.767 |
| D6 · M · after · 1 · postgres | fa6bd7ad475c | 3 | 0 | Đạt | N/A | N/A | N/A | 1.09 |
| D6 · M · before · 1 · duckdb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | N/A | N/A | 0.9717 |
| D6 · M · before · 1 · mongodb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | N/A | N/A | 88.39 |
| D6 · M · before · 1 · postgres | fa6bd7ad475c | 3 | 0 | Đạt | N/A | N/A | N/A | 1.087 |
| D6 · M · interrupted_batch · 1 · duckdb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | N/A | N/A | 1.029 |
| D6 · M · interrupted_batch · 1 · mongodb | fa6bd7ad475c | 3 | 0 | Đạt | N/A | N/A | N/A | 88.59 |
| D6 · M · interrupted_batch · 1 · postgres | fa6bd7ad475c | 3 | 0 | Đạt | N/A | N/A | N/A | 1.099 |

![Ghi bài · bài/s](2-D1-articles_s.svg)

![Truy xuất ứng viên · P95 ms](2-D2-latency_p95_ms.svg)

![Cập nhật và đối soát · P95 ms](2-D3-latency_p95_ms.svg)

![Đọc đồng thời · truy vấn/s](2-D4-queries_s.svg)

![Quy mô dữ liệu · P95 ms](2-D5-latency_p95_ms.svg)

![CPU trung bình · lõi](2-D123456-cpu_avg_cores.svg)

![RAM đỉnh · MiB](2-D123456-memory_peak_bytes.svg)

![Dung lượng · MiB](2-D123456-storage_bytes.svg)

![Chỉ mục · MiB](2-D123456-index_bytes.svg)

![Phục hồi · giây](2-D6-recovery_s.svg)

![Kiểm tra tính đúng và phục hồi · lượt lỗi](2-D06-failures.svg)

## gold1 · pilot · PRELIMINARY_NON_ISOLATED

8cpu-5368709120bytes · `b8666b02a3d64991438baac470c20a006371bef23692eaa6b8b2d8e0eeb8f8b5`

Số liệu sơ bộ, không dùng để xếp hạng.

| Kịch bản · số luồng đọc · DB | SHA dữ liệu | Đo | Lỗi | Trạng thái | Bài/s | Truy vấn/s | P95 ms | Phục hồi s |
|---|---|---:|---:|---|---:|---:|---:|---:|
| D0 · pilot · equivalence · 1 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | N/A | N/A |
| D0 · pilot · equivalence · 1 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | N/A | N/A |
| D0 · pilot · equivalence · 1 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | N/A | N/A |
| D1 · pilot · batch · 1 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | 297.6 | N/A | 27.93 | N/A |
| D1 · pilot · batch · 1 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | 1,171 | N/A | 5.904 | N/A |
| D1 · pilot · batch · 1 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | 756.4 | N/A | 13.96 | N/A |
| D1 · pilot · single · 1 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | 161.8 | N/A | 9.486 | N/A |
| D1 · pilot · single · 1 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | 216.4 | N/A | 5.986 | N/A |
| D1 · pilot · single · 1 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | 426.8 | N/A | 2.895 | N/A |
| D2 · pilot · 4 · 1 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 770.9 | 2.756 | N/A |
| D2 · pilot · 4 · 1 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 1,414 | 1.77 | N/A |
| D2 · pilot · 4 · 1 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 1,837 | 1.47 | N/A |
| D2 · pilot · 72 · 1 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 429.5 | 4.246 | N/A |
| D2 · pilot · 72 · 1 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 732.6 | 2.509 | N/A |
| D2 · pilot · 72 · 1 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 715.2 | 2.894 | N/A |
| D3 · pilot · corrections · 1 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | 11.56 | N/A |
| D3 · pilot · corrections · 1 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | 5.908 | N/A |
| D3 · pilot · corrections · 1 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | 16.79 | N/A |
| D4 · pilot · mixed · 1 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 603.2 | 4.247 | N/A |
| D4 · pilot · mixed · 1 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 1,165 | 2.431 | N/A |
| D4 · pilot · mixed · 1 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 1,061 | 2.908 | N/A |
| D4 · pilot · mixed · 5 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 842.6 | 13.86 | N/A |
| D4 · pilot · mixed · 5 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 1,233 | 9.632 | N/A |
| D4 · pilot · mixed · 5 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 808.6 | 13.04 | N/A |
| D4 · pilot · mixed · 10 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 804.3 | 24.93 | N/A |
| D4 · pilot · mixed · 10 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 1,222 | 17.49 | N/A |
| D4 · pilot · mixed · 10 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 749.8 | 27.79 | N/A |
| D4 · pilot · read · 1 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 652.8 | 4.036 | N/A |
| D4 · pilot · read · 1 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 1,150 | 2.491 | N/A |
| D4 · pilot · read · 1 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 822.4 | 4.474 | N/A |
| D4 · pilot · read · 5 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 898.3 | 11.74 | N/A |
| D4 · pilot · read · 5 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 1,236 | 9.809 | N/A |
| D4 · pilot · read · 5 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 774.1 | 13.66 | N/A |
| D4 · pilot · read · 10 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 812.4 | 25.03 | N/A |
| D4 · pilot · read · 10 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 1,208 | 18.45 | N/A |
| D4 · pilot · read · 10 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | 771.6 | 27.91 | N/A |
| D6 · pilot · after · 1 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 0.1752 |
| D6 · pilot · after · 1 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 0.1115 |
| D6 · pilot · after · 1 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 0.148 |
| D6 · pilot · before · 1 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 0.1526 |
| D6 · pilot · before · 1 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 88.66 |
| D6 · pilot · before · 1 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 0.1511 |
| D6 · pilot · interrupted_batch · 1 · duckdb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 0.2011 |
| D6 · pilot · interrupted_batch · 1 · mongodb | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 88.67 |
| D6 · pilot · interrupted_batch · 1 · postgres | 03f928ecef2f | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 0.1728 |

![Ghi bài · bài/s](3-D1-articles_s.svg)

![Truy xuất ứng viên · P95 ms](3-D2-latency_p95_ms.svg)

![Cập nhật và đối soát · P95 ms](3-D3-latency_p95_ms.svg)

![Đọc đồng thời · truy vấn/s](3-D4-queries_s.svg)

![CPU trung bình · lõi](3-D123456-cpu_avg_cores.svg)

![RAM đỉnh · MiB](3-D123456-memory_peak_bytes.svg)

![Dung lượng · MiB](3-D123456-storage_bytes.svg)

![Chỉ mục · MiB](3-D123456-index_bytes.svg)

![Phục hồi · giây](3-D6-recovery_s.svg)

![Kiểm tra tính đúng và phục hồi · lượt lỗi](3-D06-failures.svg)

## gold1 · smoke · PRELIMINARY_NON_ISOLATED

2cpu-1073741824bytes · `b8666b02a3d64991438baac470c20a006371bef23692eaa6b8b2d8e0eeb8f8b5`

Số liệu sơ bộ, không dùng để xếp hạng.

| Kịch bản · số luồng đọc · DB | SHA dữ liệu | Đo | Lỗi | Trạng thái | Bài/s | Truy vấn/s | P95 ms | Phục hồi s |
|---|---|---:|---:|---|---:|---:|---:|---:|
| D0 · smoke · equivalence · 1 · duckdb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | N/A |
| D0 · smoke · equivalence · 1 · mongodb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | N/A |
| D0 · smoke · equivalence · 1 · postgres | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | N/A |
| D1 · smoke · batch · 1 · duckdb | d1cd0251ba88 | 1 | 0 | Sơ bộ | 278.2 | N/A | 28.86 | N/A |
| D1 · smoke · batch · 1 · mongodb | d1cd0251ba88 | 1 | 0 | Sơ bộ | 738.5 | N/A | 8.883 | N/A |
| D1 · smoke · batch · 1 · postgres | d1cd0251ba88 | 1 | 0 | Sơ bộ | 1,292 | N/A | 5.834 | N/A |
| D1 · smoke · single · 1 · duckdb | d1cd0251ba88 | 1 | 0 | Sơ bộ | 137.7 | N/A | 12.93 | N/A |
| D1 · smoke · single · 1 · mongodb | d1cd0251ba88 | 1 | 0 | Sơ bộ | 173.9 | N/A | 8.276 | N/A |
| D1 · smoke · single · 1 · postgres | d1cd0251ba88 | 1 | 0 | Sơ bộ | 486.1 | N/A | 2.877 | N/A |
| D2 · smoke · 4 · 1 · duckdb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | 864.4 | 3.321 | N/A |
| D2 · smoke · 4 · 1 · mongodb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | 1,651 | 1.676 | N/A |
| D2 · smoke · 4 · 1 · postgres | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | 1,827 | 1.516 | N/A |
| D2 · smoke · 72 · 1 · duckdb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | 880.1 | 2.763 | N/A |
| D2 · smoke · 72 · 1 · mongodb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | 1,566 | 1.705 | N/A |
| D2 · smoke · 72 · 1 · postgres | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | 2,081 | 1.412 | N/A |
| D3 · smoke · corrections · 1 · duckdb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | 12.92 | N/A |
| D3 · smoke · corrections · 1 · mongodb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | 6.686 | N/A |
| D3 · smoke · corrections · 1 · postgres | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | 3.83 | N/A |
| D4 · smoke · mixed · 1 · duckdb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | 725 | 2.874 | N/A |
| D4 · smoke · mixed · 1 · mongodb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | 1,276 | 1.787 | N/A |
| D4 · smoke · mixed · 1 · postgres | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | 1,661 | 1.486 | N/A |
| D4 · smoke · read · 1 · duckdb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | 703.7 | 2.937 | N/A |
| D4 · smoke · read · 1 · mongodb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | 1,265 | 1.798 | N/A |
| D4 · smoke · read · 1 · postgres | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | 1,715 | 1.403 | N/A |
| D6 · smoke · after · 1 · duckdb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 0.0902 |
| D6 · smoke · after · 1 · mongodb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 0.06428 |
| D6 · smoke · after · 1 · postgres | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 0.09169 |
| D6 · smoke · before · 1 · duckdb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 0.08894 |
| D6 · smoke · before · 1 · mongodb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 89.41 |
| D6 · smoke · before · 1 · postgres | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 0.08263 |
| D6 · smoke · interrupted_batch · 1 · duckdb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 0.1358 |
| D6 · smoke · interrupted_batch · 1 · mongodb | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 89.82 |
| D6 · smoke · interrupted_batch · 1 · postgres | d1cd0251ba88 | 1 | 0 | Sơ bộ | N/A | N/A | N/A | 0.1012 |

![Ghi bài · bài/s](4-D1-articles_s.svg)

![Truy xuất ứng viên · P95 ms](4-D2-latency_p95_ms.svg)

![Cập nhật và đối soát · P95 ms](4-D3-latency_p95_ms.svg)

![Đọc đồng thời · truy vấn/s](4-D4-queries_s.svg)

![CPU trung bình · lõi](4-D123456-cpu_avg_cores.svg)

![RAM đỉnh · MiB](4-D123456-memory_peak_bytes.svg)

![Dung lượng · MiB](4-D123456-storage_bytes.svg)

![Chỉ mục · MiB](4-D123456-index_bytes.svg)

![Phục hồi · giây](4-D6-recovery_s.svg)

![Kiểm tra tính đúng và phục hồi · lượt lỗi](4-D06-failures.svg)
