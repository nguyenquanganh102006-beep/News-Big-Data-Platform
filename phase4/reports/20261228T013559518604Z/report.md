# Phase 4 · Gold Database

153 lượt đã ghi, kể cả khởi động và lỗi.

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

![Ghi bài · bài/s](2-D1-articles_s.svg)

![Truy xuất ứng viên · P95 ms](2-D2-latency_p95_ms.svg)

![Cập nhật và đối soát · P95 ms](2-D3-latency_p95_ms.svg)

![Đọc đồng thời · truy vấn/s](2-D4-queries_s.svg)

![CPU trung bình · lõi](2-D123456-cpu_avg_cores.svg)

![RAM đỉnh · MiB](2-D123456-memory_peak_bytes.svg)

![Dung lượng · MiB](2-D123456-storage_bytes.svg)

![Chỉ mục · MiB](2-D123456-index_bytes.svg)

![Phục hồi · giây](2-D6-recovery_s.svg)

![Kiểm tra tính đúng và phục hồi · lượt lỗi](2-D06-failures.svg)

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
