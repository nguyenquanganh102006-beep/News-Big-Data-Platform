# V2 · Kết quả thử cấu hình

[Tiến độ](progress.md) · [Tất cả lượt](runs.csv) · [Tổng hợp](summary.csv) · [JSON gốc](../results/)

Mỗi cấu hình thử trên 16 bài riêng, 5 tin/giây trong 3,2 giây sau làm nóng. Hạn mức 8 CPU, 5 GiB. Chỉ xét lượt đúng đầu ra và đủ số đo. Ưu tiên lần lượt ít tin chờ khi dừng, P95 thấp, ít giây CPU/tin và RAM đỉnh thấp. Nếu bằng nhau lấy phương án đầu trong danh sách khóa trước. Ở cỡ mẫu này P95 hạng gần nhất là giá trị lớn nhất. Chưa thể kết luận về tải liên tục.

| Engine · lượt | Partition | Worker | Lô | Trạng thái | Chờ | P95 ms | CPU s/tin | Đỉnh MiB | Khởi động s |
|---|---:|---:|---:|---|---:|---:|---:|---:|---:|
| [S0 · 1 ★](../results/pilot/v2-S0-P-paced-1-8-827d39434c.json) | 1 | 1 | 1 | completed | 9 | 5442,66 | 0,378 | 1330,79 | 4,70 |
| [S0 · 2](../results/pilot/v2-S0-P-paced-2-8-36dca836ce.json) | 1 | 1 | 16 | completed | 9 | 5464,95 | 0,312 | 1393,47 | 5,01 |
| [S1 · 1 ★](../results/pilot/v2-S1-P-paced-1-8-1ad50d422a.json) | 4 | 2 | 8 | completed | 9 | 4799,20 | 0,326 | 2071,60 | 4,14 |
| [S1 · 2](../results/pilot/v2-S1-P-paced-2-8-b4076f4fea.json) | 8 | 4 | 16 | completed | 9 | 7964,74 | 0,585 | 2976,76 | 3,85 |
| [S2 · 1 ★](../results/pilot/v2-S2-P-paced-1-8-bb7a9028fa.json) | 4 | 2 | 4 | completed | 9 | 4890,16 | 0,337 | 2172,15 | 10,91 |
| [S2 · 2](../results/pilot/v2-S2-P-paced-2-8-06b6a2e3a7.json) | 8 | 2 | 8 | completed | 15 | 9009,94 | 0,603 | 2199,18 | 9,58 |
| [S3 · 1](../results/pilot/v2-S3-P-paced-1-8-488a75023b.json) | 4 | 2 | 8 | completed | 13 | 6916,85 | 0,855 | 2602,68 | 9,07 |
| [S3 · 2 ★](../results/pilot/v2-S3-P-paced-2-8-a183a783eb.json) | 8 | 3 | 16 | completed | 12 | 11048,13 | 1,070 | 3066,16 | 8,64 |
| [S4 · 1 ★](../results/pilot/v2-S4-P-paced-1-8-3f7f2111b1.json) | 4 | 2 | 8 | completed | 9 | 5163,60 | 0,394 | 2558,98 | 7,78 |
| [S4 · 2](../results/pilot/v2-S4-P-paced-2-8-cf00b29833.json) | 8 | 3 | 16 | completed | 9 | 7224,20 | 0,789 | 2535,30 | 6,05 |

★ [Cấu hình đã khóa](../frozen.json). Việc khóa cấu hình không khởi động thí nghiệm chính thức.

![Kết quả pilot](figures/pilot.png)

## Kiểm tra biên và phục hồi

| Engine | Kịch bản | Trạng thái | Đúng | Thiếu | Trùng | Phục hồi s |
|---|---|---|---|---:|---:|---:|
| [S0](../results/edges/v2-S0-B0-cross-1-8-7a413ee3f3.json) | cross | completed | pass | 0 | 0 | — |
| [S1](../results/edges/v2-S1-B0-cross-1-8-b4584cb4df.json) | cross | completed | pass | 0 | 0 | — |
| [S2](../results/edges/v2-S2-B0-cross-1-8-7db3b0052b.json) | cross | completed | pass | 0 | 0 | — |
| [S3](../results/edges/v2-S3-B0-cross-1-8-026bdcfd90.json) | cross | completed | pass | 0 | 0 | — |
| [S4](../results/edges/v2-S4-B0-cross-1-8-196f69450a.json) | cross | completed | pass | 0 | 0 | — |

## Ngân sách dự kiến

165 lượt dự kiến phát 27,580 tin, cần khoảng 5,17 giờ. Khi tốc độ xử lý giảm một nửa, mô hình cho 8,78 giờ. Riêng lịch phát và chờ rỗi chiếm 1,31 giờ. Dự trù 5,25 GiB cho kết quả và trạng thái nếu giữ mọi bản sao. Ổ chứa báo cáo còn 111,49 GiB tại lúc tổng hợp.

Mỗi lượt gồm phần cố định đo từ thời gian tổng pilot trừ thời gian xử lý, cộng phần lớn hơn giữa lịch phát và số tin chia tốc độ hoàn tất pilot. Dự phòng 1 giây mỗi 1.000 bài lịch sử, một lần khởi động thêm khi tiến trình dừng, 5 giây khi mất kết nối. Tốc độ pilot bị giới hạn bởi lịch phát 5 tin/s và chưa phản ánh L1 ở lịch sử lớn. Đây là kịch bản lập lịch, chưa đo công suất.

Dung lượng JSON ước theo byte mỗi tin từ tệp pilot. Cộng dung lượng state, checkpoint đã đo nếu có và 4 KiB dự phòng mỗi bài lưu hoặc phát. Chưa gồm lớp ảnh Docker, nhật ký, Kafka, các bản sao HDFS hay mức tăng bất thường lúc khôi phục. Dung lượng trống ổ báo cáo không phản ánh trực tiếp ổ đĩa ảo Docker.

Thứ tự đề xuất là B0, B1, B2, B4, B5, B6 và B7. Mỗi kịch bản khởi đầu bằng S0 để đối chiếu đầu ra. B0 có ba lượt, các kịch bản khác hai lượt. B3 dùng lại số đo B7. Các lượt thử pilot, kiểm tra biên, phục hồi và cầu nối CPU nằm ngoài 165 lượt.

[Chi phí theo từng tải](estimates.csv)

## Độ phức tạp vận hành

Theo [quy tắc đã công bố](../README.md), tiêu chí đơn giản trừ 5 trong 25 điểm cho mỗi loại phụ thuộc. S1 dùng pool ngoài framework. S2 dùng IPC và changelog. S3 dùng JVM và checkpoint riêng. S4 dùng JVM, IPC, checkpoint và pool. Chưa tính điểm tổng khi thiếu các lượt chính thức.
