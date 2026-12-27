# Pilot A2 Streaming · Phase 3 V2

Giới hạn 8 CPU và 5 GiB. Mỗi cấu hình dùng một lượt pilot riêng với cùng tập bài. Chỉ xét lượt đúng và có đủ số đo. Ưu tiên lần lượt ít tin chờ khi dừng, P95 thấp, ít giây CPU/tin và RAM đỉnh thấp. Nếu đồng hạng thì chọn phương án đầu trong lưới. Dấu ★ chỉ cấu hình được chọn.

| Engine · lượt | Partition | Worker | Lô | Trạng thái | Chờ | P95 ms | CPU s/tin | RAM đỉnh MiB | Khởi động s |
|---|---:|---:|---:|---|---:|---:|---:|---:|---:|
| [S0 · 1](../results/pilot/a2v2-S0-P-paced-1-8-d4c586b6fe.json) | 1 | 1 | 1 | completed | 9 | 2979,80 | 0,418 | 1336,04 | 6,05 |
| [S0 · 2 ★](../results/pilot/a2v2-S0-P-paced-2-8-b6c9254fcc.json) | 1 | 1 | 16 | completed | 9 | 2905,95 | 0,348 | 1337,86 | 4,10 |
| [S1 · 1](../results/pilot/a2v2-S1-P-paced-1-8-ef26a87dc1.json) | 4 | 2 | 8 | completed | 9 | 3676,84 | 0,452 | 2115,07 | 3,77 |
| [S1 · 2](../results/pilot/a2v2-S1-P-paced-2-8-231f484713.json) | 8 | 4 | 16 | completed | 9 | 3807,55 | 0,456 | 3106,86 | 3,61 |
| [S1 · 3](../results/pilot/a2v2-S1-P-paced-3-8-8bad4aa6cc.json) | 8 | 6 | 16 | completed | 9 | 2484,25 | 0,396 | 3143,92 | 4,28 |
| [S1 · 4 ★](../results/pilot/a2v2-S1-P-paced-4-8-eb33dc3b2f.json) | 8 | 8 | 16 | completed | 9 | 2378,02 | 0,416 | 3203,93 | 3,66 |
| [S2 · 1](../results/pilot/a2v2-S2-P-paced-1-8-85bb910b16.json) | 4 | 2 | 4 | completed | 9 | 2867,37 | 0,410 | 2513,80 | 10,69 |
| [S2 · 2 ★](../results/pilot/a2v2-S2-P-paced-2-8-1ff4831782.json) | 8 | 2 | 8 | completed | 9 | 2830,06 | 0,384 | 2518,53 | 11,13 |
| [S3 · 1 ★](../results/pilot/a2v2-S3-P-paced-1-8-58049cee1c.json) | 4 | 2 | 8 | completed | 9 | 4736,17 | 0,797 | 2708,77 | 9,55 |
| [S3 · 2](../results/pilot/a2v2-S3-P-paced-2-8-ea93da4c5e.json) | 8 | 3 | 16 | completed | 13 | 5385,18 | 0,872 | 3145,12 | 8,21 |
| [S4 · 1 ★](../results/pilot/a2v2-S4-P-paced-1-8-a438fa9679.json) | 4 | 2 | 8 | completed | 9 | 8385,34 | 0,924 | 2576,08 | 7,78 |
| [S4 · 2](../results/pilot/a2v2-S4-P-paced-2-8-97ffd457d3.json) | 8 | 3 | 16 | completed | 9 | 9142,44 | 1,426 | 3031,99 | 7,58 |

[Cấu hình khóa từ pilot](../frozen.json). Trước khi đo chính thức phải kiểm tra tính đúng và phục hồi của cả năm engine.

265 lượt, 28,235 tin. Dự kiến 4,74 giờ. Nếu tốc độ xử lý giảm một nửa, mô hình cho 7,48 giờ.

Lấy thời gian cố định của pilot sau khi trừ phần xử lý rồi cộng phần lớn hơn giữa lịch phát và số tin chia tốc độ hoàn tất pilot. Dự phòng 1 giây mỗi 1.000 bài lịch sử, thêm thời gian khởi động khi thử dừng tiến trình và 5 giây khi ngắt dịch vụ. Đây là dự toán từ pilot ngắn, chưa tính chi phí thử lại. [Chi tiết dự toán](estimates.csv)

## Các lượt kiểm tra ngoài bộ chính thức

| Engine | Nhóm | Kịch bản | Trạng thái | Đúng | Thiếu | Trùng | Phục hồi s |
|---|---|---|---|---|---:|---:|---:|
| [S0](../results/diagnostic/a2v2-S0-B5-after-1-8-63b2cdb1d4.json) | diagnostic | after | completed | pass | 0 | 0 | 3,68 |
| [S0](../results/diagnostic/a2v2-S0-B5-before-1-8-d0cc6f2889.json) | diagnostic | before | completed | pass | 0 | 0 | 7,48 |
| [S3](../results/diagnostic/a2v2-S3-B5-after-1-8-40bb0ac990.json) | diagnostic | after | completed | pass | 0 | 0 | 7,90 |
| [S3](../results/diagnostic/a2v2-S3-B5-before-1-8-89a5c0bce5.json) | diagnostic | before | completed | pass | 0 | 0 | 19,19 |
| [S0](../results/edges/a2v2-S0-B0-cross-1-8-782cca3cdf.json) | edges | cross | failed | pending | 0 | 0 | — |
| [S0](../results/edges/a2v2-S0-B0-cross-1-8-9118850e69.json) | edges | cross | completed | pass | 0 | 0 | — |
| [S0](../results/edges/a2v2-S0-B0-cross-1-8-f83ac52b75.json) | edges | cross | completed | pass | 0 | 0 | — |
| [S1](../results/edges/a2v2-S1-B0-cross-1-8-b6315023ad.json) | edges | cross | completed | pass | 0 | 0 | — |
| [S1](../results/edges/a2v2-S1-B0-cross-1-8-c0f844e250.json) | edges | cross | completed | pass | 0 | 0 | — |
| [S2](../results/edges/a2v2-S2-B0-cross-1-8-7dd598a6b2.json) | edges | cross | completed | pass | 0 | 0 | — |
| [S2](../results/edges/a2v2-S2-B0-cross-1-8-bd7bfc58d6.json) | edges | cross | completed | pass | 0 | 0 | — |
| [S3](../results/edges/a2v2-S3-B0-cross-1-8-639ec68860.json) | edges | cross | completed | pass | 0 | 0 | — |
| [S3](../results/edges/a2v2-S3-B0-cross-1-8-909f4d3b6d.json) | edges | cross | completed | pass | 0 | 0 | — |
| [S4](../results/edges/a2v2-S4-B0-cross-1-8-5b9dc18296.json) | edges | cross | completed | pass | 0 | 0 | — |
| [S4](../results/edges/a2v2-S4-B0-cross-1-8-7c0d8b43b7.json) | edges | cross | completed | pass | 0 | 0 | — |
| [S0](../results/recovery/a2v2-S0-B5-after-1-8-3125396271.json) | recovery | after | completed | pass | 0 | 0 | 3,39 |
| [S0](../results/recovery/a2v2-S0-B5-before-1-8-8ddedbd59b.json) | recovery | before | completed | pass | 0 | 0 | 7,69 |
| [S1](../results/recovery/a2v2-S1-B5-after-1-8-272d9b0c4b.json) | recovery | after | completed | pass | 0 | 0 | 3,64 |
| [S1](../results/recovery/a2v2-S1-B5-before-1-8-6b8302e737.json) | recovery | before | completed | pass | 0 | 0 | 15,48 |
| [S2](../results/recovery/a2v2-S2-B5-after-1-8-ed318af4e4.json) | recovery | after | completed | pass | 0 | 0 | 3,78 |
| [S2](../results/recovery/a2v2-S2-B5-before-1-8-5e295a4169.json) | recovery | before | completed | pass | 0 | 0 | 9,88 |
| [S3](../results/recovery/a2v2-S3-B5-after-1-8-fc0e35cee4.json) | recovery | after | completed | pass | 0 | 0 | 7,46 |
| [S3](../results/recovery/a2v2-S3-B5-before-1-8-39e51d24c6.json) | recovery | before | completed | pass | 0 | 0 | 14,52 |
| [S4](../results/recovery/a2v2-S4-B5-after-1-8-d10191c06e.json) | recovery | after | completed | pass | 0 | 0 | 4,21 |
| [S4](../results/recovery/a2v2-S4-B5-before-1-8-7251e53ddd.json) | recovery | before | completed | pass | 0 | 0 | 9,04 |
