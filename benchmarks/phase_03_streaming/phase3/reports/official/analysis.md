# Phân tích các phép đo Streaming

Phiên `official` có 215 lượt full, 215 lượt qua kiểm tra. Các lượt quick và pilot không được tính. [Chi tiết từng lượt](runs.csv) giữ trạng thái lỗi. [Thống kê theo lượt](summary.csv) và [thống kê theo tin](messages.csv) dùng lượt qua kiểm tra.

Số liệu theo lượt gồm trung bình, trung vị, độ lệch chuẩn mẫu, min, max và phân vị. Khi có từ 10 lượt, khoảng 95% cho trung bình dùng bootstrap 2.000 lần, seed 31. Phân vị theo tin dùng hạng làm tròn lên trên toàn bộ tin có số đo cùng kịch bản. P99 chỉ xuất hiện từ 100 mẫu và cần thận trọng với phần đuôi. Cột rỗng là chưa đo hoặc không đủ mẫu.

## Điều kiện so sánh

Mỗi cấu hình cần vượt B0, đủ ba lượt B0 và hai lượt độc lập mỗi kịch bản B1–B6 trong giới hạn 4 CPU, 5 GiB. Kiểm tra gồm hash dữ liệu, số bài lịch sử, số tin, kết quả so với S0, tin thiếu và đầu ra trùng. Các số đo của lượt thành công vẫn được mô tả khi cấu hình chưa đủ điều kiện xếp hạng.

| Cấu hình | Đạt / lượt ghi nhận | Đủ dữ liệu chấm điểm |
|---|---:|---|
| S0 | 43 / 43 | Có |
| S1 | 43 / 43 | Có |
| S2 | 43 / 43 | Có |
| S3 | 43 / 43 | Không |
| S4 | 43 / 43 | Có |

Xem các giá trị đầu vào và lý do loại trong [eligibility.csv](eligibility.csv).

## Định nghĩa điểm và độ nhạy

| Tiêu chí | Trọng số | Đại lượng |
|---|---:|---|
| Độ trễ thực | 30% | P95 đầu cuối (ms) của B1 trace tốc độ gốc |
| Tài nguyên | 25% | Trung bình bốn điểm từ trung vị CPU và RAM rỗi, CPU-giây/tin và RAM của B1 trace |
| Phục hồi | 20% | Trung bình các trung vị giây phục hồi của bốn điểm lỗi F1–F2, F5 và F6 |
| Lịch sử | 10% | Tỷ lệ P95 đầu cuối ở lịch sử lớn nhất so với nhỏ nhất trong B4 |
| Dồn tải | 10% | P95 đầu cuối ở đợt lớn nhất trong B2 |
| Thông lượng | 5% | Tốc độ đặt cao nhất qua mọi lượt kiểm tra bền vững trong B3 |

Chuẩn hóa min–max trên cấu hình đủ dữ liệu. Thông lượng càng cao càng tốt, các chi phí càng thấp càng tốt. Giá trị tốt nhất nhận 100 điểm, kém nhất nhận 0, nội suy tuyến tính giữa hai mức. Khi bằng nhau tất cả nhận 100. Số đo 0 được giữ nguyên, mẫu số 0 hoặc thiếu chỉ số khiến cấu hình chưa được chấm. Không có SLO dùng để biến điểm tương đối này thành cam kết hiệu năng.

Các phép thử độ nhạy tăng riêng trọng số thông lượng, phục hồi hoặc tài nguyên 20 điểm phần trăm, giảm các trọng số khác theo tỷ lệ. Trường hợp lịch sử lớn thay tỷ lệ tăng bằng P95 tuyệt đối tại mức lớn nhất. Trường hợp dồn tải chuyển 20 điểm phần trăm từ độ trễ thực sang B2. Chênh lệch điểm nhỏ phải được đọc cùng biến động giữa các lượt.

[Điểm từng tiêu chí](ranking.csv)

| Kịch bản | Cấu hình | Điểm | Hạng |
|---|---|---:|---:|
| base | S2 | 81.95 | 1 |
| base | S0 | 74.97 | 2 |
| base | S4 | 39.95 | 3 |
| base | S1 | 30.26 | 4 |
| throughput | S2 | 85.75 | 1 |
| throughput | S0 | 80.24 | 2 |
| throughput | S4 | 52.59 | 3 |
| throughput | S1 | 44.94 | 4 |
| fault | S2 | 79.94 | 1 |
| fault | S0 | 76.89 | 2 |
| fault | S4 | 54.96 | 3 |
| fault | S1 | 22.69 | 4 |
| resources | S2 | 84.29 | 1 |
| resources | S0 | 79.99 | 2 |
| resources | S4 | 31.42 | 3 |
| resources | S1 | 29.84 | 4 |
| largest_state | S2 | 79.72 | 1 |
| largest_state | S0 | 74.97 | 2 |
| largest_state | S4 | 37.04 | 3 |
| largest_state | S1 | 32.18 | 4 |
| burst_heavy | S2 | 64.67 | 1 |
| burst_heavy | S0 | 54.97 | 2 |
| burst_heavy | S1 | 50.26 | 3 |
| burst_heavy | S4 | 38.25 | 4 |

## Biểu đồ từ các lượt đo

- [01_latency](figures/01_latency.png) · [SVG](figures/01_latency.svg)
- [02_ecdf](figures/02_ecdf.png) · [SVG](figures/02_ecdf.svg)
- [03_stages](figures/03_stages.png) · [SVG](figures/03_stages.svg)
- [04_rates](figures/04_rates.png) · [SVG](figures/04_rates.svg)
- [05_sustainable](figures/05_sustainable.png) · [SVG](figures/05_sustainable.svg)
- [06_lag](figures/06_lag.png) · [SVG](figures/06_lag.svg)
- [07_drain](figures/07_drain.png) · [SVG](figures/07_drain.svg)
- [08_burst](figures/08_burst.png) · [SVG](figures/08_burst.svg)
- [09_latency_state](figures/09_latency_state.png) · [SVG](figures/09_latency_state.svg)
- [10_candidate_state](figures/10_candidate_state.png) · [SVG](figures/10_candidate_state.svg)
- [11_l2_state](figures/11_l2_state.png) · [SVG](figures/11_l2_state.svg)
- [12_ram_peak_state](figures/12_ram_peak_state.png) · [SVG](figures/12_ram_peak_state.svg)
- [13_recovery](figures/13_recovery.png) · [SVG](figures/13_recovery.svg)
- [14_fault_lag](figures/14_fault_lag.png) · [SVG](figures/14_fault_lag.svg)
- [15_anomalies](figures/15_anomalies.png) · [SVG](figures/15_anomalies.svg)
- [16_idle_cpu](figures/16_idle_cpu.png) · [SVG](figures/16_idle_cpu.svg)
- [17_idle_ram](figures/17_idle_ram.png) · [SVG](figures/17_idle_ram.svg)
- [18_cpu_article](figures/18_cpu_article.png) · [SVG](figures/18_cpu_article.svg)
- [19_heavy_ram](figures/19_heavy_ram.png) · [SVG](figures/19_heavy_ram.svg)
- [20_startup](figures/20_startup.png) · [SVG](figures/20_startup.svg)
