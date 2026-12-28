# Dataset Analytics v3

Giữ nguyên [S thật](../phase6/datasets/manifests/S.json) và reference 2.0 với 1.496 vụ, 3.228 bài Gold và 238.106 dòng Silver. Hai bộ M/L v2 vẫn ở vị trí cũ. V3 đọc lại S sau kiểm tra SHA-256. Phiên mới ghi vào `data_artifacts/phase6/datasets/v3/<axis>/<size>`, khóa công khai ở `phase6/datasets/manifests/v3/<axis>`. Không ghi đè khi checksum khác. Chưa sinh M/L v3 trong lúc Phase 5 chạy.

| Bộ | Số vụ | Phạm vi |
|---|---:|---|
| S | 1.496 | Dữ liệu thật, correctness, pilot, workload chính |
| M | 5.000 | Scaling |
| L | 15.000 | Scaling |
| XL | 100.000 | Stress tùy chọn, phải kiểm RAM và đĩa riêng |

**Gold** giữ nguyên số hàng Silver ngoài nhóm đủ điều kiện. **E2E** tăng nhóm nền theo tỷ lệ số vụ đích chia 1.496, lấy tròn số dòng. Các bài đủ điều kiện luôn đi cùng Gold. B4 dùng E2E để Q9 thực sự gặp catalog lớn. Có thể tạo riêng bộ Gold để nghiên cứu dung lượng, không đưa thêm vào ma trận chính.

Seed 60228 hoán vị cân bằng toàn cụm bài và lấy pending theo tỷ lệ thực. Đổi ID, ánh xạ lại anchor, link, bằng chứng và dịch thời gian theo cụm 0–2 ngày. Giữ văn bản, nguồn, ngôn ngữ, payload và giá trị thiếu. Trường văn bản gốc có thể vẫn nhắc ngày công bố ban đầu. Không suy luận tai nạn thực từ tập mô phỏng.

Builder từ chối sai khóa, quan hệ, số lượng thành viên, biên thời gian hoặc độ dài trung bình payload, bằng chứng lệch quá 20%. Manifest ghi dung lượng logic, byte Parquet, SHA-256 từng bảng, phân bố thương vong, tháng, quốc gia, nguồn, ngôn ngữ và NULL. So lại phân bố và mức tăng dung lượng sau khi tạo. Nén lặp có thể làm byte vật lý tăng khác tỷ lệ số dòng. Kiểm kê Bronze khác cohort được báo riêng. Xem [lệnh tái lập](../phase6/README.md).
