# Kiểm tra tính tương đương của Batch A2

Mỗi tải cần hai lượt B0 cùng trạng thái đầu vào, cùng đầu ra và đều vượt kiểm tra nội bộ. Một cặp chỉ được đưa vào biểu đồ khi cả hai lượt đều khớp B0. Bảng CSV vẫn giữ các giá trị đo được của lượt bị loại và để trống trung bình nếu cặp chưa đạt.

Kiểm tra sau khi đóng cơ sở dữ liệu bao gồm checkpoint, fingerprint, nhãn lọc, trường trích xuất, trạng thái trùng và khóa bài gốc, tập bài của từng vụ, bài chờ duyệt, thương vong và bằng chứng ghép vụ. Khóa so sánh sự kiện là danh sách khóa bài đã sắp xếp. SHA-256 tổng hợp các mã băm từng nhóm theo quy tắc Phase 0.2. Phép kiểm này đo sự nhất quán với B0, chưa xác nhận độ chính xác của tin so với thực tế.

## Normal

Chưa có hai lượt B0 hợp lệ và nhất quán để làm mốc.

| Cấu hình | Lượt 1 | Lượt 2 | Đủ điều kiện |
|---|---|---|---|
| B0 | no_baseline | missing | Không |
| B1 | no_baseline | missing | Không |
| B2 | no_baseline | no_baseline | Không |
| B3 | no_baseline | no_baseline | Không |

## Stress

Chưa có hai lượt B0 hợp lệ và nhất quán để làm mốc.

| Cấu hình | Lượt 1 | Lượt 2 | Đủ điều kiện |
|---|---|---|---|
| B0 | no_baseline | missing | Không |
| B1 | no_baseline | missing | Không |
| B2 | no_baseline | missing | Không |
| B3 | no_baseline | missing | Không |

Các mã gồm `ok` (khớp B0), `missing` (thiếu lượt), `failed` (lỗi thực thi), `invalid` (thiếu bằng chứng hoặc kiểm tra nội bộ thất bại), `no_baseline` (thiếu mốc), `different_input` (khác trạng thái) và `different_output` (khác kết quả).
