# Quy tắc làm việc trong dự án

Người dùng yêu cầu chủ động tạo nhiều agent khi có thể chia công việc song song để rút ngắn thời gian. Tự chọn số lượng phù hợp với nhiệm vụ và giới hạn của phiên, không cần hỏi lại về số lượng. Phân công phạm vi rõ ràng để tránh ghi đè thay đổi của nhau. Agent chính kiểm tra, tổng hợp kết quả và chịu trách nhiệm bàn giao.

## Git

Làm việc trên nhánh `feat/a2-incremental-medallion`. Không tự tạo hoặc chuyển sang nhánh khác trừ khi người dùng yêu cầu rõ ràng.

Sau mỗi nhiệm vụ có thay đổi trong Git, kiểm tra kết quả, chỉ stage các tệp và phần thay đổi thuộc nhiệm vụ, commit rồi push ngay lên cùng nhánh ở origin. Xác minh commit trên remote và báo mã commit. Không đưa dữ liệu gốc, thông tin bí mật hoặc thay đổi ngoài phạm vi vào commit. Tôn trọng yêu cầu riêng của người dùng nếu họ dặn chưa push. Nếu không thể push, giữ nguyên công việc, không force push và báo rõ trở ngại.
