# Phase 6.3 · Phương pháp đề xuất để duyệt

**WAITING_FOR_EXECUTION** · [Ma trận CSV](../phase6/reports/matrix.csv) · [Cấu hình](../phase6/config/benchmark.yaml) · [Trọng số](../phase6/config/scoring.yaml) · [Lệnh tái lập](../phase6/README.md)

## Ma trận và ước lượng

| Vòng | Ứng viên | Ô | Lượt làm nóng | Lượt kiểm tra hoặc đo | Yêu cầu logic kể cả làm nóng | Thời gian giả định |
|---|---:|---:|---:|---:|---:|---:|
| 0 · Correctness S | 5 | 5 | 0 | 5 | 155 | 17 phút |
| 1 · Pilot S | 5 | 5 | 5 | 5 | 350 | 13 phút |
| 2 · Chính thức S/M/L | 5 | 50 | 50 | 150 | 76.460 | 8 giờ 31 phút |
| 3 · Stress XL, hoãn | 5 | 5 | 5 | 15 | 10.000 | 48 phút |

**Khoảng 9 giờ 01 phút cho vòng 0–2** khi chạy tuần tự theo giả định. Đây là dự toán để sắp lịch. Chưa có dữ liệu pilot. Mỗi lần giả định 60 giây khởi động, 150 ms mỗi yêu cầu, 10 giây nạp hoặc refresh. Với AQ8 tính 14 lần nạp và thay thế gồm nạp đầu, 12 chuyển trạng thái, một refresh lại. Chưa tính tải image, dừng chờ tài nguyên, thời gian ghi đối chứng, sự cố hay overhead dọn dẹp. Không nhân tốc độ lên theo số luồng. Sau pilot cần cập nhật dự toán, công bố cấu hình đã thử và duyệt lại nếu thay ma trận.

Đơn vị đếm là một lần gọi logic. Một lệnh có thể tạo nhiều thao tác DB. AQ8 tính một chuỗi 12 thay đổi. Ô đọc khi ghi gồm 120 yêu cầu đọc và một chuỗi ghi mỗi lượt. Chi phí xác minh và truy vấn mồi ngoài khoảng lấy mẫu không nằm trong số yêu cầu. Ước lượng dự phòng 16 GiB đĩa trống cho image, dữ liệu, tệp tạm và kết quả, cần kiểm lại với dung lượng thực sau build. Không chạy XL bằng L hoặc tự giảm tập.

## Từng vòng

1. Mỗi ứng viên phải đọc lại đủ sáu bảng S, so schema, từng dòng theo khóa, tính duy nhất và quan hệ. So 31 kết quả theo [catalog 2.0](../phase6/v2/queries.json). ID nguyên và NULL phải khớp tuyệt đối. Sai số thực tương đối hoặc tuyệt đối tối đa 1e-9. Giữ thứ tự trang, thứ tự AQ8, và bội số hàng. Truy vấn không hỗ trợ hoặc sai kết quả làm trượt cổng. Phải điều tra và báo trước khi thay đổi ma trận. B3 và C7 nằm ngoài phạm vi.
2. Pilot có 35 yêu cầu mỗi lượt, một client. Bộ cố định A1, B1, C1, cross, F3, H1, G3 chạm AQ1–AQ7. Lưu plan đại diện của phép nhóm gần nhất, kiểm tra pushdown, CPU, RAM, thời gian và lỗi. Không loại ứng viên vì chậm. Chưa thực hiện tuning thực nghiệm.
3. Mỗi ứng viên có 10 ô chính thức. Một ô cold B1, một ô warm hỗn hợp bảy nhóm, ba ô dashboard gồm A1/B1/C1/H1/H3 với 1, 4, 8 người, ba ô scaling S/M/L với cùng A1/B1/cross/F3/H1, một ô đọc A1 khi cập nhật và một ô đồng bộ. Tải đóng, thứ tự xáo trộn cố định theo seed 62026. Các bộ lọc H2 đầy đủ ở vòng kiểm đúng. Cùng số yêu cầu và tham số trên từng ứng viên. Xem [ánh xạ native và hybrid](phase6_2_technology_design.md).
4. XL 100.000 vụ chỉ mở sau khi phân tích pilot và đánh giá lại tài nguyên. Chưa có manifest XL, chưa được phép chạy. Nếu mở, mọi ứng viên đủ điều kiện dùng cùng quy tắc.

## Đo công bằng

- Mỗi lượt dùng stack riêng. Lượt 0 làm nóng quy trình, lượt 1–3 chạy độc lập từ trạng thái mới. Warm có thêm một truy vấn mồi mỗi mã trong cùng process trước khi lấy mẫu. Cold là lần gọi đầu sau nạp và kiểm số dòng, chưa xóa OS page cache. Cold chỉ có một mẫu mỗi lượt nên chỉ diễn giải thời gian từng lần. Không gán ý nghĩa phân vị đuôi cho cỡ mẫu nhỏ.
- Mỗi stack có tối đa 8 CPU logic và 5 GiB RAM, kể cả client, Mongo và engine phụ. [Phân bổ theo stack](phase6_2_technology_design.md). Đã kiểm cấu hình tĩnh, chưa chứng minh đủ RAM khi chạy thật. Host quan sát nằm ngoài stack. Chạy một ứng viên mỗi lần, không chạy cùng Phase 5. Không bỏ qua cổng khi thiếu tài nguyên hoặc khi có container khác chạy.
- Isolated đo sau nạp khi engine đã có dữ liệu. E2E gồm Mongo staging cô lập, chi phí đồng bộ, bản sao, công bố, logic truy vấn và trả kết quả trong process, chưa có HTTP hay Streamlit. Gold thử nghiệm dùng các khối Arrow IPC có checksum trên Mongo. AN0 và AN4 dùng cùng tiến trình Mongo với namespace truy vấn riêng. Không quy toàn bộ CPU Mongo cho chi phí gia tăng. Báo riêng footprint DB nguồn, bản sao, lượt ghi không có đọc và tổng stack. Silver và bảng kiểm kê Bronze giữ snapshot riêng. I2 là đọc số liệu đã tổng hợp, I1 kết hợp nhiều tầng. Không xếp I2 cùng phép quét thô.
- AQ8 đo từ sau khi Mongo xác nhận đổi con trỏ tới khi đọc được đúng watermark và số vụ. Kiểm tiếp từng dòng và các chỉ số nhóm sau mỗi bước. Đọc ghim phiên bản, nên truy vấn đang chạy được trả phiên bản nó đã ghim. Đo cửa sổ có thể cũ qua độ trễ công bố và số lần trả watermark cũ khi có ghi. Luồng đọc chạy 10 yêu cầu song song với mỗi lần ghi, bốn client. Không đảm bảo mọi yêu cầu đều trùng thời điểm commit. Báo thời gian ghi đối chứng riêng, tránh suy ra tác động khi mẫu không chồng lấn.
- Bước chuyển dữ liệu chỉ tải lại khối thay đổi, ghi số byte và thời gian. Mỗi engine hiện xây lại thế hệ phản chiếu đầy đủ. Cột incremental_refresh_ms giữ NULL cho đến khi có cập nhật theo dòng thật. Đo full refresh tách riêng với lần đọc lại toàn bộ nguồn. Không coi chuyển khối tăng dần là CDC sản xuất.

## Chỉ số và kiểm soát chạy lại

Mỗi lần lưu JSON riêng gồm mã phiên, engine và phiên bản, git, hash cấu hình, máy, tập và checksum, scenario, repetition, từng query và hash kết quả, lỗi và trạng thái. Đồng hồ đơn điệu cho latency, UTC cho mốc commit và công bố. QPS tính trên toàn khoảng thực thi kể cả kiểm tra và định dạng phía client. Latency truy vấn dừng trước đối chiếu reference. P50, P95 và P99 dùng nearest rank, P99 chỉ hiện từ 1.000 mẫu thành công trong cùng phân bố. Với ma trận hiện tại đa số P99 sẽ trống. Ghi mean, max, tỷ số P95/P50, QPS thành công, timeout và hệ số biến thiên độ lệch chuẩn quần thể trên trung bình. Không gộp cold, warm hoặc các QID khác nhau để kết luận về đuôi một truy vấn.

Monitor ghi CPU-giây, số lõi trung bình và đỉnh, RAM trung bình và đỉnh, cgroup I/O, throttling và OOM. Host lấy mẫu Docker theo dịch vụ và tổng RAM đồng thời trong host-*.log. Tệp log chứa JSON, ghi cả lượt hỏng trước khi client khởi động. Khoảng ngắn thiếu hai điểm lấy mẫu không đủ để suy CPU delta. Theo dõi snapshot, index theo khả năng adapter và dung lượng tạm. Chỉ số không thu được phải giữ trống. Timeout 60 giây cho một truy vấn và 840 giây cho chuỗi cập nhật. Timeout cứng có tệp .timeout và log host ngay cả khi client không kịp ghi JSON hoàn chỉnh.

Phiên khóa mã đo, cấu hình, manifest, image và phần cứng. Không ghi đè lần đã đạt. Lỗi dừng lượt và lưu bằng chứng, khi chạy lại cùng lệnh sẽ bỏ qua các lượt đã đạt. Không lựa chọn thủ công lượt nhanh nhất. Mọi lỗi phải được công bố và xử lý trước xếp hạng. Nếu sửa cấu hình cần khóa phiên mới. Chưa hỗ trợ chuyển kết quả khác chữ ký qua phiên. [Bộ tổng hợp](../phase6/benchmark/summary.py) ghi CSV và vẽ SVG khi có dữ liệu thật.

## Chấm điểm dự kiến, chưa duyệt

| Trục | Đề xuất | Ưu tiên độ mới | Giới hạn tài nguyên |
|---|---:|---:|---:|
| Hiệu năng truy vấn | 35 | 25 | 25 |
| Đồng thời | 20 | 20 | 15 |
| Độ mới và cập nhật | 20 | 30 | 20 |
| Tài nguyên | 15 | 15 | 30 |
| Vận hành | 10 | 10 | 10 |

[Hàm sensitivity](../phase6/benchmark/scoring.py) chỉ nhận tập đủ hồ sơ và cờ duyệt. Loại khỏi so điểm khi sai correctness. Không gán điểm cho chỉ số thiếu, unsupported hay không hữu hạn. Nếu thiếu nhóm hoặc dữ liệu cần thiết thì hoãn công bố xếp hạng. Với chỉ số càng cao càng tốt dùng (x−min)/(max−min), chỉ số càng thấp càng tốt dùng phần bù. Đồng hạng cho cùng điểm. Trước tiên lấy trung bình ba lượt trong mỗi ô, cân đều các ô cùng nhóm, trung bình chỉ số trong nhóm AQ, sau đó cân đều các nhóm áp dụng trong từng trục. Nhân trọng số trục cuối cùng. Trục hiệu năng dùng P50, P95 và QPS, đồng thời dùng P95 và QPS tại 4/8 client, độ mới dùng P95 sync và full refresh, tài nguyên dùng CPU-giây mỗi yêu cầu, RAM đỉnh và dung lượng.

Vận hành là đánh giá định tính có bằng chứng. Đếm dịch vụ bổ sung, bản sao và số công việc thủ công bắt buộc trong ba tình huống nâng schema, restart và dựng lại dữ liệu. Chấm mỗi tình huống 0 nếu tự động, 1 nếu cần lệnh đã tài liệu hóa, 2 nếu phải khôi phục thủ công nhiều bước. Lưu căn cứ kèm hồ sơ. Độ nhạy áp dụng cùng dữ liệu cho cả ba bộ trọng số, công bố thay đổi thứ tự. Không đổi trọng số sau khi xem hiệu năng để ưu tiên một ứng viên.
