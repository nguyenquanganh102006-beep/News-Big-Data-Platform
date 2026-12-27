# Phương pháp đo Gold A2

## Phạm vi và dữ liệu

[prepare.py](../phase4/prepare.py) chỉ đọc Silver đã trích xuất. Đối chiếu SHA-256, khóa, thứ tự ngày đăng UTC, số bài đủ điều kiện và bản ghi tham chiếu. [Manifest](../phase4/manifest.json) ghi checksum, phân phối tháng, tỉnh, ngôn ngữ và nguồn số liệu. Dữ liệu gốc nằm ngoài Git.

| Mẫu | Cách chọn sau khi sắp theo pub_date và article_key | Mục đích |
|---|---|---|
| Smoke | 100 bài đầu | Kiểm tra tích hợp nhỏ |
| Pilot | 200 bài tiếp theo | Kiểm tra chi phí, index và tài nguyên |
| S | 300 bài cuối | Mốc nhỏ |
| M | 1.200 bài cuối | Tải đồng thời và phục hồi |
| L | Toàn bộ 3.228 bài đủ điều kiện | Mốc thực lớn nhất |

Đơn vị trên là bài. Các tập lồng nhau và không nhân bản sự kiện. Snapshot chỉ có 1.496 sự kiện canonical. Không có căn cứ đo mốc 5.000 và 20.000 sự kiện thật. Pilot riêng về thao tác và lịch chạy, các bài pilot có mặt trong L. Phân phối địa lý và thời gian có thể khác giữa các mốc. Phải xem số sự kiện và mật độ ứng viên thực tế trước khi quy chênh lệch cho kích thước DB.

[reference.py](../phase4/reference.py) chạy riêng khi đủ tài nguyên. Từ Silver, chạy apply_gold thật với ngưỡng A2, nhánh provisional 4 giờ và canonical 72 giờ. Trạng thái stream đặt unchecked cho tập so sánh chung đã chọn, không chạy L1 hay suy rộng sang các bài bị loại trước đây. Không chạy lại crawl, Kafka, lọc hoặc trích xuất. Thu delta theo từng giao dịch, giữ bằng chứng, kết quả gán và duyệt. Mô hình và bộ nhớ của tiến trình tạo tham chiếu được giải phóng trước khi đo. Các adapter nhận cùng delta có hash. Oracle dùng DuckDB A2, tách biệt với adapter DuckDB được đo. Adapter này nhúng DuckDB với schema chiếu phục vụ benchmark. Chi phí không đại diện toàn bộ runtime A2.

Dữ liệu gốc hoàn toàn thực. Có ba điều khiển nhân tạo nhằm ép đường xử lý cụ thể gồm sửa số người bị thương, gỡ bài và truy vấn ngoài khoảng thời gian. Ghi rõ trong profile, không tính như sự kiện thật. Mọi phép đo là chi phí tầng lưu trữ sau quyết định nghiệp vụ, trừ D2 và phần đọc D4 có dựng ứng viên. Không đo lại chi phí chọn sự kiện bằng NLP.

## Ma trận

| Nhóm | Thao tác và kiểm tra |
|---|---|
| D0 | Đối chiếu toàn bộ phiên bản, quan hệ, review, bằng chứng tổng hợp, số bài, trạng thái hai nhánh và từng bước chỉnh sửa. Kiểm tra truy vấn, tính duy nhất neo, rollback, phát lại. Loại timestamp hệ thống. Chặn đo khi sai. |
| D1 | Chọn một nhóm cùng vụ nếu có và 16 bài cuối, giữ thứ tự thời gian. Ghi từng delta hoặc gộp tối đa 8 delta trong một commit. Tách số lần và P95 cho tạo vụ, ghép và review khi có. Đo từ gọi ghi đến commit. Không so tốc độ đơn bản ghi với batch như cùng mức hiển thị. |
| D2 | Giữ riêng tối đa 40 bài hợp lệ trải theo ngày và bài cùng vụ, thêm một truy vấn rỗng. Loại khóa truy vấn khỏi cả hai kho trước khi dựng ứng viên. Kiểm tra danh sách có thứ tự, neo, thành viên, phương tiện với EventRepository. Đo cả tỉnh NULL. |
| D3 | Thay phiên bản, phát lại, gỡ neo, tin muộn và xét lại vùng ảnh hưởng 72 giờ, tạo overlay và đối soát lại về canonical. Thay đổi trên các hàng bị ảnh hưởng. Revision lưu cặp fingerprint cũ và mới là phần bổ sung thử nghiệm. |
| D4 | Trộn đều đọc theo tỉnh, thời gian, chi tiết, thành viên, ứng viên và tổng hợp. Mỗi reader chạy tối thiểu hai giây và sáu thao tác. Với M dùng 1, 5, 10 reader, chỉ đọc hoặc thêm một writer phát tối đa 8 lần, cách 200 ms. Dùng một chủ ghi. Kiểm tra trạng thái cuối. Không khẳng định hai truy vấn liên tiếp cùng snapshot. |
| D5 | Dùng các điểm S/M/L giống nhau ở D1–D3 và D4 một reader. Báo số sự kiện, P95, tốc độ, bộ nhớ và dung lượng. Không tạo lượt lặp lại cho D5. |
| D6 | Tại M, tiến trình con thoát đột ngột trước commit, sau commit hoặc giữa lô sau khi ghi sự kiện. Mở lại kho, đối chiếu trạng thái mong đợi rồi phát lại hai lần. Đo phục hồi từ khi xác nhận tiến trình chết đến khi kiểm tra xong. Đây là crash của client, với DuckDB gồm cả engine nhúng. PostgreSQL và MongoDB vẫn chạy. Không mô phỏng mất máy hay mất điện. |

D2 lọc cùng tỉnh, kể cả NULL, mốc neo và thành viên trong khoảng đóng từ giờ đăng trừ 4 hoặc 72 giờ đến giờ đăng. Sử dụng compatible_location và retrieve_candidates của A2 khi có tỉnh. Bán kính mở rộng bằng bán kính chính. Query gồm trình điều khiển, truy vấn và giải mã bản ghi. Materialize dựng đối tượng bài từ payload. Prepare lọc và dựng tập ứng viên. Total đo cả ba giai đoạn. Tách EXPLAIN ANALYZE khỏi đồng hồ truy vấn PostgreSQL. Chỉ mục theo tỉnh và thời gian phục vụ lọc hẹp, chỉ mục riêng theo thời gian phục vụ đọc xuyên tỉnh. Chi phí duy trì chúng nằm trong ghi.

## Tài nguyên và thống kê

Một project Docker riêng, không xuất cổng, một cấu hình tại một thời điểm. DuckDB có một client 8 CPU và 5 GiB. PostgreSQL hoặc MongoDB chia đều cho client và server, mỗi bên 4 CPU và 2.5 GiB. Smoke tổng 2 CPU và 2 GiB. Máy phải qua kiểm tra RAM Windows và Linux, cgroup v2, swap, CPU, I/O và dung lượng. Khi không giám sát được ảnh hưởng lên Phase 3, không cho chạy cùng lúc. Các lượt không chính thức mang nhãn PRELIMINARY_NON_ISOLATED.

Đo counters cgroup tổng hợp, CPU giây chia thời gian thực ra lõi, lấy mẫu đỉnh mỗi 200 ms gồm cả page cache. Ghi I/O cấp cgroup, khác byte logic do cache và flush nền. PostgreSQL dùng kích thước relation cộng index, MongoDB dùng collStats, DuckDB dùng file và WAL, phần chỉ mục DuckDB riêng là N/A. Không đồng nhất các con số này với tổng dung lượng cluster, log và bản sao dự phòng. Không suy ra write amplification vật lý từ số delta.

Mỗi ô chính thức có một lượt làm nóng và ba lượt đo, D0 là kiểm tra một lần mỗi mốc. Khởi tạo dịch vụ, mở adapter, dựng tham chiếu, nạp và xác minh trạng thái trước đo được tách riêng. Không xóa cache hệ điều hành. Lượt đầu chưa kiểm soát cache, các lượt đo dùng cache ấm. Phân vị nearest rank, luôn xem số mẫu vì P99 nhóm nhỏ gần bằng cực đại. Báo trung vị cùng min/max giữa các lượt. Không lấy dữ liệu thiếu làm 0. Không xếp hạng nếu D0 sai, lặp thiếu, có lỗi hay cấu hình không khớp. Chỉ đề xuất sau khi xem cả D2, độ bền, ghi và đọc đồng thời, chi phí vận hành và giới hạn trên một máy.
