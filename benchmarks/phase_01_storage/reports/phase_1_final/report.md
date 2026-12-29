# Xác nhận cấu hình lưu trữ cuối cùng của Phase 1

**Hai lượt độc lập về dữ liệu, cùng một cấu hình** trên cụm Docker gồm 1 NameNode, 3 DataNode, RF2, ORC Snappy, WebHDFS thử lại và loại địa chỉ DataNode lỗi. Bronze ghi theo đợt và gộp theo ngày UTC. Silver Streaming chia theo ngày và giờ UTC, Silver Batch chia theo ngày UTC. Đây là kết quả trực tiếp của cấu hình đã chốt. Không thay đổi pipeline A2.

[Lượt 1](run1.json) · [Lượt 2](run2.json) · [Hợp đồng đo](pair.json) · [CSV trung bình và chênh lệch](summary.csv) · [Tái lập](README.md)

## 1. Phạm vi xác nhận

Trong mỗi lượt, mỗi tầng nhận cùng 13.940 dòng lịch sử và 3.211 dòng mới theo thứ tự đã khóa của [Phase 0.2](../../../phase_00_data_analysis/reports/phase_0_2_methodology.md). Nạp lịch sử một lần, tiếp theo 10 đợt 300 dòng và một đợt 211 dòng. Không khử trùng đầu vào. Mỗi tầng kiểm tra lại đủ 17.151 dòng theo SHA-256 logic của đa tập bản ghi.

Dùng nguyên schema lưu trữ Phase 1 gồm 13 cột chuỗi cho cả ba bố cục. Vì thế số đo Silver phản ánh cách lưu và truy vấn đúng trên dữ liệu chung. Không đo schema nghiệp vụ Silver sau lọc, chi phí trích xuất, matching, Kafka hoặc dashboard. Không dùng dữ liệu stress. Độ dài cửa sổ là khoảng thời gian đăng bài, độc lập với lịch chạy Batch.

## 2. Ghi và dung lượng từng tầng

Thời gian ghi gồm chia nhóm, mã hóa ORC Snappy và chờ WebHDFS hoàn tất. Không cộng throughput ba tầng. Mỗi lượt xử lý tuần tự Bronze, Silver Streaming rồi Silver Batch. MB thập phân, các cột tốc độ tính từ dữ liệu của từng lượt.

| Tầng · lượt | Lịch sử (s) | Dòng mỗi giây | MB mỗi giây | Ghi thêm (s) | Dòng mỗi giây | MB mỗi giây |
|---|---:|---:|---:|---:|---:|---:|
| Bronze · 1 | 6,809 | 2.047,3 | 3,028 | 5,873 | 546,8 | 0,915 |
| Silver Streaming · 1 | 9,468 | 1.472,4 | 2,344 | 4,054 | 792,1 | 1,435 |
| Silver Batch · 1 | 1,946 | 7.161,7 | 10,634 | 1,387 | 2.315,0 | 3,885 |
| Bronze · 2 | 1,817 | 7.673,6 | 11,350 | 0,766 | 4.193,3 | 7,014 |
| Silver Streaming · 2 | 7,621 | 1.829,1 | 2,912 | 2,956 | 1.086,4 | 1,968 |
| Silver Batch · 2 | 1,633 | 8.538,1 | 12,678 | 1,254 | 2.561,1 | 4,298 |

![Ghi và dung lượng](storage.png)

| Tầng · lượt | Tệp sau ghi và gộp | Byte logic | Byte gồm bản sao |
|---|---:|---:|---:|
| Bronze · 1 | 5 | 25.844.606 | 51.689.212 |
| Silver Streaming · 1 | 106 | 28.011.049 | 56.022.098 |
| Silver Batch · 1 | 16 | 26.087.930 | 52.175.860 |
| Bronze · 2 | 5 | 25.844.606 | 51.689.212 |
| Silver Streaming · 2 | 106 | 28.011.049 | 56.022.098 |
| Silver Batch · 2 | 16 | 26.087.930 | 52.175.860 |

Dung lượng đọc từ GETCONTENTSUMMARY (length và spaceConsumed) và đối chiếu vị trí từng block trước thử lỗi. Số byte gồm RF2 là phần HDFS tính cho dữ liệu và bản sao, chưa bao gồm checksum phụ, NameNode, image hay đĩa ảo Docker. Hai lượt dùng namespace mới, cùng cụm và không ép xóa cache.

## 3. Gộp Bronze thực tế

Cho cả 12 tệp đã ghi vào tập lịch sử đã đóng tại mốc chốt. Đọc từ HDFS, giải mã, so hash, chia lại theo ngày đăng UTC, mã hóa và ghi 5 tệp mới vào thư mục riêng. Đọc lại tất cả tệp đích, kiểm tra SHA-256, sau đó mới xóa tệp nguồn trong namespace thử nghiệm. 96 giờ giao với 5 ngày UTC vì mốc kết thúc là 17h UTC. Số tệp giảm 58,33%. Không thay thế tệp đang được A2 phục vụ.

| Lượt | Trước → sau | Đọc nguồn (s) | Ghi đích (s) | Đọc đến ghi xong (s) | Đọc kiểm tra (s) | Toàn bộ (s) |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 12 → 5 | 2,479 | 2,940 | 6,920 | 1,705 | 9,942 |
| 2 | 12 → 5 | 2,342 | 2,261 | 5,832 | 2,561 | 9,937 |

| Lượt | Đọc đầu vào (byte) | Ghi đầu ra (byte) | Đọc xác minh (byte) | Dung lượng RF2 khi hai bộ cùng tồn tại (byte) |
|---|---:|---:|---:|---:|
| 1 | 25.989.142 | 25.844.606 | 25.844.606 | 103.667.496 |
| 2 | 25.989.142 | 25.844.606 | 25.844.606 | 103.667.496 |

Cột cuối cộng hai lượng dữ liệu đo trên cùng lượt tại bước thay thế, không phải đỉnh đĩa của Docker. Chênh lệch kích thước nhỏ so với số tệp giảm. Giá trị chính của việc gộp là giảm số lần mở tệp lịch sử. Cần tính chi phí đọc lại và chỗ trống để giữ cả hai phiên bản khi lên lịch công việc này.

## 4. Đọc toàn bộ và truy vấn cửa sổ

| Tầng · lượt | Phạm vi | Thời gian (s) | Tệp quét | Byte quét | Dòng trả về | MB mỗi giây |
|---|---:|---:|---:|---:|---:|---:|
| Bronze · 1 | Tất cả | 1,675 | 5 | 25.844.606 | 17.151 | 15,434 |
| Silver Streaming · 1 | Tất cả | 7,621 | 106 | 28.011.049 | 17.151 | 3,676 |
| Silver Streaming · 1 | 4 giờ | 0,241 | 5 | 802.825 | 409 | 3,335 |
| Silver Batch · 1 | Tất cả | 2,639 | 16 | 26.087.930 | 17.151 | 9,886 |
| Silver Batch · 1 | 72 giờ | 3,051 | 15 | 24.788.765 | 12.487 | 8,125 |
| Bronze · 2 | Tất cả | 1,649 | 5 | 25.844.606 | 17.151 | 15,671 |
| Silver Streaming · 2 | Tất cả | 7,231 | 106 | 28.011.049 | 17.151 | 3,874 |
| Silver Streaming · 2 | 4 giờ | 0,315 | 5 | 802.825 | 409 | 2,552 |
| Silver Batch · 2 | Tất cả | 2,377 | 16 | 26.087.930 | 17.151 | 10,975 |
| Silver Batch · 2 | 72 giờ | 2,255 | 15 | 24.788.765 | 12.487 | 10,991 |

![Tệp, byte và thời gian đọc](reads.png)

Mốc cuối loại trừ 17/10/2026 17h UTC. Streaming đọc từ 13h cùng ngày, Batch đọc từ 14/10 17h UTC. Loại tệp bằng đường dẫn phân vùng, tải trọn từng tệp còn lại, giải mã rồi lọc chính xác thời gian. Đọc toàn bộ trước khi đọc cửa sổ nên có thể hưởng cache. Có nhiều tệp trong cùng một giờ hoặc ngày nếu các đợt ghi giao nhau. Số byte quét là tổng payload đã đọc thành công, không suy từ số dòng trả về.

- Silver Streaming trả về 409 dòng trong cả hai lượt. SHA-256 đối chiếu trực tiếp với tập đầu vào lọc theo cùng mốc là `f76dbf776b60b956306c55502b502426f507a56fa005d8df0beb1130e63743e5`.
- Silver Batch trả về 12.487 dòng trong cả hai lượt. SHA-256 đối chiếu trực tiếp với tập đầu vào lọc theo cùng mốc là `c1ab35b6d4f922d1718074542293a7de0610e11099ccae8270b7d3e3a95139a3`.

## 5. Tài nguyên

Đo CPU bằng giây CPU, bộ nhớ và I/O bằng MB. Dòng gộp đã nằm trong Bronze, chỉ tách riêng để quan sát chi phí. RAM client là RSS đỉnh lấy mẫu, RAM cụm là tổng tại cuối bước, không phải bộ nhớ riêng của lớp đó.

| Tầng · lượt | CPU client | RSS client | CPU cụm | RAM cụm | Đĩa đọc | Đĩa ghi | Mạng nhận | Mạng gửi |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Bronze · 1 | 12,89 | 686,75 | 19,27 | 1.145,91 | 0,00 | 37,87 | 104,81 | 130,68 |
| Gộp · 1 | 6,62 | 686,88 | 5,23 | 1.192,34 | 0,00 | 37,60 | 52,28 | 78,30 |
| Silver Streaming · 1 | 14,78 | 605,56 | 24,12 | 1.253,07 | 0,00 | 97,12 | 58,19 | 59,09 |
| Silver Batch · 1 | 7,92 | 779,84 | 4,86 | 1.314,16 | 0,00 | 0,66 | 52,98 | 77,84 |
| Bronze · 2 | 10,38 | 709,10 | 7,09 | 1.165,57 | 0,00 | 51,32 | 104,75 | 130,62 |
| Gộp · 2 | 6,25 | 708,60 | 3,61 | 1.229,66 | 0,00 | 51,11 | 52,24 | 78,26 |
| Silver Streaming · 2 | 12,09 | 658,08 | 14,85 | 1.236,57 | 0,00 | 86,78 | 58,18 | 59,07 |
| Silver Batch · 2 | 8,41 | 796,20 | 3,35 | 1.290,54 | 0,00 | 40,01 | 52,96 | 77,82 |

I/O trong bảng dùng bộ đếm container. Các lần đọc sau ghi có thể được phục vụ từ cache và ghi đĩa có thể diễn ra muộn. Số 0 ở bộ đếm đọc đĩa không có nghĩa là không quét tệp. Mạng bao gồm cả trao đổi giữa các node. CSV cũng có bộ đếm toàn máy chịu ảnh hưởng tải nền, gồm crawler có sẵn chạy độc lập ngoài phép đo. Không cộng các phạm vi bộ đếm. Mỗi container tối đa 1 CPU và 640 MiB RAM trên cùng máy. Các mốc lấy mẫu tài nguyên kết thúc trước thao tác tắt node.

## 6. Dừng một DataNode với RF2

Trước khi dừng, kiểm tra cả ba node sống và hai địa chỉ phân biệt cho mỗi block. Mỗi lượt chỉ dừng một container chứa tệp Bronze lớn nhất, giữ nguyên ổ. Ba tầng được đọc đồng thời trong thử lỗi, mỗi tầng tối đa 12 worker. Mỗi OPEN lỗi được thử lại tối đa hai lần, chờ 100 ms và loại địa chỉ truyền block đã thất bại. Timeout kết nối 1,5 giây, đọc 20 giây. Không có lượt đối chứng tắt retry. Cột lần đầu trích từ cùng chuỗi yêu cầu.

| Tầng · lượt | Yêu cầu thành công lần đầu | Thử thêm | Thành công cuối | Dòng đọc được | Hash khớp | Thời gian (s) |
|---|---:|---:|---:|---:|---:|---:|
| Bronze · 1 | 80,00% | 1 | 100,00% | 17.151 | Có | 2,961 |
| Silver Streaming · 1 | 63,21% | 39 | 100,00% | 17.151 | Có | 8,909 |
| Silver Batch · 1 | 56,25% | 7 | 100,00% | 17.151 | Có | 4,403 |
| Bronze · 2 | 80,00% | 1 | 100,00% | 17.151 | Có | 3,524 |
| Silver Streaming · 2 | 63,21% | 39 | 100,00% | 17.151 | Có | 8,797 |
| Silver Batch · 2 | 75,00% | 4 | 100,00% | 17.151 | Có | 3,555 |

| Lượt | Phát hiện (s) | Block thiếu RF sau xác nhận | Block không có vị trí sống | Đăng ký lại (s) | Xác nhận đúng RF (s) | Đọc và kiểm tra lại đủ (s) |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 13,480 | 66 | 0 | 8,263 | 16,555 | 18,721 |
| 2 | 14,355 | 48 | 0 | 7,923 | 17,335 | 18,795 |

Thời gian phát hiện tính từ State.FinishedAt đến log removeDeadDatanode của đúng địa chỉ. Chỉ đọc xác nhận khi cả log và tập node sống cùng khớp. Ảnh chụp block sau lần đọc này có thể phản ánh việc HDFS đã tự sao chép một phần. Thiếu một bản trong hai bản không đồng nghĩa mất block. Ba mốc cuối đều tính từ yêu cầu bật lại node. Hai phép kiểm tra số bản sao và đọc nội dung chạy song song sau đăng ký. Đây là thời gian kiểm tra sau bật, không phải thời gian người dùng mất truy cập.

## 7. Kết luận xác nhận

- Cả hai lượt đều khớp SHA-256 logic `3dc89415d85a4ce1f44d1b20bcff077dfc9eeae5825550bc2b5846e19dea7971` khi đọc đủ 17.151 dòng ở từng tầng. Sau khi dừng một DataNode, cả ba tầng vẫn đọc đủ và khớp hash sau retry, sau xác nhận lỗi và sau khi bật lại. Có 47 lần thử thêm trong lượt 1 và 44 lần trong lượt 2 ngay khi dừng node. Không có lần thử thêm nào trong hai lần quét sau xác nhận lỗi.
- Gộp Bronze mất trung bình 9,939 giây tính cả xác minh. Đọc 4 giờ quét 5/106 tệp, 802.825 byte và trả 409 dòng trong 0,278 giây. Đọc 72 giờ quét 15/16 tệp, 24.788.765 byte và trả 12.487 dòng trong 2,653 giây. Phần lớn dữ liệu của Silver Batch nằm trong khoảng cần đọc. Ở lượt 1 cửa sổ này thậm chí chậm hơn đọc toàn bộ. Số tệp và số byte quét cần được theo dõi cùng thời gian.
- Khung đo ghi nhận thời gian xử lý 72,151 và 56,592 giây, chưa tính thử lỗi. Hai lượt đều hoàn tất 3.211 dòng mới trước giây 600. Ghi thêm Bronze biến động từ 546,8 đến 4.193,3 dòng/giây. Không dùng trung bình hai lượt làm cam kết thông lượng lâu dài. Cache, JVM và tải nền của máy không được cô lập hoàn toàn.
- Phát hiện lỗi trung bình 13,918 giây. Sau bật lại, trung bình 18,758 giây để đọc và kiểm tra xong cả ba tập. Kết quả trên cụm Docker một máy chỉ xác nhận phạm vi đã đo, không xác nhận chịu lỗi toàn máy hay hỏng ổ vĩnh viễn. Cấu hình đã chốt được giữ nguyên cho bước tiếp theo, chưa triển khai vào vận hành.
