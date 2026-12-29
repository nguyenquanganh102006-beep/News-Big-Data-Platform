# Phase 0.2 — Chuẩn hóa dữ liệu và phương pháp benchmark A2

## 1. Mục tiêu và phạm vi

Câu hỏi cần trả lời ở giai đoạn tiếp theo là **công nghệ nào xử lý đúng cùng một tập tin tai nạn, đáp ứng độ trễ cần thiết và vận hành được với tài nguyên hiện có?** Phase 0.2 cố định dữ liệu, quy tắc chạy và cách kiểm tra câu trả lời. Chưa có kết quả so sánh công nghệ hay thay đổi luồng A2 trong giai đoạn này.

Theo [kiến trúc A2](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/a2_live_pipeline.md), Producer đọc Bronze, Kafka chuyển tin đến Consumer, journal lưu bài chuẩn hóa và offset. Streaming tạo Silver và Gold tạm. Batch dùng lại phần hợp lệ của Silver, khử trùng nội dung và đối soát Gold. Dashboard đọc bản hợp nhất. Mỗi phép so sánh chỉ thay công nghệ ở vai trò đang xét. Giữ nguyên phần còn lại, kể cả quy tắc nghiệp vụ và cam kết ghi bền.

## 2. Vì sao chọn quy mô này?

| Tập | Căn cứ từ [Phase 0.1](phase_0_1_data_and_system_analysis.md) | Cách sử dụng |
|---|---|---|
| Khoảng 3.000 bài mới | Trung vị ngày đăng trong kho năm 2026 là 3.015 URL | Đầu vào cho lượt thường. Phù hợp để sàng lọc nhanh, chưa đại diện toàn bộ số bài các báo đăng trong một ngày |
| Khoảng 9.000–22.000 bài lịch sử | [Khoảng trượt 72 giờ](phase_0_1/rolling72.csv) có trung vị 9.176,5 và P95 22.235 URL | Khởi tạo ngữ cảnh trước bài mới. Từ đó mỗi bài chỉ tra cứu phần thỏa điều kiện thời gian và nghiệp vụ |
| Khoảng 5.000 bài mới riêng biệt | [Lượng RSS mới hoặc thay đổi ước tính](phase_0_1/rss_new_stats.csv) đạt đỉnh 5.134 trong một khoảng 5 phút | Mô phỏng dồn tin, kiểm tra hàng đợi và thời gian xử lý hết tải |

[Lượt kiểm tra A2 trước đây](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/a2_smoke_20261226.json) ghi nhận 7,345 bài/giây trên 512 bài. Nếu tốc độ giữ nguyên, 3.000 bài mất khoảng 408 giây và 5.000 bài mất khoảng 681 giây. Đây là ngoại suy để chọn thời lượng quan sát. Tỷ lệ bài cần trích xuất, kích thước nội dung và số ứng viên ghép vụ có thể làm thay đổi thời gian đáng kể.

Chỉ có 17 khoảng RSS hoạt động trong phép đo cũ. Riêng ngày 26/12/2026, [kiểm kê trực tiếp](phase_0_1/website_daily.csv) đã xác minh được 17.607 URL trên 212 miền. Vì thế phải công bố cả quy mô và độ lệch của mẫu. Không suy ra công suất xử lý cả năm từ lượt thử ngắn.

### Quy ước dữ liệu

- Chọn các đoạn liên tục theo thời gian để giữ các bài cập nhật gần nhau, kể cả qua nửa đêm. Sắp theo thời gian đăng, thời gian thu rồi ID để xử lý các trường hợp trùng mốc. Không xáo trộn, cân bằng lại nhãn hoặc xóa bản lặp ở riêng một công nghệ.
- Tách phần lịch sử trước mốc bắt đầu khỏi dòng bài cần phát. Tạo lại ngữ cảnh tương ứng cho tập stress. Một bài thường có thể thuộc lịch sử của lượt stress nếu nằm trước mốc stress. Không tính nó hai lần vào lượng bài mới.
- Kiểm tra phân bố tiếng Việt/Anh, tỷ trọng nguồn lớn, khoảng giờ đăng, độ dài, tỷ lệ thiếu từng trường và bản lặp. Đối chiếu cùng đơn vị đếm. Ví dụ trong Phase 0.1, 3,59% là tỷ lệ dòng dư trên số dòng hợp lệ trước gộp URL, còn 48,73% thiếu thân bài được tính sau gộp URL. Hai tỷ lệ dùng mẫu số khác nhau. Bản sao nội dung do thuật toán phát hiện là kết quả cần đối chiếu riêng.
- Giữ thời gian đăng gốc để ghép vụ. Dùng đồng hồ nghiệp vụ cố định theo mốc dữ liệu trong môi trường thử. Dùng đồng hồ đơn điệu thực cho phép đo thời gian. Tốc độ phát lại có thể nhanh hơn đời thực và không thay đổi khoảng cách giữa các ngày đăng.

## 3. Năm kịch bản chung

Dùng [cấu hình cố định](phase_0_2/config.json) cho các kịch bản. Trong mỗi lượt, khôi phục trạng thái ban đầu từ cùng bản cố định hoặc tạo lại từ cùng lịch sử và kiểm tra tương đương trước khi bấm giờ. Trạng thái bao gồm dữ liệu, phiên bản xử lý, cờ chờ, phân vùng, offset và chính sách cache liên quan. Mọi đường dẫn ghi, topic, consumer group và con trỏ snapshot phải tách khỏi môi trường đang phục vụ.

| Kịch bản | Chuẩn bị ngoài thời gian xử lý | Phạm vi bấm giờ và kết quả cần giữ |
|---|---|---|
| Streaming | Lịch sử đã xử lý, journal và Gold nền nhất quán, không còn tin đang chờ | Phát tin thường theo thứ tự đã chốt, mỗi nhóm 300 dòng, nhóm cuối giữ phần còn lại. Chỉ phát nhóm kế tiếp khi nhóm trước đã công bố. Xử lý ngay khi có dữ liệu, tra ứng viên trong 4 giờ trước từng bài. Đo từ khi đầu vào sẵn sàng tới khi kết quả đọc được và offset đã xác nhận. Kiểm tra Silver stream, Gold tạm và bản phục vụ |
| Batch | Khôi phục cùng trạng thái sau Streaming, có dữ liệu chờ đối soát. Đặt mốc nghiệp vụ ở cuối đoạn thường theo normal_end | Đo một lượt đến hạn theo chu kỳ 24 giờ. Đọc journal, tái sử dụng Silver hợp lệ, khử trùng, đối soát trong 72 giờ và công bố. Ghi số bài mới, số hàng đọc lại và số thực sự tính lại riêng |
| Storage | Nạp lịch sử theo cùng schema và yêu cầu độ bền, ghi nhận kích thước ban đầu | Ghi tập thường và commit, mở lại, đọc toàn phần, đọc phần 4 giờ và 72 giờ cuối, nhóm theo ngày và nguồn, tra 10 khóa đầu tiên theo thứ tự phát. Đo riêng từng thao tác, số hàng và byte thực đọc/ghi khi có bộ đếm |
| Serving | Cùng bản Gold hợp nhất sau Batch, cùng tham số truy vấn và thứ tự | Đo từ lúc gửi truy vấn đến lúc nhận đủ kết quả. Tách lượt đọc đầu và lần lặp có cache. Ghi số truy vấn, dòng trả về và kiểm tra nội dung. Tách thời gian vẽ giao diện nếu đo thêm |
| Stress | Ngữ cảnh riêng trước tập stress, hàng đợi rỗng | Phát toàn bộ tập stress nhanh nhất có thể theo thứ tự đã chốt qua cùng đường Streaming. Ghi tốc độ phát, số nhận, số hoàn tất, hàng chờ ở giây 300 và 600, lỗi và thời điểm xử lý hết |

**Lịch và cửa sổ độc lập.** [Cấu hình A2](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/config.py) giữ RSS 300 giây, Producer quét 5 giây và Batch 86.400 giây. Trong bài thử, phát lại dữ liệu cố định thay cho chờ RSS trực tuyến. Đặt sẵn trạng thái đến hạn để tránh chờ 24 giờ thực. Bài thử Batch phải giữ đường xử lý bình thường, không ép xử lý lại cả lịch sử. Kiểm tra riêng điều kiện lượt rỗng không đối soát. [Mã xử lý cửa sổ](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/windows.py) quyết định các dòng cần đọc và cách dùng lại Silver. Phần lịch sử đọc lại khi chạy vẫn tính vào chi phí.

**Bộ truy vấn phục vụ dashboard.** Trong một lượt, dùng cùng danh sách truy vấn theo thứ tự sau. Chọn mốc kết thúc theo dữ liệu và khóa tra cứu xác định trước từ bản tham chiếu. Giới hạn Q1–Q4 trong 72 giờ cuối theo thời điểm ghi nhận đầu tiên. Với Q3 dùng cặp nguồn và ngôn ngữ xuất hiện nhiều nhất trong các bài liên kết ở khoảng này, phá hòa theo thứ tự chữ cái và trả tập rỗng khi thiếu liên kết. Lưu tham số và mã kiểm tra kết quả cùng lần chạy. Mỗi lần chạy thực hiện đúng 6 truy vấn. Q1 dùng cache ứng dụng rỗng, Q6 lặp lại Q1 trong cùng phiên. Ghi rõ nếu cache hệ điều hành không thể đặt lại.

| Mã | Kết quả logic cần trả về |
|---|---|
| Q1 | Đếm vụ duy nhất theo ngày ghi nhận đầu tiên, quy đổi giờ Việt Nam |
| Q2 | Đếm vụ theo quốc gia, tỉnh/bang và thành phố, tách riêng giá trị thiếu |
| Q3 | Lọc theo nguồn, ngôn ngữ và ngày, đếm vụ theo phương tiện |
| Q4 | Tổng số tử vong, bị thương và số vụ có số liệu, tránh cộng lại thương vong khi một vụ có nhiều bài |
| Q5 | Tra tập bài liên quan của vụ có khóa nhỏ nhất trong bản tham chiếu, trả danh sách rỗng nếu chưa có vụ |
| Q6 | Lặp nguyên Q1 với cùng tham số để đo lần đọc có cache |

Với 6 truy vấn, P95 và P99 theo thứ hạng gần nhất đều là thời gian chậm nhất. Luôn giữ cả thời gian từng truy vấn. Đây là mẫu kiểm tra chức năng và độ trễ ban đầu, chưa đủ để ước lượng đuôi phân bố khi có nhiều người dùng.

## 4. Giao thức chạy công bằng

1. **Khóa điều kiện trước khi chạy.** Ghi mã phiên bản dữ liệu và cấu hình, checksum, mã nguồn, phiên bản thư viện, mô hình và quy tắc. Giữ chung máy, CPU, RAM, ổ đĩa, giới hạn tài nguyên, mức đồng thời, chính sách cache và mức ghi bền. Tắt tải bổ sung thân bài qua mạng. Không cho một phương án dùng dữ liệu đã làm sạch sẵn trong khi phương án khác phải tự làm.
2. **Chạy đúng hai lần cho từng cặp công nghệ và kịch bản.** Chốt thứ tự ứng viên trước khi đo và lưu thứ tự thực thi. Dùng môi trường mới tương đương cho từng lần. Không chạy đồng thời các ứng viên trên cùng máy. Giữ cả lần chậm và lần lỗi, không chọn kết quả tốt nhất hoặc thêm lượt thứ ba.
3. **Tách ba đồng hồ.** Khởi tạo gồm khởi động dịch vụ, kết nối và chờ sẵn sàng. Chuẩn bị gồm xác minh tệp, tạo trạng thái nền và kiểm tra dữ liệu. Xử lý gồm toàn bộ thao tác trong phạm vi bấm giờ ở mục 3, kể cả chờ hàng đợi và ghi bền. Kiểm tra độc lập sau chạy nằm ngoài thời gian xử lý. Báo cáo thêm tổng thời gian cho người vận hành.
4. **Mốc 600 giây là điểm ghi nhận tiến độ.** Chụp số hoàn tất, số còn lại và thời gian thực đã trôi qua. Tiếp tục đến khi hoàn thành nếu hệ thống còn hoạt động. Nếu lỗi hoặc buộc dừng, ghi nguyên nhân, phần đã xử lý và phần chưa xong. Không cắt bớt tập hoặc coi phần chưa xử lý là thành công.
5. **Lưu riêng từng lần.** Với mỗi chỉ số số học cùng đơn vị, báo cáo lần 1, lần 2, trung bình `(x1 + x2) / 2` và chênh lệch tuyệt đối `|x2 − x1|`. Nếu thiếu số liệu hoặc một lượt chưa hoàn tất, nêu rõ và không xếp hạng dựa vào trung bình hoàn thành. Hai lần chạy chỉ cho biết mức dao động quan sát được.

## 5. Đo lường và kiểm tra kết quả

| Chỉ số | Quy ước |
|---|---|
| Thời gian và thông lượng | Số dòng đầu vào mới hoàn tất (kể cả bản lặp đã xử lý đúng quy tắc) chia số giây xử lý. Tách số lần giao, khóa duy nhất, bản trùng và bài bị loại. Lịch sử đã nạp không làm tăng tử số. Với Serving dùng truy vấn/giây, với Storage bổ sung byte/giây |
| P50, P95, P99 | Đo trên từng bài hoặc truy vấn trong mỗi lần chạy. Với Streaming, đo từ lúc sẵn sàng để phát đến lúc kết quả xuất hiện, gồm thời gian chờ. Báo cáo số mẫu. Với Batch có một lượt, báo cáo thời gian toàn lượt và chỉ tính phân vị khi có quan sát riêng theo bài |
| CPU và RAM | Cùng chu kỳ lấy mẫu và phạm vi tiến trình. Báo cáo thời gian CPU, mức sử dụng và RAM đỉnh. Dịch vụ ngoài cây tiến trình cần bộ đếm riêng. Nếu thiếu, ghi phạm vi đã đo thay vì gán mức dùng bằng 0 |
| Dung lượng | Byte trước và sau, phần tăng thêm, byte trên mỗi bài, dung lượng tạm cực đại nếu đo được. Tính cả nhật ký, chỉ mục, checkpoint và snapshot, ghi riêng bản sao và ghi chú hard link nếu có vì tổng kích thước tệp theo đường dẫn có thể đếm trùng |
| Khả năng mở rộng | Đối chiếu thông lượng, P95, lượng tồn và bộ nhớ giữa lượt thường và stress trên cùng giới hạn máy. Hai tập có thể khác nhau về nguồn và độ dài. Chưa suy ra khả năng mở rộng nhiều máy |
| Vận hành | Ghi số dịch vụ, bước thiết lập, phụ thuộc bổ sung, cách theo dõi lỗi, sao lưu, khôi phục và nâng cấp. Đánh dấu việc nào đã kiểm chứng, việc nào mới mô tả |

### Đối chiếu với A2

Chốt kết quả tham chiếu A2 cho từng kịch bản ở giai đoạn chạy. So sánh cả hai lần của cùng công nghệ với nhau và với đúng kịch bản tham chiếu. Trước khi tính checksum, chuẩn hóa múi giờ, kiểu dữ liệu và thứ tự dòng. Giữ nguyên số lần xuất hiện của từng dòng. Loại các giá trị kỹ thuật khác nhau theo lần chạy như đường dẫn tạm và thời gian đo.

- **Bài báo.** So khớp khóa nguồn và URL chuẩn, phiên bản nội dung, nhãn, kết quả trích xuất, trạng thái trùng và bài gốc. Streaming có thể giữ trạng thái `unchecked` cho đến Batch.
- **Sự kiện.** Nếu mã vụ sinh tự động, dùng tập khóa bài thành viên đã sắp xếp để đối chiếu nhóm. Kiểm tra liên kết, thời gian, địa điểm, phương tiện, số thương vong, bài chưa gắn và lý do review. Phân biệt thiếu với 0. Đếm tổng số vụ giống nhau vẫn có thể che giấu hai nhóm ghép sai.
- **Lưu trữ và truy vấn.** Đối chiếu dữ liệu đọc lại sau commit và toàn bộ kết quả của từng truy vấn. Khi checksum khác, xuất khóa thiếu, khóa dư và trường sai để kiểm tra.
- **Độ chính xác nghiệp vụ.** Kết quả tương đương A2 chỉ chứng minh tính nhất quán. Khi có nhãn độc lập, đo precision và recall của bộ lọc, tỷ lệ đúng từng trường trích xuất và precision/recall theo cặp bài cùng vụ, tách theo ngôn ngữ. Nếu chưa có nhãn, để trống chỉ số chính xác thực tế.

## 6. Cách ra quyết định sau khi có số đo

Đầu tiên loại khỏi danh sách đủ điều kiện những phương án làm mất bài, ghi trùng ngoài dự kiến, trả kết quả logic khác chưa giải thích được hoặc không đáp ứng yêu cầu ghi bền. Thiếu số đo bắt buộc hay thiếu một lần chạy thì kết luận chưa đủ bằng chứng.

Sau đó đối chiếu với mục tiêu **đề xuất** của Phase 0.1. Ví dụ, tải thường cần khoảng 1 bài/giây, tải đỉnh khoảng 18 bài/giây để giải phóng một lượt trong 5 phút. Mốc 120 giây P95 từ Bronze tới dashboard chỉ áp dụng nếu đo đủ đến giao diện. Mục tiêu Batch một giờ ở tải ngày P95 cần được kiểm chứng riêng với tải tương ứng. Không dùng ngưỡng 10 phút của lượt thử thay cho yêu cầu vận hành.

Trong nhóm đáp ứng nghiệp vụ, ưu tiên phương án có độ trễ ổn định, đủ dung lượng dự phòng khi dồn tin, chi phí CPU/RAM và lưu trữ hợp lý, ít bước vận hành và có đường phục hồi rõ ràng. Nếu mức chênh giữa hai công nghệ nhỏ hơn mức dao động giữa hai lượt hoặc mỗi phương án có ưu thế khác nhau, nêu đánh đổi và giữ A2 làm mốc. Chưa có cơ sở chọn công nghệ chỉ nhờ một lượt chạy nhanh.

## 7. Bộ dữ liệu đã khóa

Phiên bản **a2-2026-10-v1** dùng 1.446 tệp Bronze thuộc lần kiểm kê Phase 0.1. Đã rà số URL theo ngày trong các đoạn đủ 72 giờ trước đó, ưu tiên một ngày gần 3.000 URL có phân bố độ dài, thiếu mô tả, thiếu nội dung và lặp URL gần kho. Chọn trọn ngày 17/10 và kéo dài tập stress kế tiếp đến 18 giờ ngày 19 để đạt gần 5.000 URL mà không cắt giữa một giây có nhiều bài. Đây là lựa chọn có chủ đích, không tối ưu theo nhãn tai nạn.

Mọi khoảng dưới đây lấy đầu, bỏ cuối, theo giờ Việt Nam năm 2026. Trong JSONL dùng thời điểm UTC. Thứ tự là ngày đăng, thời điểm thu rồi đường dẫn và số dòng dưới dạng chuỗi ID. Đây là phát lại theo thời gian sự kiện, không mô phỏng chính xác thứ tự crawler tới từng trang.

| Tệp JSONL | Từ → đến | Dòng | URL | Khóa A2 | Nguồn | Việt / Anh |
|---|---|---:|---:|---:|---:|---:|
| history | 14/10 00h → 17/10 00h | 13.940 | 13.595 | 13.741 | 154 | 3.158 / 10.782 |
| normal | 17/10 00h → 18/10 00h | 3.211 | 3.111 | 3.146 | 136 | 886 / 2.325 |
| stress_history | 15/10 00h → 18/10 00h | 12.487 | 12.152 | 12.287 | 155 | 3.008 / 9.479 |
| stress | 18/10 00h → 19/10 18h | 5.148 | 5.039 | 5.099 | 140 | 1.632 / 3.516 |

**Không cộng bốn tệp.** Có 22.299 quan sát gốc. Tệp stress_history là một phần của history và normal để phục hồi trạng thái độc lập, luôn đứng trước stress. Trong từng cặp, hai tập không giao URL chuẩn hóa. Lịch sử là ngữ cảnh đầu kỳ. Khi đối soát lúc 00h ngày 18/10, 72 giờ cuối bắt đầu lúc 00h ngày 15/10. Không mặc định quét toàn bộ lịch sử cho mỗi bài.

Mỗi dòng chứa article để đưa vào bước xử lý, ID quan sát dạng đường dẫn tương đối và chỉ số dòng từ 0, article_key theo nguồn và URL, url_id, ngôn ngữ và thời gian. Các trường ngoài article dùng để kiểm tra và điều phối, không được dùng để bỏ qua chuẩn hóa. Dùng đúng logic A2 khi bổ sung trường nguồn, link và pub_date. Bỏ 3 dòng bổ sung nội dung rỗng của bodies.parquet theo quy tắc Producer. Giữ mô tả rỗng hoặc null trong bản lưu và dùng chuỗi rỗng khi chuẩn hóa như A2. Các bài không xác định được ngày đăng không thể xếp vào đoạn thời gian này.

### Độ đại diện

Cùng mẫu số là dòng đầu vào, trước gộp URL. Cột kho tính từ 1.471.171 dòng hợp lệ của lần chốt Phase 0.1. Độ dài tính trên văn bản không trống đã bỏ khoảng trắng hai đầu.

| Chỉ số | Kho | Normal | Stress |
|---|---:|---:|---:|
| Tiếng Việt | 32,96% | 27,59% | 31,70% |
| Thiếu mô tả | 41,67% | 40,08% | 38,15% |
| Thiếu thân bài | 50,00% | 47,15% | 43,57% |
| Ký tự thân bài trung vị | 2.999 | 3.023 | 2.817 |
| Dòng dư theo URL | 3,59% | 3,11% | 2,12% |
| Nguồn | 312 | 136 | 140 |

Mẫu giữ nguyên tỷ trọng tự nhiên trong đoạn đã chọn. Normal ít tin Việt hơn kho khoảng 5,37 điểm phần trăm. Stress ít bài thiếu thân hơn và ít URL lặp hơn. Nguồn lớn nhất cbsnews.com chiếm 367/3.211 dòng thường và 365/5.148 dòng stress. Cần đọc kết quả theo nguồn và ngôn ngữ. Hai đoạn không bao phủ toàn bộ báo, mùa vụ, ngày thiếu hoặc mọi dạng tin đến trễ. Chưa đo tỷ lệ trùng nội dung hoặc chạy gán nhãn lại. [Manifest](phase_0_2/manifest.json) lưu phân bố theo nguồn, giờ UTC, ngôn ngữ, độ dài và giá trị thiếu trong từng tập.

## 8. Tái lập và kiểm tra

Từ thư mục gốc dự án, dùng Python từ 3.10 và cài các dependency của dự án cùng nhóm phase02. Môi trường tạo bản này dùng Python 3.10.11, PyArrow 25.0.1, Pydantic 2.14.1 và psutil 7.2.2. Dùng cùng phiên bản mã chuẩn hóa A2 của nhánh feat/a2-incremental-medallion tại mốc efbf598 cùng các tệp Phase 0.2. Không cần Kafka để dựng và kiểm tra dữ liệu.

~~~powershell
$python = ".venv/Scripts/python.exe"
& $python -m pip install -e ".[phase02]"
$env:PYTHONPATH = "src;tests"
& $python -m unittest -v test_phase02_dataset test_phase02_metrics
& $python scripts/phase02_dataset.py verify
~~~

Bốn tệp JSONL nằm tại `data_artifacts/phase_0_2/` trên máy tạo, tổng 105.948.870 byte. Tệp bài báo nằm ngoài Git. Máy khác cần sao chép nguyên thư mục này rồi chạy verify, hoặc có bản Bronze chứa đúng [danh sách tệp đầu vào](phase_0_2/sources.txt). Chỉ dùng một trong hai cách. Với Bronze, dựng vào thư mục chưa tồn tại và kiểm tra lại như sau.

~~~powershell
& $python scripts/phase02_dataset.py build --bronze data/bronze --output data_artifacts/phase_0_2_rebuilt
& $python scripts/phase02_dataset.py verify --output data_artifacts/phase_0_2_rebuilt
~~~

[Script dữ liệu](../scripts/phase02_dataset.py) chỉ đọc các tệp đã chốt, giữ mọi dòng thuộc khoảng hợp lệ trong đó. Tệp mới của crawler không được tự thêm vào. build từ chối ghi đè và so sánh với [danh sách ID và SHA-256 từng dòng](phase_0_2/ids.csv) cùng manifest trước khi đưa kết quả ra thư mục đích. verify tính lại SHA-256 của tệp, cấu hình và nguồn, kiểm tra khóa chuẩn hóa, thứ tự, mốc thời gian, phân bố và giao giữa lịch sử với bài mới. Nếu sai, đối chiếu phiên bản dữ liệu gốc và mã xử lý. Không sửa checksum để vượt kiểm tra. Lệnh freeze chỉ dùng một lần cho phiên bản mới khi chưa có ID và manifest. Với bản hiện tại dùng build hoặc verify.

Đã dựng lại từ Bronze ở thư mục độc lập và cả bốn SHA-256 trùng khớp. Cả 22.299 dòng qua được normalize_article và clean_article khi kiểm tra đầu vào. Kiểm tra này chưa thực hiện lọc, trích xuất hoặc matching.

## 9. Sử dụng framework ở phase tiếp theo

[Framework đo](../scripts/phase02_metrics.py) nhận các hàm do bộ tích hợp từng công nghệ cung cấp. [Kiểm thử với dữ liệu giả](../tests/test_phase02_metrics.py) minh họa cách gọi. Ví dụ khung tích hợp dưới đây cần các hàm xử lý thực trước khi sử dụng.

~~~python
import json
from scripts.phase02_dataset import DATA, REFERENCE, verify
from scripts.phase02_metrics import run_pair, compare

config = REFERENCE / "config.json"
scenario = "streaming"
spec = json.loads(config.read_bytes())["scenarios"][scenario]

def initialize(i):
    verify(DATA)
    return adapter.create_isolated(i, DATA, spec)

result = run_pair(
    technology="A2", scenario=scenario, expected=spec["expected"],
    manifest=REFERENCE / "manifest.json", config=config,
    initialize=initialize, prepare=adapter.restore_and_export_initial,
    process=adapter.process, outputs=adapter.export_logical_rows,
    storage=adapter.storage_directory, extra_pids=adapter.service_pids,
    cleanup=adapter.close, report=DATA.parent / "results" / "A2-streaming.json",
)
~~~

- initialize tạo môi trường độc lập. Trong ví dụ, thời gian kiểm tra checksum thuộc phần khởi tạo. prepare trả về các dòng logic của trạng thái đầu để so sánh, gồm cả dấu nhận dạng dữ liệu nền.
- process(env, meter) phải chờ hoàn tất. Gọi meter.record(latency_ms) cho mỗi đơn vị đã xử lý xong hoặc meter.progress(count) khi chỉ biết tiến độ. Không gọi cả hai cho cùng đơn vị. Với Batch, dùng 3.211 dòng đầu vào làm mẫu số thông lượng tương đương, ghi riêng số dòng journal quét, tái sử dụng và tính lại. Không gán độ trễ toàn Batch cho mỗi bài. Với Serving, ghi tuần tự sáu độ trễ, mỗi truy vấn một lần.
- Framework lưu số hoàn tất trước hoặc đúng giây 300 và 600. Đây là số xác nhận cuối luồng. Số đang chờ thực ở Kafka, số message sau lọc, từng thao tác Storage, lỗi nghiệp vụ và thời gian hiển thị UI phải lấy riêng tại bộ tích hợp. Thời gian xử lý, CPU và RAM được đo riêng với bước chuẩn bị. Bộ lấy mẫu cách 0,2 giây tính cả tiến trình con và PID dịch vụ bổ sung. Có thể bỏ qua tiến trình rất ngắn hoặc tính trùng trang nhớ dùng chung. Với dịch vụ ngoài máy, cần bộ đếm tương đương trước khi so sánh.
- outputs trả bản ghi JSON logic có khóa nghiệp vụ và danh sách thành viên đã sắp xếp. Hàm digest băm từng dòng, sắp xếp dấu băm và giữ số lần lặp. Mỗi báo cáo ghi đúng hai lần thử, gồm cả lỗi, trung bình và độ lệch tuyệt đối. Không ghi đè đường dẫn báo cáo cũ. Không sử dụng trung bình của cặp lỗi để xếp hạng.
- Dùng compare(path_a2, path_candidate) để so báo cáo. Hàm từ chối cặp thiếu, trạng thái khác nhau hoặc cấu hình, manifest và thông tin máy khác nhau. Giá trị False nghĩa là đầu ra khác. Cần lưu kết quả logic để điều tra khác biệt. Tự kiểm tra phiên bản nghiệp vụ, giới hạn tài nguyên và chính sách cache theo mục 4 vì thông tin máy tự động không đủ để xác nhận các điều kiện đó.
