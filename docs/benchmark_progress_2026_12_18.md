# Tiến độ benchmark kiến trúc — 18/12/2026

Đã tiếp tục chạy theo yêu cầu người dùng. Toàn bộ P0–P8 trong
[kế hoạch](../plan/benchmark_kien_truc_theo_vai_tro.md) vẫn là phạm vi cần hoàn
thành; chưa chọn kiến trúc thắng hoặc thay luồng chính.

## Kết quả sau bốn vòng lúc 01 giờ 03 ngày 19/12/2026

[Dữ liệu 32 lượt](../benchmark/results/w1_rounds_1_4.json) đã qua đủ bốn
hậu kiểm. Mỗi lượt Kafka commit 1.000 tin. Cả 32 lượt đều ghi nhận ở mỗi
nhánh batch và stream 14 bài, 8 sự kiện, 8 liên kết và 6 bài chờ ghép.
Tổng số dòng ở mỗi lần công bố khớp với số tin đã hiển thị tính đến thời
điểm đó. Có 31/32 lượt đạt mục tiêu p95 ≤ 60 giây.

| Mô hình | Processor | p95 lần 4 (giây) | Trung vị p95 bốn lần (giây) | Trung vị chờ sau tin cuối (giây) |
|---|---|---:|---:|---:|
| Cold | Polars | 5,19 | 9,35 | 4,27 |
| Cold | Spark batch | 15,49 | 13,96 | 5,90 |
| Cold | Structured Streaming | 17,14 | 13,28 | 4,82 |
| Cold | Flink | 39,43 | 38,75 | 19,91 |
| Warm | Polars | 4,72 | 7,04 | 4,33 |
| Warm | Spark batch | 7,19 | 7,59 | 4,47 |
| Warm | Structured Streaming | 12,72 | 32,01 | 5,19 |
| Warm | Flink | 37,99 | 39,89 | 25,32 |

Sau ba vòng, Spark batch có trung vị warm thấp hơn Polars. Sau bốn vòng,
Polars thấp hơn Spark batch khoảng 0,55 giây. Việc đổi thứ tự cho thấy
kết quả còn nhạy với từng lần đo. Cần hoàn thành vòng 5 và xem khoảng
dao động trước khi đánh giá khả năng thay thế.

## Kết quả sau ba vòng lúc 00 giờ 26 ngày 19/12/2026

[Dữ liệu 24 lượt](../benchmark/results/w1_rounds_1_3.json) gồm ba lần đo
cho mỗi tổ hợp processor và chế độ khởi tạo mô hình. Cả 24 lượt qua đủ
bốn hậu kiểm, 23 lượt có p95 ≤ 60 giây. Mỗi lượt phát lại 1.000 tin ở
5 tin/giây. Bảng ghi p95 của từng lượt và trung vị của ba giá trị p95,
đơn vị giây. Cột cuối là trung vị thời gian từ khi phát tin cuối đến khi
toàn bộ tin đã xuất hiện trên snapshot phân loại.

| Mô hình | Processor | Lần 1 | Lần 2 | Lần 3 | Trung vị p95 | Chờ sau tin cuối |
|---|---|---:|---:|---:|---:|---:|
| Cold | Polars | 9,40 | 9,30 | 14,07 | 9,40 | 4,30 |
| Cold | Spark batch | 37,12 | 12,43 | 10,76 | 12,43 | 8,06 |
| Cold | Structured Streaming | 8,36 | 12,22 | 14,34 | 12,22 | 4,71 |
| Cold | Flink | 45,80 | 37,19 | 38,08 | 38,08 | 17,41 |
| Warm | Polars | 9,22 | 4,86 | 13,52 | 9,22 | 4,32 |
| Warm | Spark batch | 8,00 | 5,72 | 10,57 | 8,00 | 4,55 |
| Warm | Structured Streaming | 9,74 | 51,30 | 71,43 | 51,30 | 5,40 |
| Warm | Flink | 40,51 | 39,28 | 45,22 | 40,51 | 26,96 |

Cold gồm lần khởi tạo mô hình đầu tiên trong lúc xử lý. Warm khởi tạo
encoder trước khi phát tin và vẫn tính embedding cho dữ liệu thử. Hai
chế độ không kiểm soát cache hệ điều hành. Spark batch chạy trong từng
đợt của luồng streaming. Mức giảm trung vị p95 warm của Spark batch so
với Polars khoảng 13,2%, còn dưới ngưỡng 15% của kế hoạch. Cần đo đủ
năm lần, xem độ dao động, tài nguyên và khả năng khôi phục trước khi chọn.

## Mốc 20 lượt lúc 00 giờ 07 ngày 19/12/2026

[Kết quả từng lượt](../benchmark/results/w1_first_20_checked.json) ghi nhận
20/40 lượt qua bốn hậu kiểm. Có 19 lượt đạt p95 ≤ 60 giây. Trong 20.000
lần phát lại tin, 115 lần chờ quá 60 giây, gồm 7 lần ở Structured warm
lượt 2 và 108 lần ở Structured warm lượt 3. Các lượt dùng lại cùng bộ
1.000 tin. Một lượt đạt p95 vẫn có thể chứa tin chậm hơn ngưỡng.

Flink warm lượt 3 có p95 45,22 giây. Tại thời điểm chờ nhiều nhất có
247 tin đã phát nhưng chưa hiển thị. Từ khi phát tin cuối đến khi hiển thị
đủ mất 26,96 giây. Các chỉ số này đo đến lần hiển thị đầu tiên trên
snapshot phân loại riêng, bao gồm thời gian xử lý và công bố. Muốn đo
độ trễ riêng của Kafka cần xem offset của broker và consumer.

Mốc này chỉ áp dụng cho loạt streaming đối chiếu đầu tiên. Số lượt từng
processor và chế độ cache còn khác nhau. Chưa dùng kết quả để xếp hạng.

## Sau khi chạy tiếp lần hai

Đã xác minh **18/40 lượt** qua cả bốn hậu kiểm dữ liệu. Lượt 19 là Spark
warm lần 3. Đã kiểm tra tiến trình và quan hệ phụ thuộc của 15 hàng đợi
đang chờ, gồm cả Memcached và Redis cache. Hai bài cache dùng chung bộ
truy vấn, đã qua 10 unit test và còn chờ chạy dịch vụ thật.

Trong 18 lượt, 17 lượt đạt mục tiêu p95 tối đa 60 giây. Lượt Structured
warm lần 3 (`P0-A2-live-160412-67c03b`) có p95 **71,43 giây**. Giữ nguyên
lượt này trong thống kê. Hậu kiểm chạy sau khi tiếp tục, số đo lấy từ lần
chạy chính trước lúc dừng. Đây là độ trễ đến khi tin đã phân loại xuất hiện
trên snapshot riêng, chưa gồm tải RSS và làm mới trình duyệt.

Đối chiếu `message_visibility.json`, `publications.json` và các thời lượng
trong `result.json` của lượt này cho thấy 1.000 tin được phát trong 199,80
giây. Cả 108 tin chờ trên 60 giây đều xuất hiện lần đầu ở bản cập nhật
812 dòng. Hai khoảng liên tiếp giữa các lần cập nhật giải thích việc tin
phải chờ qua nhiều đợt xử lý.

| Số dòng trước và sau cập nhật | Giây từ tin đầu tiên | Chuẩn bị dữ liệu (giây) | Dựng kết quả streaming (giây) |
|---|---:|---:|---:|
| 587 → 607 | 121,1 → 160,3 | 3,22 | 32,43 |
| 607 → 812 | 160,3 → 202,8 | 25,28 | 13,27 |

Đây là thời gian thực đo ở từng bước. Chưa đủ bằng chứng để quy nguyên
nhân cho Spark, tài nguyên máy hay một tác vụ NLP cụ thể. Hai lượt
Structured warm trước đó có p95 lần lượt 9,74 và 51,30 giây.

## Mốc 17 lượt trước khi tạm dừng

| Hạng mục | Trạng thái |
|---|---|
| Backfill 10K/50K | Giữ 50 lượt đã kiểm chứng, không chạy lại để thay kết quả cũ |
| Streaming đối chiếu | **17/40 lượt** qua đủ bốn hậu kiểm; lượt 18, Structured warm repetition 3, đang chạy |
| Lượt Structured warm repetition 2 từng bị ngắt | Retry hoàn tất và qua đủ hậu kiểm; giữ dấu vết attempt trước |
| Mã nghiệp vụ đóng băng | SHA256 vẫn khớp `71c60cacaef1bc6a090b980d0cd502d11579f3ca844c3a5898a7839cf91203f7` |
| Các nhóm SDK, P2 và P3 đã chuẩn bị | Đã nối lại controller chờ tuần tự; chưa coi là lượt native thành công |
| Memcached P5 | Bổ sung control cache theo generation, 7 unit test đạt; server thật đang chờ cuối hàng đợi |
| Dữ liệu gốc và dashboard production | Không thay pointer hoặc xuất kết quả benchmark lên dashboard chính |

Streaming đã đạt: Polars có 3 lượt cold và 2 lượt warm; Spark batch, Structured
Streaming và Flink đều có 2 lượt cold và 2 lượt warm. Chưa series nào đủ N5.
Chỉ đếm lượt sau khi kiểm hash report và toàn bộ business/serving/UI/Gold gate.

Báo cáo cục bộ mới:
`data_artifacts/architecture_benchmark/roles_20261201_v3/summaries/20261218T160411512985Z/live_comparison_summary.json`.
Báo cáo có hai cohort cold/warm, không loại trial nào trong 17 lượt đã đủ gate.
Đây là snapshot tiến độ; kiểm queue hiện tại để biết các lượt hoàn thành sau đó.

## Khôi phục sau thời gian tạm dừng

Đã kiểm tra Docker Engine, image worker, runtime Linux và source fingerprint;
image vẫn là `sha256:d19ad2290696b69c5d8309f8066ecc147e73c67d1e2d5802e63e126498caf395`.
Kafka riêng của benchmark đã được khởi động lại. Attempt bị ngắt không có
result hoàn chỉnh được giữ lại, không tính thời gian 0 hoặc coi là engine fail.

Khoảng cách nhiều tuần và lần khởi động lại dịch vụ là giới hạn thực nghiệm.
Không dùng median gộp qua khoảng ngắt để tuyên bố cải thiện nhân quả. Trước khi
chọn finalist vẫn cần kiểm tra lại trong các lượt đối chiếu cùng điều kiện.
Audit và PID/creation time nằm trong `resume_20261218_audit.json`,
`resume_20261218_dispatch.json` của experiment; state file tự nó không chứng
minh tiến trình đang sống.

## Bài thử mới đã nối vào hàng đợi

`p5_memcached_control_v1` chờ sau Neo4j, không khởi động song song với processor.
Control dùng toàn bộ bộ truy vấn Gold chuẩn hóa; cache miss chạy SQL thật,
cache hit giữ nguyên kết quả. Clone generation mới thêm một sự kiện giả lập
được ghi rõ để kiểm invalidation và old fill đến muộn. Kiểm native TTL và
explicit delete item; không diễn giải explicit delete thành pressure eviction.
Memcached không phải kho dữ liệu bền vững và chưa được chọn cho production.

Mã: [query_cache.py](../benchmark/roles/query_cache.py),
[memcached_probe.py](../benchmark/roles/memcached_probe.py),
[compose_memcached.yaml](../benchmark/roles/compose_memcached.yaml).
Unit test bao gồm framing TCP thiếu byte, protocol injection, NULL/0, Unicode,
số nguyên lớn, corruption, mất kết nối, oversize và delayed old fill. Bảy test
đã đạt; kiểm cú pháp Python và Compose config cũng đạt. Native service chưa
chạy tại thời điểm viết, chưa có latency N5 hoặc quyết định P5.

P1 còn các lượt streaming, SDK, full flow và finalist; các kiểm tra thành phần
đã chuẩn bị không thay thế việc triển khai và kiểm chứng đầy đủ P2–P8. Xem
[báo cáo 08/12](benchmark_progress_2026_12_08.md) cho các số đo đã hoàn thành
trước khi tiếp tục.
