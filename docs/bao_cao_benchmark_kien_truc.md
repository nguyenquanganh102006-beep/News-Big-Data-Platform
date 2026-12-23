# Báo cáo benchmark kiến trúc hệ thống tin tai nạn giao thông

**News Big Data Platform · Số liệu đến 21 giờ 24 ngày 23/12/2026 · Thử nghiệm trên một máy**

## Tóm tắt cho người đọc

**Đề xuất giữ kiến trúc A2 hiện tại gồm Kafka, Python/Polars và DuckDB.** Các thử nghiệm đã tìm thấy những phương án nhanh hơn ở một số bước, nhưng chưa có đủ bằng chứng rằng thay một thành phần sẽ giúp toàn hệ thống đáp ứng yêu cầu về tốc độ, độ đúng và khả năng phục hồi.

Phát hiện quan trọng nhất là **tin mới phải chờ quá lâu khi hệ thống đang dựng lại lịch sử**. Trong thử nghiệm nhận tin thông thường, các tổ hợp dùng Polars có độ trễ P95 khoảng 5–7,4 giây. Khi vừa nạp lại lịch sử vừa nhận 1.000 tin mới, phương án nhanh nhất trong ba mô hình thử nghiệm vẫn mất gần 18 phút ở P95. Mục tiêu là 60 giây.

Đợt đo lặp P6 đã hoàn thành 30/30 lượt. P7 tạm dừng ở 27/40 lượt kiểm tra tương tác. P8 chưa triển khai. Các kết quả dưới đây phục vụ quyết định kỹ thuật trên máy thử nghiệm. Hệ thống chính chưa chuyển kiến trúc.

## Tiến độ và công nghệ theo từng giai đoạn

Bảng ghi nhận kết quả đến thời điểm tạm dừng ngày 23/12/2026. Số lượt hoàn thành chỉ áp dụng cho phép thử được nêu trong từng dòng. Một công nghệ đã chạy thử chức năng vẫn cần được đo trong toàn luồng trước khi có thể chọn thay thế A2.

| Giai đoạn | Tiến độ | Công nghệ và nội dung đã kiểm tra | Công nghệ hoặc công việc còn thiếu |
|---|---|---|---|
| **P0 · Chuẩn bị** | Đã có đối chứng | A2 gồm Kafka, Python/Polars và DuckDB. Đã cố định dữ liệu, mã nguồn và mô hình, đối chiếu 238.106 bản ghi. | Duy trì kiểm tra mã băm và cấu hình tài nguyên khi chạy các vòng sau. |
| **P1 · Xử lý dữ liệu** | Đã đo **10/10 lượt toàn lịch sử** với hai ứng viên cuối | Polars, Spark, Spark Structured Streaming, Flink, Hadoop MapReduce, Kafka Streams và Storm đã có số đo. [Pig](../benchmark/results/p1_pig_20261219.json) đã thử sắp xếp và đếm theo nguồn. [YARN](../benchmark/results/p1_yarn_20261219.json) đã chạy tác vụ đếm từ. | Chưa đo xử lý ngôn ngữ trên Pig hoặc hiệu năng xử lý tin tai nạn trên YARN. Cần kiểm tra Polars và Spark khi ghép với các kho và hàng đợi khác nhau. |
| **P2 · Lưu trữ** | Đã đo **5 cặp phát lại** 50.000 tin | [Ổ cục bộ, HDFS, Parquet, Avro, ORC và Delta Lake](../benchmark/results/p2_components_50k_n5_20261219.json). Đã thử khởi động lại DataNode và [5 lượt chuyển dữ liệu bằng Sqoop](../benchmark/results/p2_sqoop_50k_20261219.json) giữa PostgreSQL và HDFS. | Cần so sánh khi ghép HDFS với từng bộ xử lý. Chưa kiểm chứng khả năng chịu lỗi của cụm nhiều máy. |
| **P3 · Kho phục vụ dashboard** | Đã đo SQL và thử từng nhóm NoSQL | DuckDB, PostgreSQL, MongoDB, CouchDB, Cassandra, HBase, Redis và Neo4j. DynamoDB mới thử bằng DynamoDB Local. HBase dùng ZooKeeper tích hợp. | Chưa có kết quả riêng cho Riak, trình giả lập Bigtable và tình huống mất một nút ZooKeeper. Cần kiểm tra toàn bộ đường ghi Gold trên kho thay thế. |
| **P4 · Hàng đợi** | Đã tổng hợp **75 lượt** | Kafka, Redis List từng tin và Redis List gom lô. Đã thử tải thường, tải cao, phát lại và [phục hồi khi mất một nút](../benchmark/results/p4_replication_report_20261222.json). | Lượt tải cao của Redis từng tin dừng ở 899/10.000 xác nhận. Còn kiểm tra ảnh hưởng của kích thước lô khi ghép với bộ xử lý ở P7. |
| **P5 · Truy vấn và bộ nhớ đệm** | Đã đối chiếu **16.800 truy vấn W6** | DuckDB, Spark SQL và PrestoDB. Đã thử riêng Elasticsearch cho tìm kiếm, Redis và Memcached cho bộ nhớ đệm. | Chưa có số đo cho Hive, Impala và Druid. Cần đo tỷ lệ truy vấn dùng lại được kết quả đã lưu khi dữ liệu cập nhật liên tục. |
| **P6 · Mô hình xử lý** | **30/30 lượt** phát lại hỗn hợp, đủ 5 vòng | Batch, Lambda và Kappa đã chạy với tin mới và tin trùng lịch sử. Đã đối chiếu 21 phiên bản dashboard khi sửa và phục hồi dữ liệu. | Cả ba mô hình đều chưa đạt mục tiêu 60 giây khi nạp lại lịch sử. Chưa có kết quả cho Oozie về điều phối, thử lại và tiếp tục tác vụ sau lỗi. |
| **P7 · Kiểm tra tổ hợp** | **Tạm dừng ở 27/40 lượt (67,5%)** | Đã chạy đủ 3 vòng cho 8 tổ hợp Polars/Spark × Kafka/Redis × giới hạn 16/512 tin, thêm 3 lượt ở vòng 4. AppTest đã kiểm tra dashboard trên dữ liệu lịch sử. | Còn 13 lượt chưa xác nhận. Cần kiểm tra thêm tổ hợp kho lưu và công cụ truy vấn, lỗi toàn luồng và khả năng khôi phục. |
| **P8 · Chạy thử và chuyển đổi** | **Chưa triển khai** | Chưa có kết quả chạy thử phương án thay thế với dữ liệu mới. A2 vẫn là luồng chính. | Chạy thử trên kho riêng, so với A2, thử quay lui và theo dõi ít nhất 24 giờ hoặc một chu kỳ tải đại diện trước khi quyết định chuyển. |

Xem [tiến độ từng lượt P6 và P7](../plan/tien_do_benchmark.md) để biết tổ hợp nào đã chạy đủ số vòng.

## 1. Mục đích benchmark

Một vụ va chạm có thể được nhiều báo đưa tin. Cùng một bài cũng có thể xuất hiện nhiều lần khi hệ thống thu thập lại hoặc khi tòa soạn cập nhật nội dung. Hệ thống cần đưa tin mới lên dashboard sớm, gộp đúng các bài cùng vụ và giữ thống kê nhất quán khi nhận bản sửa hoặc phát lại dữ liệu cũ.

Benchmark là quá trình chạy các phương án trên cùng dữ liệu và đo kết quả để trả lời ba câu hỏi.

1. **Chậm ở đâu?** Tin đang chờ trong hàng đợi, đang được xử lý, đang chờ công bố hay đang được dashboard đọc?
2. **Nên thay thành phần nào?** Ví dụ, thay Kafka bằng Redis có giúp tin đến dashboard nhanh hơn khi vẫn dùng cùng bộ xử lý và cơ sở dữ liệu?
3. **Có thể chuyển sang phương án mới an toàn không?** Nếu tiến trình dừng giữa chừng, hệ thống có thể phát lại dữ liệu mà không mất tin, đếm trùng vụ hoặc hiển thị kết quả cũ đã bị sửa không?

### Luồng dữ liệu dùng làm đối chứng

```text
Báo tiếng Việt và tiếng Anh
          ↓
Bronze    Lưu các lần thu thập bài báo
          ↓
Kafka     Chuyển tin từ nguồn vào hàng đợi để xử lý
          ↓
Silver    Chuẩn hóa → khử trùng → lọc tin tai nạn → trích xuất thông tin
          ↓
Gold      Ghép các bài cùng vụ → tổng hợp địa điểm, thương vong → lưu DuckDB
          ↓
Dashboard Đọc phiên bản đã công bố và hiển thị thống kê theo vụ
```

Python/Polars đảm nhiệm phần xử lý dữ liệu trong A2. Streaming cập nhật kết quả tạm thời khi nhận tin. Batch xử lý theo lô để đối soát lại dữ liệu. Dashboard cho phép xem riêng từng kho. **Không cộng số vụ của hai kho**, vì chúng có thể chứa cùng một tai nạn.

## 2. Cách đo và cách đọc số liệu

Nhóm thử lần lượt từng vai trò, giữ các phần còn lại gần với cấu hình đối chứng nhất có thể. Sau đó nhóm ghép các thành phần để kiểm tra xem lợi ích đo riêng có còn giữ được khi chạy chung hay không.

| Chỉ số | Cách hiểu |
|---|---|
| Độ trễ P95 | Nếu xếp 1.000 tin theo thời gian chờ tăng dần, P95 là thời gian của tin thứ 950. Khoảng 5% tin có thể chậm hơn. |
| Trung vị qua 5 lượt | Lấy giá trị ở giữa sau khi sắp xếp 5 kết quả. Với độ trễ, tính P95 từng lượt rồi lấy trung vị của 5 số đó. |
| Thời gian xử lý hết tồn đọng | Sau khi gửi xong tin cuối, hệ thống cần thêm bao lâu để công bố hết kết quả. |
| Tính đúng | Đối chiếu bài, sự kiện, liên kết giữa bài và vụ, danh sách chờ duyệt và số liệu dashboard với dữ liệu tham chiếu. |
| Khả năng phục hồi | Kiểm tra dữ liệu sau khi dừng tiến trình, khởi động lại, gửi lại tin cũ hoặc sửa và rút bài. |

**Điểm kết thúc phép đo rất quan trọng.** Tin đã được ghi vào nhật ký vẫn có thể đang chờ lọc, ghép sự kiện hoặc công bố. Báo cáo ghi rõ khi nào đo đến bước ghi dữ liệu, khi nào đo đến lúc kết quả sẵn sàng hoặc được dashboard đọc.

Theo [quy tắc lựa chọn trong kế hoạch](../plan/benchmark_kien_truc_theo_vai_tro.md), ứng viên phải qua kiểm tra dữ liệu, độ bền và tài nguyên. Mức cải thiện mặc định cần đạt ít nhất 15% ở chỉ số chính, vượt dao động giữa các lần chạy và không làm chỉ số quan trọng khác xấu hơn 10%. Mục tiêu độ trễ tin mới là 60 giây.

### Các bộ thử nghiệm

Ký hiệu **P** chỉ giai đoạn ra quyết định. Ký hiệu **W** chỉ tình huống dùng để đo. Một giai đoạn có thể sử dụng nhiều tình huống.

| Mã | Tình huống | Mục đích |
|---|---|---|
| W0 | Mẫu nhỏ có bài Anh–Việt, bài trùng và dữ liệu lỗi | Phát hiện sai định dạng hoặc sai nghiệp vụ trước khi chạy lớn |
| W1 | Phát đều 1.000 hoặc 10.000 tin | Đo độ trễ tin mới và lượng tin tồn đọng |
| W2 | Gửi dồn 10.000 hoặc 50.000 tin | Đo khả năng xử lý dữ liệu bổ sung số lượng lớn |
| W3 | Phát lại toàn bộ 238.106 bản ghi lịch sử | Đo thời gian dựng lại hệ thống và đối chiếu toàn kho |
| W4 | Tập 3.228 bài dành riêng cho ghép sự kiện | Tách ảnh hưởng của cách ghép và cửa sổ thời gian |
| W5 | Cập nhật, nhận tin muộn, rút bài, phát lại và phục hồi | Kiểm tra số liệu có còn đúng sau thay đổi |
| W6 | 1, 5 hoặc 10 ứng dụng khách đọc đồng thời, có cập nhật nền | Đo tốc độ truy vấn và tính nhất quán khi đổi phiên bản |

## 3. Nội dung và kết quả từng giai đoạn

### P0 · Chuẩn bị dữ liệu và kiến trúc đối chứng

**Mục đích.** Bảo đảm hai phương án được so sánh trên cùng đầu vào, cùng quy tắc nghiệp vụ và cùng cách xác nhận kết quả.

**Cách thực hiện.** Cố định dữ liệu lịch sử, phiên bản xử lý và mô hình. Chạy A2 với Kafka thật, dùng kho thử nghiệm riêng và lưu mã băm để phát hiện thay đổi dữ liệu hoặc mã nguồn.

**Kết quả.** [Lượt đối chứng toàn lịch sử](benchmark_progress_2026_12_22.md) xác nhận đủ 238.106 bản ghi. Trong đó 237.868 bản ghi hợp lệ và 238 bản ghi được cách ly để kiểm tra. Đối chiếu dữ liệu hợp lệ không phát hiện dòng sai khác với bản tham chiếu.

| Đầu ra từ cùng lịch sử | Bài tai nạn | Bài đã gắn vào vụ | Bài chờ duyệt | Số vụ |
|---|---:|---:|---:|---:|
| Batch | 3.227 | 1.531 | 1.696 | 1.495 |
| Streaming | 3.227 | 1.553 | 1.674 | 1.517 |

Ví dụ ở Batch, 1.531 bài được gắn vào 1.495 vụ vì một số vụ có nhiều bài đưa tin. 1.696 bài còn lại chưa được tự động gắn vào vụ. Do đó, số vụ trên dashboard chưa đại diện cho toàn bộ tai nạn được đề cập trong nguồn báo. Đối chiếu với bản tham chiếu cũng chưa đo được tỷ lệ bỏ sót tin tai nạn trong thực tế.

### P1 · Chọn bộ xử lý dữ liệu

**Mục đích.** Tìm bộ xử lý vừa dựng lại lịch sử nhanh, vừa xử lý được tin mới mà vẫn giữ nguyên nghiệp vụ.

**Cách thực hiện.** So sánh Polars, Spark, Spark Structured Streaming, Flink và Hadoop ở các tình huống phù hợp. Kafka Streams và Storm được đo trong đợt riêng có Polars làm đối chứng. Hai phương án Polars và Spark được đưa vào phép thử toàn lịch sử, mỗi phương án chạy 5 lượt.

| Phép đo | Polars | Spark |
|---|---:|---:|
| [Dựng lại toàn bộ lịch sử W3](../benchmark/results/p1_v2_w3_report_20261222.json) | 50 phút 33 giây | 51 phút 39 giây |
| [P95 tin mới W1 sau khởi động](../benchmark/results/p1_processor_screen_20261220.json) | 5,06 giây | 7,96 giây |

**Kết quả.** Cả 10 lượt W3 đều qua đối chiếu. Polars nhanh hơn khoảng 2,1% trên lịch sử, mức chênh nhỏ so với ngưỡng 15%. Polars cũng có độ trễ thấp hơn ở W1. Giữ Polars và tiếp tục dùng Spark để kiểm tra tương tác ở P7.

**Vì sao Batch và Streaming lệch 22 vụ?** Trong [phép thử W4](../benchmark/results/p1_w4_windows_v2_20261222.json), hai chế độ gắn bài giống nhau trên cả 3.228 bài khi cùng dùng 24 giờ hoặc cùng dùng 48 giờ. Mở cửa sổ từ 24 lên 48 giờ khiến 22 bài chuyển sang chờ duyệt. Đây là khoảng thời gian tìm vụ có thể liên quan, không phải chu kỳ chạy. W4 dùng tập riêng, nhiều hơn đầu ra W3 một bài. Cần nhãn thủ công để kết luận cửa sổ nào chính xác hơn.

### P2 · Chọn cách lưu và đọc lại dữ liệu

**Mục đích.** Kiểm tra xem thay đổi nơi lưu, định dạng hoặc cách chia tệp có rút ngắn thời gian xử lý toàn luồng không.

**Cách thực hiện.** Kiểm kê Bronze, kiểm tra khả năng khôi phục dữ liệu sau khi chia tệp, rồi so sánh Parquet trên ổ cục bộ với HDFS trên cùng máy. Mỗi bên phát lại 50.000 tin qua A2 đến khi công bố kết quả.

| Trung vị qua 5 lượt | Cục bộ | HDFS |
|---|---:|---:|
| Đọc và kiểm tra tệp | 0,40 giây | 1,88 giây |
| Toàn luồng | 588,89 giây | 591,93 giây |

**Kết quả.** [Chênh lệch toàn luồng](../benchmark/results/p2_layout_replay_50k_n5_20261219.json) chỉ khoảng 3 giây trên gần 10 phút. Phần lớn thời gian nằm sau bước đọc tệp. Giữ Parquet cục bộ trên máy hiện tại. Phép đo một máy chưa phản ánh lợi ích của HDFS khi phân tán dữ liệu và chịu lỗi trên nhiều máy.

### P3 · Chọn cơ sở dữ liệu phục vụ dashboard

**Mục đích.** Đánh giá khả năng đọc số liệu khi vẫn có tác vụ ghi, truy vấn bằng chứng của từng vụ và phục hồi sau sự cố.

**Cách thực hiện.** So sánh DuckDB với PostgreSQL trên các bảng đã chuẩn hóa. Thử thêm các kho theo từng loại truy vấn, gồm MongoDB, CouchDB, Redis, Cassandra, HBase và Neo4j. Mức kiểm chứng giữa các công nghệ khác nhau, nên không xếp tất cả vào một bảng tốc độ chung.

| P95 với 10 ứng dụng khách và tác vụ ghi nền | DuckDB | PostgreSQL |
|---|---:|---:|
| Truy vấn tổng quan | 59,63 ms | 42,68 ms |
| Truy vấn bằng chứng của vụ | 112,91 ms | 145,92 ms |

**Kết quả.** [PostgreSQL đọc tổng quan nhanh hơn](../benchmark/results/p3_sql_n5_20261219.json), nhưng truy vấn bằng chứng chậm hơn khoảng 29%. [Tám tình huống dừng tiến trình ghi](../benchmark/results/p3_sql_atomicity_20261222.json) cho kết quả phục hồi nhất quán ở cả hai hệ. Giữ DuckDB cho hệ thống hiện tại. PostgreSQL cần được đo thêm trên toàn bộ đường ghi Gold trước khi cân nhắc chuyển đổi.

Trong [thử nghiệm đồ thị](../benchmark/results/p3_graph_n5_v3_20261223.json), trung vị P95 của nhóm 4 truy vấn là 19,96 ms với DuckDB và 852,80 ms với Neo4j qua HTTP. Kết quả bao gồm chi phí giao tiếp HTTP và chỉ áp dụng cho nhóm truy vấn đã thử.

### P4 · So sánh Kafka và Redis làm hàng đợi

**Mục đích.** Xác định hàng đợi nào giúp tin được ghi nhận sớm, xử lý hết tồn đọng nhanh và phát lại được khi có sự cố.

**Cách thực hiện.** Giữ bộ xử lý Polars, thay hàng đợi và chính sách nhận tin. Đo cả tải thông thường, tải gửi dồn và tải cao. [Bảng tổng hợp](../benchmark/results/p4_screen_paired_v3_20261223.json) gồm 75 lượt đã hoàn thành.

| Chỉ số | Kafka | Redis, tối đa 512 tin/lần đọc |
|---|---:|---:|
| P95 từ gửi đến ghi nhật ký ở tải thường | 2,66 giây | 2,49 giây |
| Tin còn chờ công bố sau 200 giây ở tải cao | 3.217 | 2.446 |
| Thời gian thêm để công bố hết | 114,43 giây | 90,66 giây |

**Kết quả.** Redis giảm khoảng 6,5% độ trễ ghi ở tải thường, chưa đạt ngưỡng 15%. Trong [10 lượt tải cao](../benchmark/results/p4_pressure_lag_v3_20261223.json), mỗi lượt gửi 10.000 tin ở tốc độ 50 tin/giây. Hai bên đều xác nhận đủ tin, nhưng đều còn tồn đọng khi gửi xong. Redis giải quyết phần tồn đọng nhanh hơn trong thử nghiệm này. Giữ Kafka làm đối chứng và kiểm tra thêm Redis ở P7.

Một lượt Redis xử lý từng tin đã dừng theo yêu cầu ở 899/10.000 xác nhận. Lượt này được ghi riêng và không dùng để xếp hạng.

### P5 · Tối ưu truy vấn, tìm kiếm và bộ nhớ đệm

**Mục đích.** Xác định dashboard có cần thêm dịch vụ truy vấn, tìm kiếm hoặc bộ nhớ đệm để trả kết quả nhanh hơn khi nhiều người cùng xem.

**Cách thực hiện.** Đo 16.800 truy vấn trong 1.200 nhóm với 1, 5 và 10 ứng dụng khách. Kiểm tra cả lúc đổi phiên bản dữ liệu. Đo tìm kiếm và bộ nhớ đệm trong các phép thử riêng.

| Phép thử | Kết quả |
|---|---|
| [W6 với 10 ứng dụng khách khi đổi phiên bản](../benchmark/results/p5_w6_audit_v2_20261222.json) | P95 nhóm truy vấn là 0,76 giây với DuckDB, 27,62 giây với Spark SQL và 75,58 giây với Presto. Thời gian gồm chờ đồng bộ. |
| [Tìm kiếm 7 chuỗi cố định](../benchmark/results/p5_search_report_v2_20261222.json) | Qua 1.470 truy vấn, DuckDB nhanh hơn Elasticsearch khoảng 657 ms ở trung vị chênh lệch P95 theo cặp sau khởi động. |
| [Bộ nhớ đệm với 10 ứng dụng khách](../benchmark/results/p5_cache_n5_20261219.json) | Khi đã có kết quả trong Redis, P95 giảm từ 458,83 xuống 186,92 ms. Khi thay phiên bản dữ liệu, P95 tăng từ 283,03 lên 664,87 ms. |

**Kết quả.** Tiếp tục truy vấn trực tiếp DuckDB. Bộ nhớ đệm đáng cân nhắc nếu người dùng thường lặp lại cùng truy vấn giữa hai lần cập nhật. Cần đo tần suất đó trên tải thực. Thử nghiệm chuỗi cố định chưa đánh giá chất lượng tìm kiếm toàn văn.

### P6 · So sánh Batch, Lambda và Kappa khi vừa nạp lịch sử vừa nhận tin

**Mục đích.** Kiểm tra điều gì xảy ra với tin vừa đến nếu hệ thống đang dựng lại dữ liệu của nhiều tháng trước.

| Mô hình | Cách xử lý trong thử nghiệm |
|---|---|
| Batch | Gom lịch sử và tin mới, xử lý rồi công bố một lần ở cuối. |
| Lambda | Ghi tin mới ở một nhánh riêng trong khi nhánh lịch sử chạy. Khi công bố, đối soát hai nhánh theo mốc tin đã xử lý. |
| Kappa | Dùng chung một đường xử lý cho lịch sử và tin mới. Công bố kết quả theo các mốc đã xử lý xong. |

**Cách thực hiện.** Mỗi lượt nhận 1.000 tin với tốc độ 5 tin/giây. Nhóm *tin mới* tách 1.000 tin khỏi lịch sử rồi gửi lại trong lúc nạp. Nhóm *tin trùng* giữ đủ lịch sử và gửi lại 1.000 tin đã có. Tất cả dùng cùng quy tắc ghép 48 giờ, tối đa 16 luồng CPU, 5 GiB RAM cho tiến trình Docker và GPU RTX 4050 cho bước mã hóa văn bản.

**Kết quả [30 lượt đo](../benchmark/results/p6_cuda_n5_20261223.json)** gồm 3 mô hình × 2 tình huống × 5 lần. Bảng ghi trung vị P95 từ lúc gửi đến lúc bộ nạp dashboard đọc được kết quả.

| Tình huống | Batch | Lambda | Kappa |
|---|---:|---:|---:|
| Tin mới ngoài lịch sử | **17,85 phút** | 46,88 phút | 43,40 phút |
| Tin trùng lịch sử | 18,04 phút | **14,46 phút** | 16,99 phút |

Các phương án cho cùng kết quả cuối. [Thử nghiệm sửa và phục hồi W5](../benchmark/results/p6_w5_dashboard_20261221.json) cũng đã đối chiếu 21 phiên bản qua 7 tình huống trên 3 mô hình. Tuy nhiên, **cả 30.000 lượt tin trong phép đo hỗn hợp đều chờ quá 60 giây**.

**Vì sao luồng nhận tin nhanh vẫn có thể hiển thị chậm?** Với Lambda và Kappa, mỗi lượt có ba mốc công bố gồm hết lịch sử, thêm 512 tin và đủ 1.000 tin. Khi có thay đổi, bộ thử dựng lại Silver và Gold. Khi toàn bộ tin trùng, hệ thống có thể dùng lại Gold, nhưng vẫn phải đợi lần dựng lịch sử đầu tiên.

Ví dụ, [một tin ở P95 trong vòng Lambda đầu tiên](../benchmark/results/p6_cuda_phases_20261223.json) đi qua bốn bước sau.

| Bước | Thời gian |
|---|---:|
| Gửi và ghi xong ở nhánh nhận tin mới | 87,66 giây |
| Chờ bắt đầu dựng kết quả | 1.583,09 giây |
| Dựng, công bố và chờ lượt đọc | 1.132,20 giây |
| Dashboard đọc dữ liệu | 1,92 giây |
| **Tổng** | **2.804,87 giây, khoảng 46 phút 45 giây** |

Với tin này, tối ưu riêng giao diện chỉ tiết kiệm được một phần rất nhỏ. Ưu tiên tiếp theo là giảm thời gian chờ công bố và tránh tính lại các bài, sự kiện không đổi.

### P7 · Kiểm tra các thành phần khi ghép chung

**Mục đích.** Kiểm tra xem bộ xử lý, hàng đợi và kích thước lô ảnh hưởng lẫn nhau như thế nào. Một hàng đợi ghi nhanh chưa chắc giúp người dùng thấy tin nhanh nếu phần xử lý sau đó chậm.

**Cách thực hiện.** Ghép 2 bộ xử lý × 2 hàng đợi × 2 giới hạn lô, lặp 5 vòng. Mỗi lượt nhận 1.000 tin ở tốc độ 5 tin/giây. Giới hạn 512 nghĩa là mỗi lần đọc nhiều nhất 512 tin, không bắt buộc chờ đủ 512 tin.

**Kết quả tạm thời.** Đã hoàn tất [27/40 lượt](../plan/tien_do_benchmark.md). Bảng chỉ dùng 24 lượt của 3 vòng có đủ cả 8 tổ hợp. Ba lượt đã đạt của vòng 4 được giữ trong tiến độ. Mỗi ô là trung vị P95 từ lúc gửi đến khi phiên bản chứa tin đã được công bố.

| Bộ xử lý và hàng đợi | Tối đa 16 tin/lần đọc | Tối đa 512 tin/lần đọc |
|---|---:|---:|
| Polars và Kafka | 7,41 giây | 7,17 giây |
| Polars và Redis | 6,17 giây | 4,99 giây |
| Spark và Kafka | 18,33 giây | 15,51 giây |
| Spark và Redis | 14,56 giây | 13,60 giây |

Polars và Redis với giới hạn 512 có số đo thấp nhất trong 3 vòng đầy đủ. Chưa đủ 5 vòng để chọn tổ hợp thay thế. Bảng được tính từ `message_visibility.json` của các lượt đã qua kiểm tra trong hàng đợi `p7_live_cross_v1` bằng quy tắc P95 của [bộ tổng hợp P7](../benchmark/p7_interaction_report.py).

**Vì sao P7 tính bằng giây còn P6 tính bằng phút?** P7 đo nhận tin thông thường đến lúc công bố. P6 vừa dựng lại gần 238.000 bản ghi lịch sử vừa nhận tin và còn đợi bộ nạp dashboard đọc được kết quả. Hai bài thử trả lời hai câu hỏi khác nhau. Không thể dùng số đo P7 để kết luận hệ thống đạt mục tiêu 60 giây trong lúc dựng lại lịch sử.

**Kiểm tra dashboard.** [AppTest trên dữ liệu W3](../benchmark/results/p7_native_w3_20261223.json) xác nhận 1.495 vụ Batch và 1.517 vụ Streaming, bộ lọc Anh–Việt, tổng lịch sử, hôm nay và chuyển kho. Mỗi kho có 5 vụ tại Việt Nam thiếu thông tin để tô bản đồ cấp tỉnh, vẫn được tính ở cấp quốc gia. [Bài thử bổ sung](../tests/test_dashboard_p7.py) kiểm tra trường hợp bài tháng 3/2026 nhắc năm 2024 và xác nhận năm không bị tính thành số người tử vong.

### P8 · Chạy thử với tin mới và chuẩn bị chuyển đổi

**Mục đích.** Bảo đảm kiến trúc được chọn có thể vận hành với tin mới thực tế và quay về phiên bản trước nếu có sự cố.

**Cách thực hiện theo kế hoạch.** Chạy thử song song trên kho riêng với một đợt thu thập tin mới, so sánh với A2, kiểm tra lỗi và thử khôi phục hàng đợi, vị trí đọc tin, trạng thái xử lý, cấu trúc dữ liệu và phiên bản dashboard. Theo dõi tối thiểu 24 giờ hoặc một chu kỳ tải đủ đại diện trước khi quyết định chuyển.

**Trạng thái.** Chưa triển khai P8. Chưa có kết quả chạy thử với tin mới để xác nhận phương án thay thế an toàn. Các phép thử phục hồi riêng lẻ ở giai đoạn trước chưa đủ để nghiệm thu toàn hệ thống.

## 4. Kết luận và thứ tự ưu tiên

| Quyết định | Căn cứ |
|---|---|
| **Giữ A2** với Kafka, Python/Polars và DuckDB, tiếp tục dùng Parquet cục bộ | Chưa có tổ hợp thay thế được kiểm chứng đầy đủ trên cả tin mới, lịch sử và phục hồi. |
| **Ưu tiên giảm thời gian công bố khi dựng lại lịch sử** | Trong P6, cả ba mô hình đều vượt 60 giây. Thời gian chờ và dựng lại dữ liệu chiếm phần lớn độ trễ quan sát được. |
| **Giữ Redis trong danh sách thử tiếp** | Redis xử lý tồn đọng tốt hơn trong phép thử tải cao và kết hợp tốt với Polars ở ba vòng P7 đầu. Lợi thế chưa ổn định ở mọi chỉ số. |
| **Chưa chuyển luồng chính** | P7 còn thiếu lượt đo và kiểm tra tổ hợp. P8 chưa chạy thử trên tin mới và chưa xác nhận quy trình quay lui. |

### Ba việc cần làm tiếp theo

1. Hoàn tất 13 lượt P7 chưa được xác nhận và kiểm tra thêm tương tác giữa kho lưu, bộ xử lý và công cụ truy vấn.
2. Thử giới hạn cả thời gian chờ lẫn kích thước lô, tái sử dụng kết quả Silver và chỉ tính lại các vụ chịu ảnh hưởng. Chạy lại tình huống có tin đến muộn, sửa và rút bài để kiểm tra tính đúng trước khi so tốc độ.
3. Đưa tổ hợp đủ điều kiện vào P8 trên kho riêng. Chỉ chuyển cấu hình sau khi xác nhận dữ liệu, độ trễ và khả năng quay lui.

**Giới hạn của báo cáo.** Các phép đo được thực hiện trên một máy với ngân sách tài nguyên khác nhau giữa một số giai đoạn. Chỉ so sánh trực tiếp các ứng viên trong cùng điều kiện. Số liệu phản ánh hiệu năng hệ thống với tập dữ liệu đã thử, chưa chứng minh độ chính xác thực địa của bộ lọc, chất lượng ghép vụ hay khả năng phục vụ một cụm nhiều máy.

Đọc thêm [kế hoạch và tiêu chí nghiệm thu](../plan/benchmark_kien_truc_theo_vai_tro.md), [bảng tiến độ](../plan/tien_do_benchmark.md) và [phân tích kỹ thuật theo từng vai trò](benchmark_decisions_2026_12_23.md).
