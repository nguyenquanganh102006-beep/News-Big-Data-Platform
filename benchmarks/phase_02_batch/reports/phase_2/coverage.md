# Độ phủ nhãn tai nạn trên Bronze

**Chưa xác định được tỷ lệ tin tai nạn của toàn kho.** Hai bản Silver cũ chỉ quan sát được một phần URL. Tin chưa xử lý và tin chưa rõ nhãn đều có thể chứa vụ tai nạn.

## Phạm vi đối chiếu

- [Kiểm kê Bronze](extended/inventory.json) chốt lúc `2026-12-27T14:39:00.258453+07:00`. Mỗi URL chuẩn có tiêu đề hợp lệ được tính một lần, theo cùng quy tắc chọn bản ghi của Phase 2. Ngôn ngữ lấy từ bản ghi Bronze đại diện và có thể do cấu hình nguồn quy định.
- Silver công bố `20261201_101702_b5297a0d` lúc `2026-12-01T10:17:29.756800+00:00` có 238.106 URL. Catalog A2 `20261128-012203-02b41ba7` có 25.299 URL. Hai phiên bản khác nhau về phạm vi và bộ lọc.
- Ghép bằng SHA-256 của URL chuẩn. Nếu Silver thiếu `normalized_url`, áp dụng hàm chuẩn hóa dự án cho `link`. Cột trùng tiêu đề so thêm SHA-256 sau khi bỏ khoảng trắng hai đầu. Cùng URL và tiêu đề vẫn có thể khác mô tả, thân bài hoặc phiên bản xử lý.

| Ngôn ngữ | Bronze | Có trong Silver công bố | Độ phủ URL | Cùng URL và tiêu đề trong Silver | Có trong catalog A2 | Chỉ có ở A2 | Thiếu cả hai |
|---|---:|---:|---:|---:|---:|---:|---:|
| vi | 471.687 | 56.239 | 11,92% | 55.560 | 25.299 | 0 | 415.448 |
| en | 982.116 | 181.746 | 18,51% | 162.341 | 0 | 0 | 800.370 |
| Tổng | 1.453.803 | 237.985 | 16,37% | 217.901 | 25.299 | 0 | 1.215.818 |

## Nhãn Silver công bố trong phần giao với Bronze

Mẫu số của tỷ lệ tai nạn là các URL có nhãn sau khi loại bản sao nội dung theo Silver, bao gồm cả nhóm chưa rõ. Tỷ lệ có nhãn lấy mẫu số là toàn bộ URL Bronze cùng hàng. Số URL trùng lặp phản ánh kết quả khử trùng trong bản Silver cũ.

| Ngôn ngữ | Bản sao | Có nhãn sau khử trùng | Tỷ lệ có nhãn | Tai nạn | Ngoài phạm vi | Chưa rõ | Tỷ lệ chưa rõ | Tỷ lệ tai nạn |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| vi | 183 | 56.056 | 11,88% | 727 | 55.123 | 206 | 0,37% | **1,30%** |
| en | 1.504 | 180.242 | 18,35% | 2.501 | 22.763 | 154.978 | 85,98% | **1,39%** |
| Tổng | 1.687 | 236.298 | 16,25% | 3.228 | 77.886 | 155.184 | 65,67% | **1,37%** |

Tỷ lệ chưa rõ cao ở nhóm tiếng Anh khiến so sánh trực tiếp giữa hai nhóm ngôn ngữ dễ sai lệch. Đây là tỷ lệ gán nhãn bài viết, chưa có nhãn chuẩn độc lập để đo độ chính xác hoặc tỷ lệ bỏ sót. Một vụ có thể xuất hiện trên nhiều URL.

## Catalog A2 cũ trong phần giao với Bronze

Chỉ tính ba nhãn `accident`, `not_accident` và `uncertain` sau khi loại bản sao và video bỏ qua. Không cộng các số này vào Silver công bố vì hai tập có URL chung.

| Ngôn ngữ | Có nhãn sau khử trùng | Tai nạn | Tỷ lệ tai nạn |
|---|---:|---:|---:|
| vi | 25.053 | 360 | 1,44% |
| en | 0 | 0 | — |
| Tổng | 25.053 | 360 | 1,44% |

## Tái lập

Sau bước `profile` của `scripts.phase2_dataset`, chạy `python -m scripts.phase2_coverage` từ thư mục dự án với `PYTHONPATH=src`. Cần bản kiểm kê đã khóa, tệp cục bộ `data_artifacts/p2dataset/uniq.parquet`, `cut.json` và hai phiên bản Silver kể trên. Phép đối chiếu chỉ đọc dữ liệu có sẵn, không phân loại lại.
