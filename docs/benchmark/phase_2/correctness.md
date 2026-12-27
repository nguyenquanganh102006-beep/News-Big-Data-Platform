# Kiểm tra tính tương đương của Batch A2

Mỗi tải cần hai lượt B0 cùng trạng thái đầu vào, cùng đầu ra và đều vượt kiểm tra nội bộ. Một cặp chỉ được đưa vào biểu đồ khi cả hai lượt đều khớp B0. Bảng CSV vẫn giữ các giá trị đo được của lượt bị loại và để trống trung bình nếu cặp chưa đạt.

Kiểm tra sau khi đóng cơ sở dữ liệu bao gồm checkpoint, fingerprint, nhãn lọc, trường trích xuất, trạng thái trùng và khóa bài gốc, tập bài của từng vụ, bài chờ duyệt, thương vong và bằng chứng ghép vụ. Khóa so sánh sự kiện là danh sách khóa bài đã sắp xếp. SHA-256 tổng hợp các mã băm từng nhóm theo quy tắc Phase 0.2. Phép kiểm này đo sự nhất quán với B0, chưa xác nhận độ chính xác của tin so với thực tế.

## Normal

- SHA-256 trạng thái sau Streaming `370baaedc7ce89a3d74e62259ac0ae956f5fd6b05bb373ff845c07313ed3cfdf`
- SHA-256 đầu ra B0 `0a2ebdb7d76d6081e5b2465088b6a06bbbb0c438eb1e0f70a4726a19c9186a5d`
- Silver có 16887 bài. Sau loại bản trùng, số bài từng nhãn là 257 accident, 7734 not_accident, 8843 uncertain.
- Trong 257 bài Gold, 127 bài thuộc 125 vụ và 130 bài chờ duyệt.

| Nhóm dữ liệu B0 | Số dòng | SHA-256 |
|---|---:|---|
| articles | 257 | `22217d376b7b3c9e8fa386777022906f867901d92b33e0b15dbf37397b124803` |
| assignments | 127 | `ff6ac07021c90d357706abcbe20e3cfeb057c00e487f6535ad14594843739e7f` |
| dedup | 16887 | `6ef7b003425024d06069a845d144b7de3725f7f8a6bc40b4e5e257be89c11b33` |
| events | 125 | `d01dd40ad75a998d8263023e01fded3ae11cf32f69d701cd62322d57a1d66520` |
| extraction | 16887 | `28bff9b336f8819f96fc41d41201ab08845a3671d61b3d02d998cb5f1824347e` |
| filtering | 16887 | `40ed6643d347a4b9bd0c4e2e7b03518ef1a44cd84d59090ce60e8fd2fd9d2d39` |
| journal | 16887 | `3c7d1696636395729b01acb5d35afb9881986ac706bc4fa4f36d123874a9ad5e` |
| membership | 125 | `027a4888227346e3cf15250e9071f4166df849055cf9c42892d339de129f2a8b` |
| pending_reviews | 130 | `631a7a9c5a266b500ae7c91a43149f8999bc06ed25ee6b1afe1fb1485645ba93` |
| reviews | 130 | `cd1d1b01966b666b70ea2de00663a42a5724ef4fc6b3384ef592a6c7a9c755e8` |
| revisions | 1 | `f669e5b19531aefb2aaf08f33b0eefa70187fb6dbe1124831c8ca923c23dfd3e` |
| silver | 16887 | `3fcdaa413897529a65848d6211ff2be401613fdc03741b2d57acf8b98ce68616` |

| Cấu hình | Lượt 1 | Lượt 2 | Đủ điều kiện |
|---|---|---|---|
| B0 | ok | ok | Có |
| B1 | ok | ok | Có |
| B2 | ok | ok | Có |
| B3 | ok | ok | Có |

## Stress

- SHA-256 trạng thái sau Streaming `553e79c70ae82d181a2d6110945617874b83e337a93c88926ce48f95c3a8af95`
- SHA-256 đầu ra B0 `e1cb643d44e1b2c772345266196ec758022f4a9d6d1c64074eee33f5d7d026eb`
- Silver có 17386 bài. Sau loại bản trùng, số bài từng nhãn là 277 accident, 8205 not_accident, 8849 uncertain.
- Trong 277 bài Gold, 135 bài thuộc 133 vụ và 142 bài chờ duyệt.

| Nhóm dữ liệu B0 | Số dòng | SHA-256 |
|---|---:|---|
| articles | 277 | `29ab1a0faea1b48ef9f04c6f6fb96090ad4be4e1b24b29b09ac0c5f89a1a60b5` |
| assignments | 135 | `56cbbb4c616a81bedbd63a5ec92b04fbf374ab00fe523b90d4caaa9e1b2d6a08` |
| dedup | 17386 | `92a2b5dcc8382611c3a0bd838e7ce5958c88a861d6b351de8bfd612cc529d6b0` |
| events | 133 | `cba83f396c68fdd9e6e2f5537d65c2b624e4036e8e5f35df0984d5bcaf806eb0` |
| extraction | 17386 | `76fafe886652eb7c53a086b2e64fd014d71933286c6e0c5b7d512f851f27e787` |
| filtering | 17386 | `4c450e541fa55cf1d2a502a66a141bb85915868ed99305d3a986127a47d7146f` |
| journal | 17386 | `e8e5d9e73e16fe7d1d04644dc85a88edb2f1e14b2050a76f9425a06705cb4b55` |
| membership | 133 | `5083841674d76eb8c8f2ca68ccae43880bc600dff982b9d4264bb307cebefa57` |
| pending_reviews | 142 | `d5eae955e5c187c22dd9c5c8ee58e9abee2c62586d67cb57490e1cd46dc19ca8` |
| reviews | 142 | `0be7a4c7e5eefc7b2b446d5c2b8b843274a71cfb7303407045101cf0e599a013` |
| revisions | 1 | `1a4cc7e401093b5ff66456832d462c869ef16e75099c5e4c023b287df0ba9e3d` |
| silver | 17386 | `15554e886018cb05927e37745174aa46a4cbd122a73327b1b0015c9c5d70dc95` |

| Cấu hình | Lượt 1 | Lượt 2 | Đủ điều kiện |
|---|---|---|---|
| B0 | ok | ok | Có |
| B1 | ok | ok | Có |
| B2 | ok | ok | Có |
| B3 | ok | ok | Có |

Các mã gồm `ok` (khớp B0), `missing` (thiếu lượt), `failed` (lỗi thực thi), `invalid` (thiếu bằng chứng hoặc kiểm tra nội bộ thất bại), `no_baseline` (thiếu mốc), `different_input` (khác trạng thái) và `different_output` (khác kết quả).
