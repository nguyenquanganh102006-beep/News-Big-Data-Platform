# Tính tương đương của Batch A2 · phiên bản 2

Mỗi lượt được kiểm tra sau khi đóng Journal, Silver và Canonical Gold. Hai lượt B0 phải có cùng SHA-256 trạng thái đầu vào và cùng kết quả đã chuẩn hóa. Các công nghệ còn lại phải khớp cả hai, gồm checkpoint, nhãn lọc, trích xuất, liên kết trùng, thành viên từng sự kiện, bài chờ duyệt, thương vong và bằng chứng ghép vụ. Khóa sự kiện được thay bằng danh sách khóa bài đã sắp xếp. Đây là kiểm tra tính nhất quán với B0.

Bảng dưới giữ từng lượt đã hoàn thành dù lượt cùng cặp thất bại. CSV còn giữ số đo dở dang từ JSON của lượt lỗi. Chỉ tính trung bình, chênh lệch tuyệt đối và vẽ biểu đồ khi có hai lượt đạt. Ô trống hoặc dấu — biểu thị thiếu dữ liệu.

## Normal

- SHA-256 trạng thái sau Streaming `370baaedc7ce89a3d74e62259ac0ae956f5fd6b05bb373ff845c07313ed3cfdf`
- SHA-256 đầu ra chuẩn `0a2ebdb7d76d6081e5b2465088b6a06bbbb0c438eb1e0f70a4726a19c9186a5d`
- B0 có 16887 bài Silver, 257 bài Gold, 127 bài thuộc 125 vụ, 130 bài chờ duyệt.

| Dữ liệu B0 | Số dòng | SHA-256 |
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

| Lượt | Trạng thái | Dòng khử trùng | Batch (s) | Bài mới/s | Đỉnh GiB | SHA-256 đầu ra (12 ký tự đầu) |
|---|---|---:|---:|---:|---:|---|
| B0 · 1 | ok | 12287 | 71,35 | 44,09 | 1,83 | `0a2ebdb7d76d` |
| B0 · 2 | ok | 12287 | 61,09 | 51,50 | 1,67 | `0a2ebdb7d76d` |
| B1 · 1 | ok | 12287 | 65,87 | 47,76 | 2,96 | `0a2ebdb7d76d` |
| B1 · 2 | ok | 12287 | 61,60 | 51,07 | 3,00 | `0a2ebdb7d76d` |
| B2 · 1 | ok | 12287 | 94,53 | 33,28 | 3,59 | `0a2ebdb7d76d` |
| B2 · 2 | ok | 12287 | 81,03 | 38,82 | 3,53 | `0a2ebdb7d76d` |
| B3 · 1 | ok | 12287 | 67,38 | 46,69 | 1,82 | `0a2ebdb7d76d` |
| B3 · 2 | ok | 12287 | 73,82 | 42,62 | 1,84 | `0a2ebdb7d76d` |

## Backlog Stress

- SHA-256 trạng thái sau Streaming `553e79c70ae82d181a2d6110945617874b83e337a93c88926ce48f95c3a8af95`
- SHA-256 đầu ra chuẩn `e1cb643d44e1b2c772345266196ec758022f4a9d6d1c64074eee33f5d7d026eb`
- B0 có 17386 bài Silver, 277 bài Gold, 135 bài thuộc 133 vụ, 142 bài chờ duyệt.

| Dữ liệu B0 | Số dòng | SHA-256 |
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

| Lượt | Trạng thái | Dòng khử trùng | Batch (s) | Bài mới/s | Đỉnh GiB | SHA-256 đầu ra (12 ký tự đầu) |
|---|---|---:|---:|---:|---:|---|
| B0 · 1 | ok | 9538 | 50,55 | 100,88 | 1,53 | `e1cb643d44e1` |
| B0 · 2 | ok | 9538 | 49,27 | 103,50 | 1,57 | `e1cb643d44e1` |
| B1 · 1 | ok | 9538 | 50,48 | 101,01 | 2,48 | `e1cb643d44e1` |
| B1 · 2 | ok | 9538 | 50,78 | 100,41 | 2,63 | `e1cb643d44e1` |
| B2 · 1 | ok | 9538 | 69,00 | 73,90 | 3,26 | `e1cb643d44e1` |
| B2 · 2 | ok | 9538 | 64,06 | 79,59 | 3,15 | `e1cb643d44e1` |
| B3 · 1 | ok | 9538 | 62,29 | 81,86 | 1,50 | `e1cb643d44e1` |
| B3 · 2 | ok | 9538 | 54,61 | 93,37 | 1,61 | `e1cb643d44e1` |

## High Load

- SHA-256 trạng thái sau Streaming `fec046ea6b4a8c92c89db850115ded6d2d1e009fec4eec97345f75812655f667`
- SHA-256 đầu ra chuẩn `4837237e4695ea72e85b6711337c8810637e712895fe7d603b4cce53b874c2ed`
- B0 có 27051 bài Silver, 343 bài Gold, 147 bài thuộc 124 vụ, 196 bài chờ duyệt.

| Dữ liệu B0 | Số dòng | SHA-256 |
|---|---:|---|
| articles | 343 | `fe089944fd955fff90d3f664c19bf3f8951e37824c3d81c3ba721531d7e9666e` |
| assignments | 147 | `3338be95199bb792554a2bdc5bec8af09e17a234e54c94f71fa45874304e7a18` |
| dedup | 27051 | `6c575edc6fdc2887e5e5f1e1a9709a2d0fc4c161d20bf8240c71512dd423ea8a` |
| events | 124 | `a910ec121256af19036e315888e10da1de06ff8524b1a18f52dacf23e141f6a5` |
| extraction | 27051 | `5ae1d912eab8b01a0bb6e30946505ee6da0150d93fc0a17d86cfed0cf37bd6f4` |
| filtering | 27051 | `bd8b7b9c593b8e55c4c67c6111614c1a10c8b2383297a8b8fff42cf93616f7d2` |
| journal | 27051 | `292ad5abc9e0791ebe912ccf17049e80da22251916b5ab9c9269d81a242347ce` |
| membership | 124 | `f846eeb528d0283e36fe10ae15c6bfe4cb7e2a19389726c20616852cb9143cf2` |
| pending_reviews | 196 | `b9609b4cfff8a5fe723c3b2cdc4181ce848d4f7e495c8965a9b0e8497d58138b` |
| reviews | 196 | `88bbdb575417685b8a23c2fa9eb85c29bcb393ea33d15f44e945849a3f012f39` |
| revisions | 1 | `3cf2393d68c3570888a6d0b173524b653aebd9434ffbfdebf644f1c7bf310ae2` |
| silver | 27051 | `ccb5d9e1b0005f4198bb948437ac20b9d89b8d800870fac1b5683f42f1f6e8d8` |

| Lượt | Trạng thái | Dòng khử trùng | Batch (s) | Bài mới/s | Đỉnh GiB | SHA-256 đầu ra (12 ký tự đầu) |
|---|---|---:|---:|---:|---:|---|
| B0 · 1 | ok | 22662 | 162,13 | 46,84 | 4,27 | `4837237e4695` |
| B0 · 2 | ok | 22662 | 118,77 | 63,94 | 4,73 | `4837237e4695` |
| B1 · 1 | oom | — | — | — | 4,67 | `—` |
| B1 · 2 | oom | — | — | — | 4,88 | `—` |
| B2 · 1 | oom | — | — | — | 4,73 | `—` |
| B2 · 2 | oom | — | — | — | 4,92 | `—` |
| B3 · 1 | ok | 22662 | 211,97 | 35,83 | 4,71 | `4837237e4695` |
| B3 · 2 | ok | 22662 | 127,68 | 59,47 | 4,57 | `4837237e4695` |

## Extreme Load

- SHA-256 trạng thái sau Streaming `60d1cfe2db327b4de4560094f19c55c0db374188bedcf93dcba001b39435b0d2`
- SHA-256 đầu ra chuẩn `e3de28109735461b253b0d831444a7cb3a237d856917fb179b507d4593e3fdd3`
- B0 có 88744 bài Silver, 873 bài Gold, 263 bài thuộc 255 vụ, 610 bài chờ duyệt.

| Dữ liệu B0 | Số dòng | SHA-256 |
|---|---:|---|
| articles | 873 | `f4645c31078778b8c654c2014a88c54e396a34d67b872a5d8182e2381b0ef4e2` |
| assignments | 263 | `77ab11089114073d8a1d6cf8d5e2886f685afa937febe2540f8ecad6e5811f5c` |
| dedup | 88744 | `6373c7c3a845dc96a10039fdbfcd4d0500eb04a999e6de090fed607d5f5ceb4d` |
| events | 255 | `a80435e0c78b6b3b9eea4629949c89785224d4407efd6f06efa61430b7525bdb` |
| extraction | 88744 | `1f26eeff16f5a02747879b5e933b9a203b8749805b787733bb2a20a87cc8b29e` |
| filtering | 88744 | `5c01b27c437a05a4afe6cab665d3025ed5059b63850c88a939303097618f4684` |
| journal | 88744 | `d62e6a90e964d6ca379aa34e1feb6aaeada5de25bb00a7b04a4bebb520a4847a` |
| membership | 255 | `9cfcea9379ad93acc52ecc313484075f09e23dca7454c6add3963c2bb3a118be` |
| pending_reviews | 610 | `fe176b2fd18c0841b4ea6f94902ed56f4ea51798b26abfef916df1befe1d9a54` |
| reviews | 610 | `dfe77767caaf14ffbb1fc6bd7361dadb7baa292ac391377f804ed19235b61d95` |
| revisions | 1 | `b162e63b616c111931962faea8637c9a7fd1b31ca30d7129df41372b65856e9c` |
| silver | 88744 | `6fe3237f27b6f6ad41d40107d419ac043b65505f784a1f1ee38576d4eae2576e` |

| Lượt | Trạng thái | Dòng khử trùng | Batch (s) | Bài mới/s | Đỉnh GiB | SHA-256 đầu ra (12 ký tự đầu) |
|---|---|---:|---:|---:|---:|---|
| B0 · 1 | ok | 62015 | 197,85 | 37,83 | 3,92 | `e3de28109735` |
| B0 · 2 | ok | 62015 | 194,05 | 38,57 | 4,16 | `e3de28109735` |
| B1 · 1 | oom | — | — | — | 4,90 | `—` |
| B1 · 2 | oom | — | — | — | 4,88 | `—` |
| B2 · 1 | oom | — | — | — | 4,98 | `—` |
| B2 · 2 | ok | 62015 | 217,53 | 34,41 | 4,93 | `e3de28109735` |
| B3 · 1 | ok | 62015 | 200,51 | 37,33 | 4,26 | `e3de28109735` |
| B3 · 2 | ok | 62015 | 203,56 | 36,77 | 4,09 | `e3de28109735` |

## Các cặp đủ điều kiện so sánh

| Cấu hình | Normal | Backlog Stress | High Load | Extreme Load | Đạt cả bốn |
|---|---|---|---|---|---|
| B0 | Có | Có | Có | Có | Có |
| B1 | Có | Có | Không | Không | Không |
| B2 | Có | Có | Không | Không | Không |
| B3 | Có | Có | Có | Có | Có |

Mã `ok` là khớp B0. `missing` là chưa có lượt, `failed` là lỗi thực thi, `timeout` là quá thời gian, `oom` là có bằng chứng lỗi bộ nhớ. `exit_137` chỉ ghi nhận tiến trình bị dừng, chưa đủ để quy cho thiếu RAM. `invalid` là kiểm tra nội bộ thất bại, `incomplete` là số đo chưa đầy đủ, `no_baseline` là chưa có mốc. `different_input`, `different_output` và `different_volume` lần lượt chỉ khác trạng thái, kết quả và khối lượng.
