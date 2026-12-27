# So sánh lõi: Redis + Postgres và Kafka + Redis

Hai bản dùng chung lớp HTTP, Nginx, vé ký, cách gọi số và công cụ đo. Chỉ nơi phát số và giữ suất khác nhau.

| | Redis + Postgres (`waitingroom api`) | Kafka + Redis (`waitingroom kafka`) |
|---|---|---|
| Số thứ tự | Redis đếm trong dải đã giữ trước ở Postgres | offset trong topic 1 partition của sự kiện |
| Một người một số | Redis | Redis, dựng lại từ Kafka khi mất |
| Giữ suất | mỗi suất một dòng Postgres, có khóa | log lệnh trong Kafka, mọi API áp dụng theo cùng thứ tự |
| Bản gốc của dữ liệu | Postgres | Kafka, 3 bản sao, `acks=all`, `min.insync.replicas=2` |

## Số đo ngày 2026-12-24

`make compare-core`: 100.000 người, 10.000 suất, 500 kết nối, 2 API. Mỗi bản đo hai lượt, theo thứ tự Postgres, Kafka, Kafka, Postgres. Mỗi lúc chỉ một bản chạy.

| | Redis + Postgres | Kafka + Redis |
|---|---|---|
| Số trùng / suất cấp lố | 0 / 0 | 0 / 0 |
| Lấy số | **23.100 và 22.000/giây** | 13.100 và 13.900/giây |
| Độ trễ lấy số, p50 | **18 và 18 ms** | 33 và 31 ms |
| Độ trễ lấy số, p99 | **79 và 78 ms** | 130 và 116 ms |
| Nhận và xác nhận suất | 1.100 và 650/giây | **1.390 và 1.350/giây** |
| Độ trễ nhận suất, p99 | 2,9 và 7,9 giây | **1,7 và 1,2 giây** |
| Bộ nhớ cả cụm sau khi đo | **530 và 530 MiB** | 1.580 và 1.730 MiB |

Tốc độ nhận suất còn bị giới hạn bởi nhịp gọi số (5.000/giây, mỗi giây một lần) và nhịp hỏi của công cụ đo, nên không phải mức tối đa của lõi nào.

## Khi có sự cố

8.000 người vào trong 35 giây, 1.500 suất. Mỗi bản chạy hai lượt, tất cả đều đạt: 0 số trùng, đúng 1.500 suất.

| | Redis + Postgres | Kafka + Redis |
|---|---|---|
| Đã tắt | Redis master, controller đang gọi số, 1 API | Redis master, API đang gọi số, broker dẫn đầu log lệnh |
| Phục hồi | cấp dải số mới, bỏ trống phần cũ | đọc lại khoảng 1.650 lượt lấy số trong 32 và 90 ms |
| Chưa thử tắt | Postgres (chỉ có 1 máy trong mô hình) | 2 broker cùng lúc |

## Cách đọc các số này

- Mọi thứ chạy trên một máy M1 Pro dùng chung với chương trình khác. Chỉ nên so tương đối.
- Độ bền không ngang nhau. Kafka chờ ít nhất 2 trên 3 bản sao nhưng không ép ghi đĩa từng lượt. Postgres ép ghi đĩa nhưng mô hình thử chỉ có 1 máy; thêm bản sao đồng bộ sẽ làm nhận suất chậm hơn số ở trên.
- Công cụ tạo tải chạy trong mạng Docker. Chạy từ macOS qua cổng chuyển tiếp với 500 kết nối làm cả hai bản cùng bị khựng, nên số lấy số ở đây cao hơn trong README và không so trực tiếp được.
- Chưa đo Redis không có Postgres lẫn Kafka. Phương án đó có thể phát trùng số khi Redis chuyển máy trước khi kịp sao chép.

## Giới hạn của bản Kafka

Đây là bản để so sánh, chưa đủ cho vận hành thật:

- API đọc lại toàn bộ log lệnh khi khởi động, chưa có bản chụp trạng thái. Log càng dài thì khởi động càng lâu.
- Mọi API giữ toàn bộ suất và vé đã dùng trong bộ nhớ.
- Mọi sự kiện chung một log lệnh 1 partition, và mỗi sự kiện thêm một topic. Chưa có dọn dẹp sự kiện cũ.
- Một người bấm hai lần cùng lúc có thể làm bỏ phí một số. Số đó không được cấp cho ai khác.
- Khi Redis mới, chưa ai lấy được số cho đến khi đọc lại xong. Chưa đo với hàng trăm nghìn lượt.

## Chọn cách nào

**Giữ Redis + Postgres.** Lấy số nhanh hơn khoảng 1,7 lần, đúng lúc đợt mở bán dồn tải nhất, tốn khoảng một phần ba bộ nhớ, và dữ liệu xem được bằng SQL.

**Chọn Kafka + Redis** khi đã vận hành sẵn Kafka và nhiều hệ thống khác cần đọc từng lượt lấy số hay mua suất, hoặc khi nhận suất mới là chỗ nghẽn.

Worker ở biên dùng được với cả hai vì API giống nhau.
