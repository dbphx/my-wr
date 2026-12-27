# Giới hạn chung và lượt cố định

**Mục đích:** nhiều đợt bán mở cùng lúc không làm hệ thống mua vé quá tải, và mỗi khách có một lượt với thời gian rõ ràng.

## Quyết định

| Việc | Cách chọn | Vì sao không chọn cách khác |
|---|---|---|
| Tổng số người | Kiểm tra tổng `capacity` khi cấu hình đổi, khóa bằng dòng `system_limits` | Đếm chung ở mỗi lần nhận chỗ thì mọi lượt phải tranh một dòng |
| Tổng tốc độ | Controller lập kế hoạch cho mọi sự kiện, rồi chia `max_rate` theo nhu cầu | Chia cố định thì lãng phí khi có sự kiện vắng |
| Giờ bắt đầu lượt | Bảng `calls`, một dòng mỗi lần gọi, ghi cùng lệnh với `serving` | Một dòng cho mỗi số thì tốn hơn nhiều |

## Điều luôn đúng

- Tổng người bên trong các sự kiện `session` không vượt `max_inside`. Số dòng `slots` là sức chứa của từng sự kiện, còn tổng sức chứa được kiểm tra trong cùng giao dịch với thay đổi.
- Hai lần gọi số cách nhau ít nhất một giây, kể cả khi đổi controller. Vì vậy không giây nào gọi quá `max_rate`.
- Thứ tự khóa: `system_limits` trước, dòng sự kiện sau.

## Chưa làm

Bốc thăm trước giờ bán, vào thẳng khi còn chỗ, captcha, trả chỗ qua Kafka.
