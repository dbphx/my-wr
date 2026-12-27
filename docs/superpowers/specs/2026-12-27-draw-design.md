# Bốc thăm lúc mở bán

**Mục đích:** vào phòng chờ sớm vài mili giây không còn là lợi thế.

## Quyết định

| Việc | Cách chọn | Vì sao không chọn cách khác |
|---|---|---|
| Đổi thứ tự | Tính vị trí từ số gốc bằng một hoán vị (Feistel, lặp tới khi nằm trong khoảng) | Trộn danh sách trong Redis thì phải ghi lại từng người, đúng lúc tải cao nhất |
| Seed | Controller tạo lúc mở bán, ghi một lần vào Postgres | Tạo trước thì người vận hành có thể biết trước |
| Mốc M | Số cuối Redis đã phát, đọc ngay trước khi bốc | Số trong Postgres chậm tới một giây, sẽ bỏ sót người vừa vào |
| Báo vị trí | Công bố seed và M trong `/status` đã cache | Phát lại vé thì mọi khách gọi API cùng lúc |

## Điều luôn đúng

- Hai số khác nhau có hai vị trí khác nhau. Postgres chỉ biết vị trí, nên các bảo đảm cũ không đổi.
- Chưa bốc thì chưa ai được gọi.
- `issued` được ghi cùng lúc với M, nên khoảng số bị mất sau này luôn nằm trên M và không làm ai đổi chỗ.
- Số trong `gaps` giữ nguyên vị trí, để controller vẫn bỏ qua cả khoảng như trước.
- Go và JavaScript phải cho cùng kết quả: cả hai bộ test đọc `internal/store/testdata/draw.json`. Đổi thuật toán khi đang có sự kiện mở sẽ làm khách đổi chỗ.
