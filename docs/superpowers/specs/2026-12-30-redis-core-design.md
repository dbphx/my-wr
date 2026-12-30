# Lõi chỉ dùng Redis

Trạng thái: đã duyệt ngày 2026-12-30, đã triển khai. Kết quả: [bảng so sánh](../../so-sanh/README.md#2-lõi-phát-số-và-giữ-chỗ).

**Mục đích:** xem bỏ Postgres thì được gì, mất gì. Đây là bản để so sánh; Redis + Postgres vẫn là bản chính.

```
khách ──> Worker (giữ nguyên) ──> Nginx ──> 2 API Go ──> Redis: 1 master, 2 bản sao, 3 Sentinel
```

## Phương án

| | Được | Mất |
|---|---|---|
| **A. Worker → API Go → Redis (chọn)** | chỉ thay Postgres nên so sánh công bằng; dùng lại API, bài đo, bài gây sự cố | vẫn phải chạy API Go |
| B. Worker → Redis, bỏ API Go | ít thành phần nhất | viết lại bằng JS phần ký vé, gọi số, quản trị; khóa ký nằm trên Cloudflare; số đo lẫn khác biệt JS và Go |

## Điều luôn đúng

1. Không trùng số, không cấp quá `capacity`, kể cả khi **một** máy Redis chết.
2. Chỉ báo thành công khi master đã ghi đĩa (`appendfsync always`) và ít nhất một bản sao đã nhận (`WAIT 1`, tối đa 500 ms). Không đủ thì trả `503 recovering`; khách gửi lại là an toàn.
3. Mỗi thao tác là một script Lua, theo giờ của Redis. Suất quá hạn chỉ giao cho người khác sau thêm 5 giây.
4. Mọi script đều ghi một lần, kể cả khi chỉ trả lại kết quả cũ. `WAIT` chỉ tính lượt ghi của chính kết nối đó: đã thử, một kết nối chỉ đọc nhận "đã có bản sao" cho dữ liệu chưa hề được chép.
5. Redis đầy bộ nhớ thì từ chối ghi (`noeviction`, `maxmemory` 1 GB). Khóa không có hạn và không tự bị xóa.
6. Redis trống thì sự kiện không tồn tại (404), không đếm lại từ 1.
7. Redis và Sentinel lưu vai trò master trên đĩa. Nếu khởi động lại với vai trò cố định, master cũ sẽ xóa những gì bán sau khi nó chết (đã tái hiện: 50 suất còn 0).

## Ba máy Redis thay vì hai

Bản đầu ghi "master + bản sao". Thử nghiệm: cụm 2 máy mất một máy thì `WAIT 1` luôn trả 0, tức là ngừng bán tới khi máy kia sống lại. Với 3 máy, giết master rồi chuyển sang bản sao thì ghi được ngay và số đếm không mất (2000 → 2001).

Số đo sơ bộ: khoảng 2,9 ms mỗi lượt ghi kèm `WAIT`, đo tuần tự.

## Không làm

`draw`, `fixed_turn`, giới hạn chung `system` (giống bản Kafka); Redis Cluster; dọn dữ liệu của sự kiện cũ; sửa code Worker.

## Giới hạn

- Mất cả ba máy cùng dữ liệu thì mất hết. Hai máy chết cùng lúc có thể mất suất vừa bán.
- Mạng bị chia cắt có thể làm hai master cùng nhận ghi nếu Sentinel không đặt cùng máy với Redis. Chưa thử.
- Không dùng lại `id` của sự kiện đã mất dữ liệu: vé cũ còn chữ ký hợp lệ.
- Sentinel chọn bản sao theo thông tin cập nhật mỗi giây. Nếu nó chọn bản chưa nhận lượt ghi cuối thì lượt đó mất; chưa gặp khi thử.
- Đồng hồ các máy Redis phải lệch nhau dưới 5 giây, nếu không suất có thể bị thu hồi sớm sau khi đổi master.
- Số đang gọi được đọc thẳng từ master, nên sau khi đổi master có thể hiện sớm hơn thực tế trong chốc lát. Nhận suất vẫn được kiểm tra lại.
- Mất bản sao lâu hơn `hold_seconds`: khách chỉ thấy 503, sau đó vé có thể đã hết hạn và phải lấy số mới.
- Tra cứu chỉ qua lệnh Redis, không có SQL.

## Coi là đạt

`make compare-core` đo cả ba lõi, gồm giết Redis master giữa lúc bán. Kết quả ghi đúng như đo được, kể cả khi có trùng số hay cấp lố.
