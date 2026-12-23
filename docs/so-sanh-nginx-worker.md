# So sánh: Nginx và Worker

Phần cấp số (Redis), giữ suất (Postgres) và controller giống hệt nhau. Chỉ lớp đứng trước API khác nhau.

- **Nginx:** cache trạng thái 1 giây, chuyển mọi yêu cầu khác tới API.
- **Worker:** giữ cursor trong bộ nhớ, kiểm tra vé và chặn người chưa tới lượt. Một `CursorHolder` hỏi API thay cho mọi Worker.

## Số đo ngày 2026-12-23

`make compare`: mỗi cách chạy hai lượt theo thứ tự Nginx, Worker, Worker, Nginx. Mỗi lượt 20.000 người, 3.000 suất, và ai cũng thử nhận suất một lần khi chưa tới lượt.

| | Nginx | Worker |
|---|---|---|
| Số trùng / suất cấp lố | 0 / 0 | 0 / 0 |
| Lượt nhận suất tới API | 23.000 | **3.000** |
| Lượt hỏi trạng thái tới API, trong khoảng 20 giây | 9 và 10 | 17 và 15 |
| Cursor hiện chậm hơn API, trung vị | 0,49 và 0,51 giây | **0,25 và 0,34 giây** |
| Cursor hiện chậm hơn API, lớn nhất | 1,5 giây | **0,3 và 0,4 giây** |
| Trả trạng thái | 18.800 và 21.500/giây | 17.400 và 19.900/giây |
| Độ trễ trạng thái, p50 | 1 ms | 3,9 ms |
| Lấy số | 7.000 và 9.200/giây | 5.600 và 6.600/giây |
| Độ trễ lấy số, p50 | 4,9 và 6,3 ms | 19,7 và 22,3 ms |

Cách đọc các số này:

- Mọi thứ chạy trên một máy M1 Pro cùng công cụ tạo tải. Worker chạy bằng `workerd` một luồng, còn Nginx dùng nhiều tiến trình. Vì vậy tốc độ và độ trễ chỉ để tham khảo.
- Ở mô hình thử, Worker còn đi thêm một chặng qua Nginx để tới API, nên lấy số chậm hơn.
- Lợi ích chính của Cloudflare là chạy ở nhiều nơi gần khách. Phép đo này **không** thể hiện được điều đó.

## Khác biệt khi vận hành

| | Nginx | Worker trên Cloudflare |
|---|---|---|
| Sức chịu tải hỏi lượt | theo số máy Nginx tự dựng | Cloudflare tự mở rộng (chưa đo) |
| Người bấm nhận suất liên tục | API phải trả lời từng lượt | chặn tại biên |
| Chi phí | máy chủ cố định | theo số yêu cầu, tăng theo số khách và nhịp hỏi |
| Vận hành | tự lo, không phụ thuộc bên ngoài | phụ thuộc Cloudflare, phải khóa đường vào thẳng API |

## Chọn cách nào

- **Nginx** cho hệ thống nội bộ hoặc sự kiện mà vài máy Nginx chịu được. Đơn giản hơn và chi phí cố định.
- **Worker** cho đợt mở bán công khai, đông và khó đoán, hoặc khi đã dùng Cloudflare.

Hai cách dùng chung API nên chuyển đổi không ảnh hưởng số đã phát hay suất đã giữ.
