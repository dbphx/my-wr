# So sánh: Nginx, Cloudflare CDN và Cloudflare Worker

Phần cấp số (Redis), giữ suất (Postgres) và controller giống hệt nhau. Chỉ lớp đứng trước API khác nhau.

- **Nginx:** cache trạng thái 1 giây, chuyển mọi yêu cầu khác tới API.
- **CDN + Cache Rule:** Cloudflare cache trạng thái 1 giây ở từng trung tâm dữ liệu, phần còn lại đi qua Nginx.
- **Worker:** giữ cursor trong bộ nhớ, kiểm tra vé và chặn người chưa tới lượt. Một `CursorHolder` hỏi API thay cho mọi Worker.

## Số đo ngày 2026-12-26

`make compare`, mỗi cách hai lượt. Mỗi lượt 20.000 người, 3.000 suất, và ai cũng thử nhận suất một lần khi chưa tới lượt. Cloudflare ở đây là **giả lập trên máy**: CDN là hai Nginx cache riêng (`deploy/cdn.conf`), Worker chạy trong `workerd`, runtime mã nguồn mở của Cloudflare.

| | Nginx | CDN | Worker |
|---|---|---|---|
| Số trùng / suất cấp lố | 0 / 0 | 0 / 0 | 0 / 0 |
| Lượt nhận suất tới API | 23.000 | 23.000 | **3.000** |
| Lượt hỏi trạng thái tới API, trong 17–22 giây | 8 và 8 | 12 và 12 | 17 và 16 |
| Số đang gọi hiện chậm hơn API, trung vị | 0,46 và 0,48 giây | 0,74 và 0,76 giây | 0,05–0,98 giây, tùy lượt |
| Số đang gọi hiện chậm hơn API, lớn nhất | 1,4 và 1,5 giây | 1,7 và 4,1 giây | **0,3–1,1 giây** |
| Trả trạng thái | 73.700 và 70.900/giây | 68.500 và 76.300/giây | 18.100 và 19.000/giây |
| Lấy số | 19.600 và 22.200/giây | 16.800 và 19.300/giây | 6.000 và 6.400/giây |
| Độ trễ lấy số, p50 | 8,4 và 7,6 ms | 9,9 và 8,4 ms | 29,6 và 24,1 ms |
| Tắt cả hai API: còn xem được trạng thái | có | không (504) | có |
| Tắt cả API và Nginx | không | không (504) | có |

Cách đọc các số này:

- Mọi thứ, kể cả công cụ tạo tải, chạy chung một máy M1 Pro. Worker chỉ là **một** tiến trình `workerd` một luồng, còn Nginx dùng nhiều tiến trình. Tốc độ của Worker ở đây không phải tốc độ của Cloudflare.
- Không có độ trễ mạng giữa khách, Cloudflare và máy chủ. Lợi ích chính của Cloudflare là ở nhiều nơi gần khách, phép đo này **không** thể hiện được.
- Độ trễ của Worker đo thêm 10 lượt ngắn (5 lượt một tiến trình, 5 lượt bốn tiến trình). Trong một lượt nó gần như cố định, nhưng giữa các lượt thì khác nhau, có lẽ do nhịp hỏi của `CursorHolder` lệch với nhịp gọi số của controller. Không thể nói Worker nhanh hơn Nginx về trung vị; chỉ mức lớn nhất là thấp hơn.
- CDN được đo trong một lần chạy riêng, ngay sau lần chạy của Nginx và Worker.
- CDN giả lập không trả bản cũ khi máy chủ lỗi. Cloudflare thật có làm vậy hay không tùy cấu hình, chưa thử.
- Số đo cũ hơn (2026-12-23) đi qua cổng Docker trên macOS nên thấp hơn; không so trực tiếp với bảng này.

### Tăng số tiến trình Worker

`WORKERS=4 MODES="worker worker" make compare`, hai lượt:

| | 1 tiến trình | 4 tiến trình |
|---|---|---|
| Trả trạng thái | 18.100 và 19.000/giây | **46.100 và 43.800/giây** |
| Từ chối người chưa tới lượt | 7.900 và 7.600/giây | **21.200 và 29.600/giây** |
| Lấy số | 6.000 và 6.400/giây | 8.900 và 10.300/giây |
| Lượt hỏi trạng thái tới API, trong 21–22 giây | 17 và 16 | 46 và 45 |
| Lượt nhận suất tới API | 3.000 | 3.000 |

Ở đây mỗi tiến trình có `CursorHolder` riêng nên API bị hỏi nhiều hơn. Trên Cloudflare, mọi Worker dùng chung một `CursorHolder` cho mỗi sự kiện và Cloudflare tự tăng số Worker, không có thiết lập số tiến trình.

### CDN phải bỏ qua cache của Nginx

Lần đo đầu để hai lớp cache chồng nhau: số đang gọi hiện chậm **2,4 giây** (trung vị, cả hai lượt), lớn nhất 3,5 giây. Khi bản nhớ hết hạn, Nginx trả ngay bản cũ rồi mới đi hỏi API, và CDN giữ bản cũ đó thêm một giây nữa. Gửi header `X-WR-Edge: 1` để Nginx không cache thì còn khoảng 0,75 giây. Đổi lại, mỗi trung tâm dữ liệu có khách sẽ hỏi API khoảng một lượt mỗi giây cho mỗi sự kiện.

## Cấu hình Cloudflare cho cách CDN

Chưa thử trên Cloudflare thật.

1. Cloudflare Tunnel trỏ vào Nginx, đóng cổng ra ngoài.
2. Cache Rule cho `/events/*/status`: cho phép cache, theo header của máy chủ (API gửi `max-age=1`). Mặc định Cloudflare không cache JSON.
3. Transform Rule cho cùng đường dẫn: thêm header `X-WR-Edge: 1` khi gửi về máy chủ.

## Khác biệt khi vận hành

| | Nginx | Worker trên Cloudflare |
|---|---|---|
| Sức chịu tải hỏi lượt | theo số máy Nginx tự dựng | Cloudflare tự mở rộng (chưa đo) |
| Người bấm nhận suất liên tục | API phải trả lời từng lượt | chặn tại biên |
| Chi phí | máy chủ cố định | theo số yêu cầu, tăng theo số khách và nhịp hỏi |
| Vận hành | tự lo, không phụ thuộc bên ngoài | phụ thuộc Cloudflare, phải khóa đường vào thẳng API |

## Chọn cách nào

- **Nginx** cho hệ thống nội bộ hoặc sự kiện mà vài máy Nginx chịu được. Đơn giản nhất và chi phí cố định.
- **CDN + Cache Rule** khi cần Cloudflare gánh lượt hỏi trạng thái mà không muốn vận hành Worker. Người chưa tới lượt vẫn gọi được tới API.
- **Worker** cho đợt mở bán công khai, đông và khó đoán: chặn người chưa tới lượt từ ngoài và vẫn trả trạng thái khi máy chủ lỗi.

Cả ba dùng chung API nên chuyển đổi không ảnh hưởng số đã phát hay suất đã giữ.
