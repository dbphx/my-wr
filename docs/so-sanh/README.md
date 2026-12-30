# So sánh các cách làm phòng chờ

Có hai lựa chọn độc lập với nhau:

1. **Lớp phía trước:** Nginx, Cloudflare CDN hay Cloudflare Worker.
2. **Lõi phát số và giữ chỗ:** Redis + Postgres, Kafka + Redis, hay chỉ Redis.

## Kết luận

| Tình huống | Lớp phía trước | Lõi |
|---|---|---|
| Nội bộ, ít khách | Nginx | Redis + Postgres |
| Bán thường ngày, công khai | CDN + Cache Rule | Redis + Postgres |
| Mở bán lớn, đông và khó đoán | Worker | Redis + Postgres |
| Đã vận hành sẵn Kafka và nhiều hệ thống cần đọc từng lượt | tùy lượng khách | cân nhắc Kafka + Redis |
| Muốn ít thành phần nhất, chấp nhận Redis là nơi giữ dữ liệu duy nhất | tùy lượng khách | cân nhắc chỉ Redis |

Mọi cách đều **không trùng số và không bán lố** trong tất cả các lượt đo, kể cả khi gây sự cố. Lớp phía trước chỉ giúp chịu tải; API luôn kiểm tra lại vé và số.

> Lớp phía trước đo ngày 2026-12-27, lõi đo ngày 2026-12-30, đều trên **một máy M1 Pro**, chạy chung với công cụ tạo tải và nhiều container khác. Cloudflare là **giả lập**, chưa deploy thật. Chỉ nên so tương đối giữa các cột. Mỗi ô có hai số là hai lượt đo.

## 1. Lớp phía trước

```
Nginx:   khách ──> Nginx ──> API
CDN:     khách ──> Cloudflare CDN (nhớ trạng thái 1 giây) ──> Nginx ──> API
Worker:  khách ──> Cloudflare Worker (hiểu vé, chặn sớm) ──> Nginx ──> API
```

| | Nginx | CDN | Worker |
|---|---|---|---|
| Nhớ số đang gọi | có | có, mỗi trung tâm dữ liệu nhớ riêng | có, chung một nguồn (Durable Object) |
| Chặn vé giả và người chưa tới lượt | không, API phải chặn | không, API phải chặn | **có** |
| Khi đông khách | tự thêm máy | Cloudflare lo | Cloudflare lo |
| Chi phí | máy chủ cố định | theo gói | theo số yêu cầu, tăng theo số khách và nhịp hỏi |
| Vận hành | đơn giản nhất | thêm vài quy tắc trên Cloudflare | thêm code và khóa phải quản lý |

### Số đo

20.000 người, 3.000 suất, 200 kết nối. Ai cũng thử nhận chỗ một lần khi chưa tới lượt.

| | Nginx | CDN (2 cache) | Worker, 1 tiến trình | Worker, 4 tiến trình |
|---|---|---|---|---|
| Số trùng / suất cấp lố | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| Lượt nhận chỗ tới API | 23.000 | 23.000 | **3.000** | **3.000** |
| Lượt hỏi trạng thái tới API, trong 16–21 giây | 8 và 8 | 13 và 13 | 17 và 16 | 49 và 43 |
| Trả trạng thái mỗi giây | 83.500 và 84.400 | 83.600 và 82.000 | 19.500 và 20.100 | 51.900 và 54.000 |
| Từ chối người chưa tới lượt mỗi giây | 34.100 và 33.700 | 27.500 và 26.100 | 6.900 và 8.200 | 28.900 và 27.600 |
| Lấy số mỗi giây | **21.600 và 21.500** | 18.400 và 19.000 | 8.300 và 8.400 | 11.500 và 11.900 |
| Độ trễ lấy số, p50 | 8,0 và 8,3 ms | 9,6 và 9,4 ms | 22,9 và 22,9 ms | 15,3 và 14,9 ms |
| Khách thấy số đang gọi trễ, trung vị | 0,86 và 0,83 giây | 0,83 và 0,81 giây | 0,31 và 0,86 giây | 0,18 và 0,88 giây |
| Khách thấy số đang gọi trễ, lớn nhất | 1,8 và 1,8 giây | 1,8 và 1,8 giây | 0,4 và 0,9 giây | 0,3 và 1,0 giây |

Từ 1 lên 4 tiến trình, Worker trả trạng thái nhanh hơn khoảng 2,7 lần, từ chối nhanh hơn 3,7 lần, lấy số nhanh hơn 1,4 lần. Bản 1 tiến trình đo trong một lần chạy riêng, sau các bản còn lại.

### Vì sao Nginx và CDN để 23.000 yêu cầu tới API

Bài đo có 20.000 người, mỗi người bấm nhận chỗ một lần **khi chưa tới lượt**, rồi 3.000 người mua thật.

```
Nginx, CDN:  20.000 bấm sớm + 3.000 mua thật = 23.000 tới API
Worker:      20.000 bấm sớm bị chặn, còn     =  3.000 tới API
```

Nginx và CDN không đọc được số trên vé nên phải hỏi API, và API từ chối 20.000 lượt đó. Chúng cũng không thể cache câu trả lời, vì mỗi người có vé khác nhau. Con số này không phụ thuộc cấu hình hay số tiến trình.

### Khi số tiến trình bằng nhau

Ở bảng trên, Nginx và CDN chạy một tiến trình cho mỗi nhân CPU (8), nhiều hơn Worker. Bảng này cho cả ba số tiến trình bằng nhau (`PROCS=1` và `PROCS=4`; CDN dùng một cache, phía sau vẫn là Nginx đầy đủ).

| Mỗi giây | Tiến trình | Nginx | CDN | Worker |
|---|---|---|---|---|
| Trả trạng thái | 1 | **57.900 và 56.100** | 53.300 và 56.000 | 20.200 và 20.200 |
| | 4 | 63.600 và 80.500 | **71.600 và 80.900** | 44.000 và 44.900 |
| Từ chối người chưa tới lượt | 1 | **32.900 và 34.700** | 30.600 và 30.000 | 7.900 và 8.800 |
| | 4 | **32.300 và 29.700** | 19.000 và 25.500 | 23.800 và 20.700 |
| Lấy số | 1 | **21.100 và 21.900** | 18.700 và 19.600 | 8.100 và 9.100 |
| | 4 | **21.900 và 21.100** | 7.700 và 17.000 | 8.600 và 9.100 |
| Lượt nhận chỗ tới API | 1 và 4 | 23.000 | 23.000 | **3.000** |

- Cùng số tiến trình, Nginx vẫn nhanh hơn Worker: khoảng 2,8 lần khi trả trạng thái với 1 tiến trình. Nginx là chương trình C chuyên chuyển tiếp; Worker chạy JavaScript và kiểm tra chữ ký từng vé.
- Khi từ chối, Nginx nhanh vì đẩy việc cho hai API, dùng thêm CPU của API. Worker tự làm hết.
- Lượt đo 4 tiến trình dao động nhiều (CDN lấy số 7.700 rồi 17.000), nên đừng dựa vào chênh lệch nhỏ.

| Khi tắt | Nginx | CDN | Worker |
|---|---|---|---|
| Cả hai API: còn xem được trạng thái | có | không (504) | có |
| Cả API và Nginx | không | không (504) | **có** |

### Cách đọc

- **Đáng tin nhất** là số yêu cầu tới API, vì nó do cách hoạt động quyết định chứ không do máy nhanh hay chậm.
- **Tốc độ của Worker không phải tốc độ của Cloudflare.** Ở đây nó là 1 hoặc 4 tiến trình `workerd`, mỗi tiến trình một luồng, tranh CPU với cả hệ thống. Cloudflare tự tăng số Worker, không có thiết lập này.
- Mỗi tiến trình Worker ở đây có Durable Object riêng nên API bị hỏi nhiều hơn. Trên Cloudflare, một sự kiện chỉ có một Durable Object, tức khoảng 1 lượt/giây.
- **Trung vị độ trễ hiển thị thay đổi theo từng lần chạy**, nên không dùng để chọn. Ngày 26/12 Nginx là 0,46–0,48 giây, còn Worker từ 0,05 tới 0,98 giây.
- CDN giả lập không trả bản cũ khi máy chủ lỗi. CDN thật tùy cấu hình, chưa thử.
- Chưa đo lợi ích chính của Cloudflare: chạy ở nhiều nơi gần khách.

### Cấu hình Cloudflare cho cách CDN

Chưa thử trên Cloudflare thật.

1. Cloudflare Tunnel trỏ vào Nginx, đóng cổng ra ngoài.
2. Cache Rule cho `/events/*/status`: cho phép cache, theo header của máy chủ (API gửi `max-age=1`). Mặc định Cloudflare không cache JSON.
3. Transform Rule cho cùng đường dẫn: thêm header `X-WR-Edge: 1` khi gửi về máy chủ, để Nginx không cache thêm lần nữa. Thiếu bước này, số đang gọi hiện trễ 2,4 giây (trung vị, đo ngày 26/12).

Cách chạy Worker: xem [README chính](../../README.md#worker-cloudflare).

## 2. Lõi phát số và giữ chỗ

| | Redis + Postgres | Kafka + Redis | Chỉ Redis |
|---|---|---|---|
| Số thứ tự | Redis đếm trong dải đã giữ trước ở Postgres | offset trong topic 1 partition của sự kiện | Redis đếm |
| Giữ suất | mỗi suất một dòng Postgres, có khóa | log lệnh trong Kafka, mọi API áp dụng theo cùng thứ tự | script Lua chạy trọn trong Redis |
| Bản gốc của dữ liệu | Postgres, xem được bằng SQL | Kafka, 3 bản sao | Redis, 3 máy, không có SQL |
| Báo thành công khi | Postgres đã ghi đĩa | 2 trên 3 broker đã nhận | master đã ghi đĩa và 1 bản sao đã nhận |

### Số đo

100.000 người, 10.000 suất, 500 kết nối, 2 API, đi qua Nginx.

| | Redis + Postgres | Kafka + Redis | Chỉ Redis |
|---|---|---|---|
| Số trùng / suất cấp lố | 0 / 0 | 0 / 0 | 0 / 0 |
| Lấy số mỗi giây | **30.000 và 30.900** | 18.500 và 19.200 | 16.800 và 17.100 |
| Độ trễ lấy số, p50 | **15 và 14 ms** | 24 và 23 ms | 29 và 28 ms |
| Độ trễ lấy số, p99 | **48 và 48 ms** | 69 và 63 ms | 49 và 48 ms |
| Nhận và xác nhận suất mỗi giây | 1.380 và 1.400 | 1.330 và 1.370 | 1.490 và 1.210 |
| Độ trễ nhận suất, p99 | 1,2 và 1,1 giây | **0,6 và 0,6 giây** | 1,6 và 1,9 giây |
| Bộ nhớ cả cụm | 518 và 531 MiB | 1.749 và 1.768 MiB | **294 và 335 MiB** |

Tốc độ nhận suất của ba lõi gần như nhau; chênh lệch nằm trong mức dao động giữa hai lượt đo.

### Khi có sự cố

8.000 người vào trong 35 giây, 1.500 suất, mỗi lõi hai lượt. Cả sáu lượt: 0 số trùng, bán đúng 1.500.

| | Redis + Postgres | Kafka + Redis | Chỉ Redis |
|---|---|---|---|
| Đã tắt giữa lúc bán | Redis master, controller đang gọi số, 1 API | Redis master, API đang gọi số, broker dẫn đầu log lệnh | Redis master, API đang gọi số |
| Phục hồi | cấp dải số mới, bỏ trống phần cũ | đọc lại khoảng 1.500–1.700 lượt lấy số trong 12 và 15 ms | bản sao lên thay, số đếm chạy tiếp |
| Độ trễ nhận suất, p99 | 0,3 và 0,3 giây | **0,01 và 0,03 giây** | 2,5 và 2,5 giây |
| Chưa thử tắt | Postgres (mô hình chỉ có 1 máy) | 2 broker cùng lúc | 2 Redis cùng lúc |

Với bản chỉ dùng Redis, master chết thì cả lấy số lẫn nhận suất đều dừng cho tới khi bản sao lên thay. Hai lõi kia vẫn nhận suất trong lúc đó.

### Vì sao vẫn chọn Redis + Postgres

- **Lấy số nhanh hơn** khoảng 1,6 lần so với Kafka và 1,8 lần so với chỉ Redis, đúng lúc đợt mở bán dồn tải nhất. Bản chỉ dùng Redis chậm vì mỗi lượt phải chờ ghi đĩa và chờ bản sao; bỏ hai bước đó thì mất Redis là mất vé đã bán.
- **Dữ liệu bán hàng nằm trong SQL**, dễ tra cứu và sao lưu.
- **Redis chết không làm dừng việc nhận suất.**

Bỏ Postgres được lợi rõ nhất ở bộ nhớ (ít hơn khoảng 40%) và bớt một loại phần mềm phải vận hành, nhưng không nhanh hơn.

Bản chỉ dùng Redis là để so sánh, và có các giới hạn:

- Hai máy Redis chết cùng lúc có thể mất suất vừa bán. Mất cả ba máy cùng dữ liệu thì mất hết.
- Mạng bị chia cắt có thể sinh ra hai master cùng nhận ghi. Chưa thử.
- Vai trò master phải được lưu trên đĩa. Khi thử với vai trò cố định, khởi động lại cả cụm sau khi đổi master làm mất 50 trên 50 suất vừa bán. Đã sửa; `make restart-redis` kiểm tra lại việc này.
- Dữ liệu của sự kiện cũ không tự xóa. Redis đầy (`maxmemory`, mặc định 1 GB) thì từ chối mọi lượt ghi.

Bản Kafka cũng để so sánh, chưa đủ cho vận hành thật:

- API đọc lại toàn bộ log lệnh khi khởi động, chưa có bản chụp trạng thái.
- Mọi API giữ toàn bộ suất và vé đã dùng trong bộ nhớ.
- Mọi sự kiện chung một log lệnh, mỗi sự kiện thêm một topic, chưa có dọn dẹp.
- Một người bấm hai lần cùng lúc có thể làm bỏ phí một số; số đó không cấp cho ai khác.

Độ bền ba bên không ngang nhau: Kafka không ép ghi đĩa từng lượt; Postgres ép ghi đĩa nhưng mô hình thử chỉ có 1 máy. Thêm bản sao đồng bộ sẽ làm nhận suất chậm hơn số ở trên.

## Trước khi chạy thật

1. Postgres có bản sao đồng bộ, và đã thử chuyển sang bản dự phòng.
2. Đo tải trên hạ tầng thật, máy tạo tải riêng.
3. Deploy thử lên Cloudflare thật.

## Đo lại

```sh
WORKERS=4 make compare   # lớp phía trước, khoảng 5 phút
WORKERS=1 MODES="worker worker" make compare   # chỉ Worker 1 tiến trình
PROCS=4 make compare     # cả ba cùng 4 tiến trình, khoảng 3 phút
make compare-core        # ba lõi, kèm gây sự cố, khoảng 9 phút
```

Các lệnh tự dựng cụm và tắt cụm sau khi xong. Đừng chạy cùng lúc, chúng sẽ tranh CPU của nhau.
