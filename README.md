# my-wr: phòng chờ

Khách lấy số, chờ tới lượt, rồi nhận một slot. Mỗi sự kiện chọn một chế độ:

- `inventory`: N suất/vé. Xác nhận xong là mất khỏi kho; quá hạn thì về kho.
- `session`: tối đa N người bên trong cùng lúc. Rời đi hoặc quá hạn thì trả chỗ.

Redis cấp số, Postgres giữ slot. Số không trùng kể cả khi Redis failover; slot không vượt N vì mỗi slot là một dòng trong Postgres. Chi tiết: [thiết kế](docs/superpowers/specs/2026-12-22-waiting-room-design.md).

**[So sánh các cách làm và số đo mới nhất](docs/so-sanh/README.md)**: Nginx, Cloudflare CDN, Cloudflare Worker, và ba lõi: Redis + Postgres, Kafka + Redis, chỉ Redis.

## Chạy thử

Cần Docker và Go 1.26.

```sh
make up      # tạo .env, dựng toàn bộ cụm tại http://127.0.0.1:8088
make load    # đo tải và kiểm tra trùng số, cấp lố
make chaos   # giết Redis master, controller leader và một API giữa lúc bán
make test    # test tích hợp với Postgres và Redis thật
make down
```

## Giới hạn số người bên trong bằng file yml

Không cần Worker. Khai báo trong [events.yml](events.yml):

```yaml
events:
  - id: demo
    mode: session      # giới hạn số người ở bên trong cùng lúc
    capacity: 10       # hệ thống chịu được tối đa 10 người
```

- `make up` chạy hệ thống và tạo các sự kiện trong file.
- `make apply` áp dụng sau khi sửa file, không cần khởi động lại. Xóa một sự kiện khỏi file không đóng nó; hãy đặt `state: closed`.
- `make demo` giả lập: 25 người tới, 10 người vào, mỗi lượt 3 người mua xong thì đúng 3 người được vào thêm.
- `EVENTS=./file-khac.yml make demo` dùng file khác.

Khi khách mua xong, hệ thống chính gọi `POST /claims/{claim_id}/release` để nhường chỗ. Khi khách còn ở trong, gọi `POST /claims/{claim_id}/heartbeat` trước khi hết `hold_seconds`. Ai mất kết nối thì chỗ được cấp lại sau `hold_seconds` cộng 5 giây.

Giảm `capacity` xuống dưới số người đang ở trong sẽ bị từ chối; đợi bớt người rồi chạy lại `make apply`.

## Nhiều đợt bán cùng lúc

Khai báo `system` trong [events.yml](events.yml), hoặc gọi `PUT /admin/system` với `{"max_inside": 5000, "max_rate": 20}`. `0` là không giới hạn.

- **`max_inside`**: tổng `capacity` của các sự kiện `session` đang `queueing`, `open` hoặc `paused` không được vượt số này. Vượt thì việc mở bán hoặc tăng sức chứa bị từ chối (`409 system_limit`, kèm `needed`). Sự kiện vừa đóng còn tính đủ chỗ trong 10 giây, sau đó tính theo số người còn bên trong.
- **`max_rate`**: tổng số được gọi trong bất kỳ giây nào. Mỗi giây controller chia đều cho các sự kiện có người chờ; sự kiện ít người nhường phần dư cho sự kiện khác. `rate` của từng sự kiện vẫn có hiệu lực.
- **`fixed_turn: true`** cho từng sự kiện: `hold_seconds` tính từ lúc số được gọi, dù khách đã vào hay chưa. `heartbeat` bị từ chối (`409 fixed_turn`). Lỡ lượt thì nhận `claim_expired` và lấy số mới.
- `make apply` áp dụng cả file cùng lúc hoặc không áp dụng gì, nên có thể chuyển chỗ từ sự kiện này sang sự kiện khác trong một lần.

`make sales` mở ba đợt bán cùng lúc để kiểm tra các giới hạn này, khoảng 3 phút.

Cần biết trước:

- Chỗ được chia cố định. Sự kiện thừa chỗ không tự cho sự kiện khác mượn.
- `max_rate` giới hạn số người được **gọi**, không phải số người vào. Người được gọi từ trước vẫn có thể vào dồn cùng một giây.
- `max_inside` không tính sự kiện `inventory`, vì `capacity` của chúng là số vé.
- Với `fixed_turn`, đồng hồ vẫn chạy khi khách đang chờ chỗ trống sau lúc được gọi.
- Bản Kafka và bản chỉ dùng Redis không hỗ trợ các mục này.

## Bốc thăm lúc mở bán

Mặc định ai vào trước được trước, nên máy nhanh và bot có lợi. Đặt `draw: true` cho sự kiện thì mọi người vào **trước giờ mở bán** được xếp thứ tự ngẫu nhiên; ai vào sau xếp sau họ, theo thứ tự đến.

- Chỉ bật hoặc tắt được khi sự kiện còn `scheduled` (sau đó trả `409 draw_fixed`). Cho khách vào phòng chờ bằng `queueing`, rồi chuyển `open` để mở bán.
- Trước khi bốc thăm, lấy vé trả `{"ticket", "drawing": true}`, chưa có `number`. Vé này dùng được luôn sau khi bốc.
- Sau khi bốc, `/status` có `draw: {"done": true, "seed", "to"}`. Trang chờ tự tính vị trí bằng hàm `position` trong [worker/src/draw.js](worker/src/draw.js), từ số `no` nằm trong vé. **Đừng để mọi khách gọi lại `POST /tickets`** để hỏi số, vì lúc mở bán họ sẽ gọi cùng lúc.
- `seed` được tạo ngẫu nhiên lúc mở bán và chỉ ghi một lần, nên không ai biết trước. Sau đó ai cũng tính lại được thứ tự.

`make draw` so sánh có và không bốc thăm. 200 máy nhanh vào trước, 1.800 người vào sau, 200 vé:

| | Máy nhanh có vé | Người vào sau có vé |
|---|---|---|
| Không bốc thăm | 200 (100%) | 0 |
| Bốc thăm | 17 (8%) | 183 (10%) |
| Bốc thăm, Redis chính chết ngay trước giờ mở | 12 (6%) | 188 (10%) |

Cần biết trước:

- Bốc thăm xóa lợi thế về tốc độ, không chặn một người dùng nhiều tài khoản. Mỗi tài khoản vẫn là một lượt bốc.
- Bốc thăm cần Redis. Redis chết đúng lúc mở bán thì việc gọi số chờ tới khi nó hồi phục.
- Ai có số bị mất khi Redis hỏng thì không được bốc, vẫn được gọi ở cuối nhóm.
- Bản Kafka và bản chỉ dùng Redis không hỗ trợ.

## Worker (Cloudflare)

`worker/` đứng trước API và giữ một con số cho mỗi sự kiện: cursor, tức số lớn nhất đã được gọi.

```
khách ──> Worker ──> CursorHolder ──khoảng 1 lần/giây──> API ──> Redis (cursor)
            │
            └─ vé có số <= cursor ──> API ──> Postgres (giữ suất)
```

- **Hỏi lượt:** trả từ bộ nhớ của Worker. `CursorHolder` (Durable Object) gộp mọi lượt hỏi, nên API nhận khoảng một lượt mỗi giây cho mỗi sự kiện, không phụ thuộc số khách.
- **Nhận suất:** Worker kiểm tra chữ ký vé và chặn người chưa tới lượt.
- **API lỗi:** Worker giữ cursor cũ. Cursor không bao giờ lùi.
- `/admin` và `/claims/{id}/...` không đi qua Worker; hệ thống chính gọi thẳng API.

```sh
make up            # cụm phía sau
make worker        # Worker tại http://127.0.0.1:8787, không cần tài khoản Cloudflare
make worker-test   # chạy trong workerd, runtime của Cloudflare
make chaos-worker  # thử sự cố, khách đi qua Worker
```

Khi deploy thật: đặt `ORIGIN` và `TICKET_PUBLIC_KEY` (lấy bằng `waitingroom pubkey`), và chỉ cho Worker truy cập API (ví dụ Cloudflare Tunnel); nếu không, khách có thể bỏ qua Worker. Cloudflare tính phí theo số yêu cầu kể cả khi trả từ bộ nhớ, nên hãy ước tính chi phí hỏi lượt trước một đợt lớn.

Nên dùng Nginx, Cloudflare CDN hay Worker: xem [bảng so sánh](docs/so-sanh/README.md), đo lại bằng `make compare` (khoảng 5 phút, tự dựng và tắt cụm).

## Bản Kafka + Redis

`make up-kafka` chạy cùng API trên Kafka thay cho Postgres, ở `http://127.0.0.1:18090`. Bản này dùng để so sánh; `make compare-core` đo và gây sự cố trên cả ba lõi. Kết quả và lý do vẫn chọn Postgres: [bảng so sánh](docs/so-sanh/README.md#2-lõi-phát-số-và-giữ-chỗ).

## Bản chỉ dùng Redis

Cùng API, không có Postgres. Redis chạy trên 3 máy và chỉ báo thành công khi master đã ghi đĩa và một bản sao đã nhận. Bản này dùng để so sánh.

```sh
make up-redis        # http://127.0.0.1:18091
make worker-redis    # Worker đứng trước cụm này, tại http://127.0.0.1:8787
make chaos-redis     # giết Redis master và một API giữa lúc bán
make restart-redis   # khởi động lại cả cụm sau khi đổi master; cần cụm vừa dựng
make down-redis      # dữ liệu được giữ lại; xóa hẳn: docker compose -f compose.redis.yml down -v
```

- Một máy Redis chết: không mất gì, nhưng việc bán dừng vài giây tới khi bản sao lên thay.
- Hai máy chết cùng lúc có thể mất suất vừa bán; mất cả ba thì mất hết.
- Phải có ít nhất một bản sao (`WR_REDIS_WAIT_REPLICAS` từ 1 trở lên). Không chạy được trên Redis Cluster.

Số đo và lý do vẫn chọn Postgres: [bảng so sánh](docs/so-sanh/README.md#2-lõi-phát-số-và-giữ-chỗ).

## Luồng tích hợp

1. Quản trị tạo sự kiện rồi đổi `state` sang `queueing` (chỉ lấy số) hoặc `open`:

   ```sh
   curl -X POST  $URL/admin/events -H "X-API-Key: $WR_ADMIN_KEY" \
     -d '{"id":"tet-sale","mode":"inventory","capacity":1000,"rate":500,"hold_seconds":300}'
   curl -X PATCH $URL/admin/events/tet-sale -H "X-API-Key: $WR_ADMIN_KEY" -d '{"state":"open"}'
   ```

2. Khách gọi `POST /events/{id}/tickets` với `Authorization: Bearer <JWT>` và lưu `ticket`, `number`. JWT do hệ thống chính ký EdDSA, bắt buộc có `sub` và `exp`.
3. Khách hỏi `GET /events/{id}/status`. Số người phía trước là `number - serving`, trừ phần nằm trong `gaps`. Hỏi lại sau `ahead / rate / 4` giây, giới hạn từ `min_seconds` tới `max_seconds`, cộng ngẫu nhiên 20%. Dừng khi `sold_out`.
4. Khi `number <= serving`, khách gọi `POST /events/{id}/claims` với `{"ticket": "..."}` để nhận `claim_id` và `pass`.
5. Hệ thống chính kiểm tra `pass` bằng khóa công khai (EdDSA, `aud` = `wr-pass`) rồi gọi với `X-API-Key: $WR_PARTNER_KEY`:
   - `POST /claims/{id}/confirm` sau khi thanh toán (`inventory`). `409 slot_lost`: suất đã sang người khác, **phải hoàn tiền**.
   - `POST /claims/{id}/heartbeat` để gia hạn (`session`), trả pass mới.
   - `POST /claims/{id}/release` để trả sớm.

Hệ thống chính phải từ chối pass hết hạn; nếu không, số người thực tế bên trong có thể vượt N.

| Lỗi | Khách nên làm |
|---|---|
| `not_called`, `no_slot`, mọi mã 503 | thử lại sau `Retry-After` |
| `claim_expired` | lấy số mới, xếp cuối hàng |
| `sold_out`, `already_confirmed`, `not_open` | dừng |

## Cấu hình

| Biến | Mặc định | |
|---|---|---|
| `WR_DATABASE_URL` | bắt buộc | kết nối thẳng hoặc PgBouncer ở chế độ session |
| `WR_REDIS_ADDRS` | bắt buộc | cách nhau bằng dấu phẩy |
| `WR_REDIS_MASTER` | | tên master, khi dùng Sentinel |
| `WR_REDIS_CLUSTER` | `false` | `true` khi dùng Redis Cluster |
| `WR_REDIS_WAIT_REPLICAS` | 1 | đặt 0 nếu không có replica |
| `WR_SIGNING_SEED` | bắt buộc cho API | `waitingroom keygen` |
| `WR_USER_PUBLIC_KEY` | bắt buộc cho API | khóa kiểm tra JWT của khách |
| `WR_PARTNER_KEY`, `WR_ADMIN_KEY` | bắt buộc cho API | |
| `WR_DB_CONNS` | 20 | số kết nối mỗi tiến trình |
| `WR_NUMBER_BLOCK` | 3000000 | số giữ trước cho Redis |
| `WR_CLAIM_WINDOW_SECONDS` | 10 | thời gian chờ người vừa gọi |

Khi chạy thật: Postgres cần synchronous replication (nếu không, failover có thể làm mất giao dịch cuối), Redis tự vận hành phiên bản 7 trở lên cho phép `INFO` trong Lua, và không mở `/metrics` ra ngoài.

## Số đo

Đo ngày 2026-12-23 qua cổng Docker trên macOS nên thấp hơn; số mới nằm trong [bảng so sánh](docs/so-sanh/README.md).

Apple M1 Pro 8 nhân, toàn bộ cụm và công cụ tạo tải chạy chung một máy, trong lúc máy còn chạy nhiều container khác. Đây là mức sàn để so sánh, không phải giới hạn của hệ thống.

| | Đo được | Mục tiêu thiết kế |
|---|---|---|
| Lấy số | 9.800/giây, p50 5,6 ms, p99 213 ms | 50.000/giây |
| Nhận và xác nhận suất | 1.050/giây mỗi thao tác | 2.000 lượt nhận/giây |
| Status | 22.700/giây | phục vụ từ cache |

Các mục tiêu **chưa được chứng minh**: cần đo trên hạ tầng thật, với máy tạo tải riêng.

Thử sự cố: 8.000 người, 1.500 suất, giết Redis master, controller leader và một API: 0 số trùng, bán đúng 1.500.

Qua Worker giả lập, 20.000 người và 2.000 suất: bán đúng 2.000, 0 số trùng, API nhận 36 lượt hỏi trạng thái trong 45 giây. `wrangler dev` chỉ đạt khoảng 900 yêu cầu/giây nên không nói lên tốc độ của Cloudflare thật.

## Giới hạn đã biết

- Worker mới chạy giả lập trên máy, chưa deploy lên Cloudflare.
- Redis Cluster có trong code nhưng chưa được kiểm thử; Sentinel thì đã.
- Một sự kiện nằm trên một Redis shard.
- Một Redis chậm làm chậm nhịp gọi số của các sự kiện khác.
- Khóa ký JWT của khách nên dùng riêng cho phòng chờ: `aud` chưa được kiểm tra.
