# my-wr: phòng chờ

Khách lấy số, chờ tới lượt, rồi nhận một slot. Mỗi sự kiện chọn một chế độ:

- `inventory`: N suất/vé. Xác nhận xong là mất khỏi kho; quá hạn thì về kho.
- `session`: tối đa N người bên trong cùng lúc. Rời đi hoặc quá hạn thì trả chỗ.

Redis cấp số, Postgres giữ slot. Số không trùng kể cả khi Redis failover; slot không vượt N vì mỗi slot là một dòng trong Postgres. Chi tiết: [thiết kế](docs/superpowers/specs/2026-12-22-waiting-room-design.md).

## Chạy thử

Cần Docker và Go 1.26.

```sh
make up      # tạo .env, dựng toàn bộ cụm tại http://127.0.0.1:8088
make load    # đo tải và kiểm tra trùng số, cấp lố
make chaos   # giết Redis master, controller leader và một API giữa lúc bán
make test    # test tích hợp với Postgres và Redis thật
make down
```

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

Apple M1 Pro 8 nhân, toàn bộ cụm và công cụ tạo tải chạy chung một máy, trong lúc máy còn chạy nhiều container khác. Đây là mức sàn để so sánh, không phải giới hạn của hệ thống.

| | Đo được | Mục tiêu thiết kế |
|---|---|---|
| Lấy số | 9.800/giây, p50 5,6 ms, p99 213 ms | 50.000/giây |
| Nhận và xác nhận suất | 1.050/giây mỗi thao tác | 2.000 lượt nhận/giây |
| Status | 22.700/giây | phục vụ từ cache |

Các mục tiêu **chưa được chứng minh**: cần đo trên hạ tầng thật, với máy tạo tải riêng.

Thử sự cố: 8.000 người, 1.500 suất, giết Redis master, controller leader và một API: 0 số trùng, bán đúng 1.500.

## Giới hạn đã biết

- Redis Cluster có trong code nhưng chưa được kiểm thử; Sentinel thì đã.
- Một sự kiện nằm trên một Redis shard.
- Một Redis chậm làm chậm nhịp gọi số của các sự kiện khác.
- Khóa ký JWT của khách nên dùng riêng cho phòng chờ: `aud` chưa được kiểm tra.
