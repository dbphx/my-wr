# Thiết kế Waiting Room

Trạng thái: đã duyệt ngày 2026-12-23, đã triển khai. Các mục ghi **(đề xuất)** là lựa chọn của người thiết kế, chưa phải yêu cầu của chủ dự án.

## 1. Mục đích

Phòng chờ đứng trước hệ thống chính trong các đợt dồn tải: khách lấy số, chờ tới lượt, được cấp quyền vào. Yêu cầu của chủ dự án: cấp phát đúng số, bền vững, scale được, chịu tải; hỗ trợ cả hai chế độ dưới đây. Giả định **(đề xuất)**: dùng cho flash sale hoặc bán vé.

Mỗi sự kiện chọn một chế độ:

| | `inventory` (A) | `session` (B) |
|---|---|---|
| Một slot là | một suất/vé | một chỗ trong hệ thống chính |
| Khi tới lượt | giữ một suất, có hạn | chiếm một chỗ, có hạn |
| Kết thúc tốt | xác nhận: suất mất vĩnh viễn khỏi kho | rời đi: chỗ được trả lại |
| Quá hạn | suất về kho | chỗ được trả lại |
| Gia hạn | không | có, bằng heartbeat |

## 2. Cam kết

1. **Không trùng số thứ tự** trong một sự kiện, kể cả khi Redis failover. Số có thể hở.
2. **Không cấp lố**: số slot đang giữ cộng đã xác nhận không bao giờ vượt N, ở cả hai chế độ.
3. **Mỗi người tối đa một slot** đang giữ hoặc đã xác nhận trong một sự kiện.
4. **Thứ tự gọi** theo số tăng dần. Trong nhóm đã được gọi, ai nhận trước được trước.
5. Gửi lại cùng một yêu cầu không tạo thêm số hay slot. Ngoại lệ: nếu Redis failover làm mất bản ghi vừa tạo, user không còn giữ vé có thể nhận số mới; không bao giờ nhận thêm slot.

Cam kết 2 và 3 chỉ dựa vào Postgres, không phụ thuộc Redis. Điều kiện: Postgres dùng synchronous replication khi chạy HA; nếu dùng async, failover Postgres có thể mất các giao dịch cuối.

**Không làm:** thanh toán, chống bot chuyên sâu, bốc thăm ngẫu nhiên, một người nhiều suất, chọn ghế cụ thể, chạy đa vùng, giao diện quản trị.

**Coi là thất bại:** cấp lố dù chỉ một suất; người chờ làm sập Postgres; Redis chết làm mất chỗ của người đang giữ vé.

## 3. Phương án

- **Redis + Postgres (chọn).** Redis cấp số rất nhanh, Postgres giữ sự thật về slot. Đánh đổi: phải xử lý việc Redis mất ghi khi failover (mục 5).
- **Kafka + Postgres.** Log bền và có thứ tự trong partition, nhưng cấp số trả lời ngay, tra vị trí và hết hạn vẫn cần kho trạng thái riêng. Thêm một cụm phải vận hành. Phù hợp hơn khi nhiều hệ thống cần tiêu thụ sự kiện; có thể thêm sau qua outbox.
- **Chỉ Postgres.** Ít thành phần nhất, nhưng đợt dồn lấy số sẽ tranh tài nguyên với việc cấp slot.

Chủ dự án nêu Redis + Postgres hoặc Kafka. Redis + Postgres được đề xuất và đã duyệt cùng tài liệu này.

## 4. Kiến trúc

```
Client --- CDN/Nginx (cache status 1s) --- API Go (stateless, N bản)
                                            |            |
                                  lấy số: Redis      nhận slot: Postgres
                                            |            |
                                          Controller (1 leader, dự phòng)
Hệ thống chính --- confirm / heartbeat / release (server-to-server) --- API
```

- **API**: Go, không giữ trạng thái **(đề xuất)**.
- **Controller**: gọi số, giữ trước mốc số, phục hồi Redis. Leader bằng Postgres advisory lock.
- **Redis**: chỉ giữ hàng đợi đang chạy. **Postgres**: cấu hình, mốc số, số đang gọi, claim, slot.

## 5. Lấy số

Trạng thái Redis theo sự kiện, cùng hash tag `{event}`: `seq`, `ceiling`, `owner` (cặp `run_id` + `master_replid`), hash `users` (user -> số).

API gom các yêu cầu lấy số thành lô (tối đa 500 yêu cầu hoặc 2 ms) và gọi một Lua script:

1. `run_id` hoặc `master_replid` của Redis hiện tại khác `owner` -> từ chối, báo cần phục hồi.
2. User đã có số -> trả số cũ.
3. `seq` chạm `ceiling` -> báo cần thêm mốc.
4. Còn lại: tăng `seq`, lưu user, trả số.

Script đọc hai giá trị này bằng `INFO` ngay bên trong; chi phí chia đều cho cả lô. `run_id` đổi khi khởi động lại, `master_replid` đổi mỗi lần nâng cấp replica. Cần cả hai: chỉ dùng `run_id` thì master cũ quay lại làm replica rồi được nâng cấp lần nữa có thể cấp trùng số.

**Kiểm chứng đầu tiên, trước khi xây phần khác**: Redis được chọn cho phép `INFO` trong Lua, đủ nhanh, và hai giá trị đổi đúng như trên. Nếu không đạt, dùng phương án lui: API gom lô và lấy dải số bằng một `UPDATE` trong Postgres.

Sau mỗi lô, API dùng `WAIT 1` (tối đa 100 ms) để ít nhất một replica nhận dữ liệu trước khi trả vé. Quá thời gian vẫn trả vé và tăng metric cảnh báo. `WAIT` chỉ thu hẹp khả năng mất bản ghi; việc không trùng số dựa vào mốc số.

**Mốc số.** Mọi số đã cấp đều nhỏ hơn hoặc bằng `ceiling` đã ghi trong Postgres. Controller ghi Postgres trước, Redis sau; mỗi lần thêm lượng đủ cho 60 giây ở tải đỉnh (mặc định 3 triệu số), khi còn dưới 50%. Do đó Postgres chết vẫn lấy số được khoảng 30 đến 60 giây ở tải đỉnh. Cập nhật có điều kiện theo `epoch`.

**Phục hồi.** Redis mới (replica được nâng cấp hoặc khởi động lại) không khớp `owner` nên không cấp số cho tới khi controller, trong một transaction, tăng `epoch`, lấy `ceiling` cũ làm điểm bắt đầu và đặt `ceiling` mới; sau đó ghi vào Redis. Master cũ nếu còn sống chỉ cấp được số dưới mốc cũ và không xin thêm được, nên không thể trùng.

Trong lúc phục hồi, lấy số trả 503 kèm `Retry-After`. Vé là token có chữ ký chứa sự kiện, user và số, nên vé đã phát vẫn hợp lệ dù Redis mất dữ liệu. Người mất bản ghi mà lấy số lại có thể có hai vé, nhưng cam kết 3 vẫn chặn slot thứ hai.

## 6. Chờ và gọi số

`GET /events/{id}/status` trả `serving`, `state`, `sold_out`, `poll_after`: giống nhau cho mọi người, cache 1 giây ở CDN/Nginx và trong API. Client so số của mình với `serving`; càng xa lượt, hỏi càng thưa (2 đến 30 giây, có jitter).

Mỗi giây, controller tăng `serving` thêm:

`min(tốc độ cấu hình, slot trống / tỉ lệ nhận - số vừa gọi chưa nhận)`

- *Slot trống* gồm cả slot giữ đã quá hạn và dùng lại được.
- *Số vừa gọi chưa nhận* tính trong cửa sổ cấu hình được, mặc định 10 giây.
- *Tỉ lệ nhận* đo từ các cửa sổ gần nhất. Nếu cả cửa sổ không ai nhận, lượng gọi tăng gấp đôi, tối đa bằng tốc độ cấu hình. Nhờ vậy nhiều người bỏ hàng không làm hàng đợi đứng lại.

Con số này không vượt số lớn nhất đã cấp. `serving` ghi Postgres trước rồi mới công bố, nên không lùi. Khoảng số có thể hở do phục hồi được nhảy qua một lần khi gọi tới đó; người thật sự giữ vé trong khoảng này được gọi cùng lúc, `WAIT` giữ nhóm này nhỏ. `status` kèm danh sách khoảng hở để client hiển thị đúng số người phía trước. Gọi dư không gây cấp lố vì giới hạn cứng nằm ở bước nhận slot.

### Worker ở biên (bổ sung 2026-12-23)

Controller ghi `serving` vào Postgres rồi chép sang Redis làm cursor; API đọc cursor từ Redis và lấy giá trị lớn hơn giữa nó và bản Postgres. Worker trả cursor từ bộ nhớ trong 1 giây và chặn vé chưa tới lượt. Một Durable Object gộp các lượt hỏi để API nhận khoảng một lượt mỗi giây cho mỗi sự kiện. Object này không giữ dữ liệu gốc nên khởi động lại ở đâu cũng được. Worker chỉ giảm tải; giới hạn cứng vẫn ở Postgres.

## 7. Nhận slot

Bảng chính:

- `events`: mode, state, tốc độ, thời hạn giữ, serving, ceiling, epoch.
- `slots`: đúng N hàng mỗi sự kiện; `free | held | confirmed`, user, claim, `expires_at`. Unique `(event_id, user_id)` với hàng held/confirmed.
- `claims`: khóa chính `(event_id, ticket_no)`; user, kết quả. Mỗi số dùng được một lần.

Khi số của client <= `serving`, client gọi nhận slot. Một transaction Postgres:

1. Vé đã có claim -> trả kết quả cũ.
2. Trả slot quá hạn của chính user này, nếu có.
3. Lấy một slot trống hoặc held đã quá hạn trên 5 giây bằng `FOR UPDATE SKIP LOCKED`; đánh dấu held.
4. Ghi claim, commit, trả pass có chữ ký Ed25519 để hệ thống chính tự kiểm tra.

Không lấy được slot thì không ghi claim: trả "thử lại" nếu còn suất đang giữ, "hết suất" nếu mọi suất đã xác nhận. N là số hàng vật lý nên không có bộ đếm để sai lệch. Slot quá hạn dùng lại được sau 5 giây, không phụ thuộc tiến trình dọn dẹp.

**Pass và thời hạn.** Pass hết hạn đúng lúc slot hết hạn. Heartbeat thành công trả pass mới; bị từ chối hoặc không nhận được pass mới thì hệ thống chính phải chặn user khi pass cũ hết hạn. Slot chỉ được giao cho người khác sau `expires_at` + 5 giây để bù lệch đồng hồ. Nếu hệ thống chính bỏ qua hạn của pass, cam kết 2 không còn đúng với số người thực tế bên trong.

**Quá hạn:** user phải lấy số mới, xếp cuối hàng. API chỉ thay số trong Redis khi Postgres cho thấy claim cũ đã hết hiệu lực.

**Xác nhận** (`inventory`): hệ thống chính gọi sau khi thanh toán, gọi lại nhiều lần vẫn an toàn. Nếu đã quá hạn nhưng slot chưa sang người khác thì vẫn chấp nhận; nếu đã sang người khác, trả 409 và hệ thống chính phải hoàn tiền.

**Tăng/giảm N:** thêm hàng hoặc xóa hàng trống. Giảm xuống dưới số slot đang dùng bị từ chối, kèm mức thấp nhất cho phép.

### Trạng thái sự kiện (đề xuất)

| Trạng thái | Lấy số | Gọi số, nhận slot | Confirm, heartbeat, release |
|---|---|---|---|
| `scheduled` | không | không | không |
| `queueing` (trước giờ mở) | có | không | không |
| `open` | có | có | có |
| `paused` | có | không | có, thời hạn vẫn chạy |
| `closed` | không | không | có, cho slot đang giữ |

## 8. API

| Endpoint | Người gọi |
|---|---|
| `POST /events/{id}/tickets` | client: lấy số |
| `GET /events/{id}/status` | client: xem số đang gọi |
| `POST /events/{id}/claims` | client: nhận slot |
| `POST /claims/{id}/confirm` | hệ thống chính, `inventory` |
| `POST /claims/{id}/heartbeat` | hệ thống chính, `session` |
| `POST /claims/{id}/release` | hệ thống chính |
| `POST /admin/events`, `PATCH /admin/events/{id}` | quản trị: tạo, mở, tạm dừng, đổi N và tốc độ |

Danh tính user **(đã chốt)**: user đăng nhập trước, hệ thống chính ký JWT; phòng chờ không tự quản lý tài khoản. Đăng nhập vì vậy nằm trước phòng chờ và phải chịu được đợt dồn, hoặc user đăng nhập sớm. Hệ thống chính và quản trị dùng API key riêng.

## 9. Khi có sự cố

| Sự cố | Hệ quả |
|---|---|
| Một API chết | instance khác phục vụ, client thử lại |
| Redis chết | tạm dừng lấy số mới; người đã có vé vẫn nhận slot |
| Postgres chết | tạm dừng nhận slot; xác nhận và heartbeat cũng dừng; lấy số tiếp tục tới khi hết mốc |
| Controller chết | instance dự phòng tiếp quản; số đang gọi đứng yên trong lúc chờ |

## 10. Mục tiêu tải và kiểm thử

Mục tiêu ban đầu **(đề xuất)**, phải đo mới được công bố: 1 triệu người chờ mỗi sự kiện, 50.000 lượt lấy số/giây, 2.000 lượt nhận slot/giây. Một sự kiện nằm trên một Redis shard; nhiều sự kiện scale ngang bằng Redis Cluster.

Kiểm thử bắt buộc, chạy với Redis và Postgres thật:

- 10.000 người tranh 100 suất: đúng 100 người nhận.
- Một user gửi nhiều yêu cầu song song: một số, một slot.
- Hạ Redis master giữa đợt lấy số, và failover hai lần khi controller đang tắt: không số nào trùng.
- 1.000 người liên tiếp bỏ hàng: người kế tiếp vẫn được gọi trong khoảng 2 phút với tốc độ từ 100 số/giây.
- Hạ API/controller giữa chừng: không cấp lố, không kẹt suất.
- Xác nhận đua với quá hạn: một slot không bao giờ thuộc hai người.
- Load test cho lấy số, status và nhận slot.

Metric: độ dài hàng, `serving`, slot theo trạng thái, độ trễ, mốc còn lại, số lần phục hồi.

## 11. Phạm vi triển khai (đề xuất)

Redis và Postgres tự vận hành. Bàn giao gồm mã nguồn, Dockerfile, Docker Compose có Redis Sentinel để thử failover và kịch bản load test. Không gồm manifest Kubernetes hay hạ tầng production.

## 12. Để người triển khai quyết định

Thư viện Go, tên package, schema chi tiết và index, định dạng lỗi, cấu hình Docker Compose cho môi trường local.
