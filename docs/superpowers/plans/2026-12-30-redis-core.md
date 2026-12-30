# Redis Core Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Thêm lõi thứ ba chỉ dùng Redis, cùng API với hai lõi đang có, và đo cả ba.

**Architecture:** Package `internal/redisroom` có kiểu `Room` cài đặt `httpapi.Store` và `httpapi.Queue`, như `internal/kafkaroom`. Mọi thay đổi là một script Lua chạy cùng `WAIT` trên một kết nối. Hai API tranh một khóa trong Redis để gọi số.

**Tech Stack:** Go 1.26, go-redis/v9, Redis 7.4, Docker Compose. Không thêm thư viện.

**Spec:** `docs/superpowers/specs/2026-12-30-redis-core-design.md`

## Global Constraints

- `appendonly yes`, `appendfsync always`, `maxmemory-policy noeviction`, `repl-diskless-sync-delay 0` trên cả ba Redis.
- `WAIT 1 500` sau **mọi** script có ghi; thiếu bản sao thì trả `queue.ErrRecovering` và tăng `metrics.ReplicationLag`.
- Script nào cũng `INCR` khóa `touch` trước khi làm việc khác.
- Suất quá hạn nghỉ thêm 5 giây. Giờ lấy từ `redis.call('TIME')`, tính bằng mili giây.
- Quy tắc nhận, xác nhận, gia hạn, trả và đổi `capacity` giống hệt `internal/kafkaroom/machine.go`; dùng lại các lỗi của `internal/store`.
- `FixedTurn` hoặc `Draw` bằng true: trả lỗi bọc `store.ErrWrongMode`.
- Không sửa `worker/src`, `internal/store`, `internal/kafkaroom`.
- Test dùng Redis thật; thiếu cấu hình thì fail.
- Bài đo các lõi chạy lần lượt, không song song: chúng tranh CPU nên số đo sẽ sai.

## Review Focus

- Bản sao mất kết nối lúc đang nhận suất: khách nhận 503, gửi lại nhận đúng suất cũ, không mất thêm suất (Task 2).
- Một người bấm nhận hai lần trên hai API: một suất (Task 2).
- Xác nhận đua với việc thu hồi suất quá hạn: chỉ một bên thắng, bên thua nhận `ErrExpired` (Task 2).
- `claim_id` lạ hoặc sai dạng từ hệ thống chính: `ErrNotFound`, không phải 503 (Task 2).
- Redis trống sau sự cố: lấy số trả `ErrNotFound`, không phát lại từ số 1 (Task 1).

## Dữ liệu trong Redis

`wr:r:events` là SET các id. Các khóa còn lại có tiền tố `wr:{<event>}:r:`

| Khóa | Kiểu | Nội dung |
|---|---|---|
| `event` | HASH | `mode state capacity rate hold serving seq free closed_at` |
| `users` | HASH | user → số |
| `owner` | HASH | user → claim đang giữ suất |
| `tickets` | HASH | số → claim |
| `claims` | HASH | claim → `state:expires_ms:user` (user ở cuối vì có thể chứa `:`) |
| `held` | ZSET | claim đang giữ, điểm là `expires_ms` |
| `recent` | ZSET | claim, điểm là lúc nhận |
| `touch` | số | tăng ở mỗi script |

`claim_id` có dạng `<event>.<uuid>` để tìm được sự kiện mà không cần khóa phụ (`event` không bao giờ chứa dấu chấm). Bất biến: `free` + số `held` + số đã xác nhận = `capacity`.

---

### Task 1: Sự kiện và phát số

**Files:**
- Create: `internal/redisroom/room.go`, `common.lua`, `event.lua`, `join.lua` (cùng thư mục)
- Modify: `compose.test.yml` (thêm `redis-d` là bản sao của `redis-c`, cổng `127.0.0.1:56382`), `Makefile` (`TEST_REDIS_D`)
- Test: `internal/redisroom/room_test.go`

**Interfaces:**
- Consumes: `queue.NewBatcher`, `store.NewEvent`, `store.Patch`, `store.CanMove`, `testenv.Must`, `testenv.EventID`
- Produces:
  - `type Config struct { Replicas int; Window time.Duration }`
  - `func New(rdb redis.UniversalClient, cfg Config) *Room`; `Room` nhúng `*queue.Batcher` nên có sẵn `Join` và `Close`
  - `CreateEvent`, `UpdateEvent`, `Snapshot`, `Cursor` theo chữ ký trong `httpapi`
  - `func (r *Room) run(ctx context.Context, script, event string, args ...any) (*redis.Cmd, error)`: một pipeline gồm `EVAL` (`common.lua` + script) và `WAIT`
  - `common.lua`: các hàm `now`, `drop(claim, state)`, `abandoned()`

- [ ] **Step 1: Viết test (fail)**
  - `TestNumbersAreUniqueAndStable`: 3.000 người vào qua hai `Room`; các số đúng là 1..3000, vào lại giữ số cũ.
  - `TestRejoinGetsNewNumber`: `Join(user, replace=first)` trả số lớn hơn; gọi lại với `first` trả đúng số thứ hai.
  - `TestEmptyRedisIssuesNothing`: xóa các khóa của sự kiện; `Join` trả `store.ErrNotFound`.
  - `TestUpdateEvent`: `closed` → `open` trả `ErrBadTransition`; tạo trùng id trả `ErrExists`; `Draw: true` trả `ErrWrongMode`.
- [ ] **Step 2:** `go test ./internal/redisroom` → FAIL vì chưa có package.
- [ ] **Step 3: Cài đặt.** Tạo sự kiện ghi `SADD` và `HSET` trong cùng script. `Snapshot` bỏ sự kiện đóng quá 24 giờ. Lỗi chứa `READONLY`, `MASTERDOWN`, `LOADING` đổi thành `queue.ErrRecovering`.
- [ ] **Step 4:** `make test-up && go test -race ./internal/redisroom` → PASS.
- [ ] **Step 5: Commit** `no-issue feat(redis): issue numbers without postgres`

### Task 2: Giữ suất

**Files:**
- Create: `internal/redisroom/claim.lua`, `internal/redisroom/change.lua`
- Modify: `internal/redisroom/room.go`, `internal/redisroom/event.lua`
- Test: `internal/redisroom/claim_test.go`

**Interfaces:**
- Consumes: `Room.run`, `common.lua`
- Produces: `Claim`, `Confirm`, `Heartbeat`, `Release`, `TicketSpent` theo chữ ký trong `httpapi.Store`; `func (r *Room) supply(ctx context.Context, event string) (free, claims int, err error)`

- [ ] **Step 1: Viết test (fail)**
  - `TestNeverOversells`: 400 người, 50 suất, mỗi người nhận hai lần qua hai `Room`; đúng 50 claim khác nhau được xác nhận, `SoldOut` là true.
  - `TestConfirmRacesReclaim`: `hold` 1 giây, 1 suất, lặp 20 sự kiện song song; sau 6 giây A xác nhận cùng lúc B nhận. Đúng một bên thành công. A thua thì nhận `ErrExpired`, B thua thì nhận `ErrSoldOut`.
  - `TestUnreplicatedClaimIsNotReported`: cho `redis-d` chạy `REPLICAOF NO ONE`; `Claim` trả `queue.ErrRecovering` cả hai lần. Nối lại bản sao; `Claim` trả một claim và `free` chỉ giảm 1. Dùng `t.Cleanup` để nối lại.
  - `TestRepeatedAnswersStillWrite`: nhận lại cùng vé, xác nhận lại cùng claim; `touch` tăng sau mỗi lần.
  - `TestSessionHeartbeatAndRelease`: gia hạn làm `ExpiresAt` lớn hơn; trả chỗ thì `free` tăng; trả lần hai vẫn thành công; gia hạn sau khi trả là `ErrExpired`.
  - `TestUnknownClaims`: `""`, `"x"`, `"a.b.c"`, `<event>.<uuid lạ>` đều trả `ErrNotFound`.
  - `TestShrinkCapacity`: 10 suất, 4 đang giữ; giảm còn 3 trả `CapacityError{Min: 4}`, giảm còn 4 thành công.
- [ ] **Step 2:** `go test ./internal/redisroom` → FAIL.
- [ ] **Step 3: Cài đặt** theo thứ tự kiểm tra trong `machine.claim`, `machine.change` và `machine.patch`.
- [ ] **Step 4:** `go test -race ./internal/redisroom` → PASS.
- [ ] **Step 5: Commit** `no-issue feat(redis): hold slots in redis`

### Task 3: Gọi số và lệnh chạy

**Files:**
- Create: `internal/redisroom/run.go`
- Modify: `cmd/waitingroom/main.go` (lệnh `redis`), `internal/config/config.go`
- Test: `internal/redisroom/run_test.go`, `internal/config/config_test.go`

**Interfaces:**
- Consumes: `supply`, `controller.NewPacer`, `controller.Advance`
- Produces: `func (r *Room) Tick(ctx context.Context) error`, `func (r *Room) Run(ctx context.Context)`, lệnh `waitingroom redis`

- [ ] **Step 1: Viết test (fail)**
  - `TestOnlyOneRoomCallsNumbers`: 10 suất, 30 người; `Tick` trên cả hai `Room`: một bên dẫn đầu, `Cursor` là 10 ở cả hai.
  - `TestServingNeverMovesBack`: ghi `serving` 5 rồi 3, `Cursor` vẫn là 5.
  - `TestLoadRedis`: không có `WR_DATABASE_URL` vẫn hợp lệ; `WR_REDIS_WAIT_REPLICAS=0` hoặc `WR_REDIS_CLUSTER=true` báo lỗi.
- [ ] **Step 2:** `go test ./internal/redisroom ./internal/config` → FAIL.
- [ ] **Step 3: Cài đặt.** Khóa `wr:r:leader`, hạn 5 giây, nhịp 1 giây, mỗi nhịp tối đa 3 giây. Redis lỗi thì bỏ qua nhịp đó. Lệnh `redis` dùng `PoolSize` 256 và `MaxClaims` 200, vì `WAIT` giữ kết nối trong lúc chờ.
- [ ] **Step 4:** chạy lại lệnh ở Step 2 với `-race` → PASS; `go vet ./...` sạch.
- [ ] **Step 5: Commit** `no-issue feat(redis): run the api on redis alone`

### Task 4: Dựng cụm và gây sự cố

**Files:**
- Create: `compose.redis.yml` (tên `my-wr-redis`, mạng `10.213.9.0/24`, cổng `127.0.0.1:18091`), `scripts/chaos-redis.sh`
- Modify: `Makefile` (`up-redis`, `down-redis`, `chaos-redis`, `worker-redis`), `scripts/worker.sh` (biến `ORIGIN`, mặc định `http://127.0.0.1:8088`)

- [ ] **Step 1:** Viết `compose.redis.yml` theo `compose.kafka.yml`, bỏ Kafka, thêm `redis-3`, dùng cấu hình Redis trong Global Constraints.
- [ ] **Step 2:** Viết `chaos-redis.sh` theo `chaos-kafka.sh`: 8.000 người, 1.500 suất; giết Redis master ở giây 10, API đang gọi số ở giây 18, bật lại ở giây 26. Nhận `WRLOAD_ARGS` như `chaos.sh`. Cuối bài đọc từ Redis: `free`, số `held`, số đã xác nhận; tổng phải bằng `capacity`.
- [ ] **Step 3:** `make up-redis && make chaos-redis` → 0 số trùng, bán đúng 1.500, tổng đúng 1.500.
- [ ] **Step 4:** Chạy `make worker-redis`, rồi chạy lại bài gây sự cố qua `http://127.0.0.1:8787` → kết quả như Step 3.
- [ ] **Step 5:** `make down-redis`, tắt Worker. **Commit** `no-issue feat(redis): add the stack and break it`

### Task 5: Đo và ghi kết quả

**Files:**
- Modify: `scripts/compare-core.sh`, `docs/so-sanh/README.md`, `README.md`

- [ ] **Step 1:** Thêm `redis()` vào `compare-core.sh`; thứ tự `pg; kafka; redis; redis; kafka; pg`.
- [ ] **Step 2:** Chạy `make compare-core` trong nền, không chạy việc nặng nào khác. Lưu toàn bộ kết quả vào thư mục scratchpad.
- [ ] **Step 3:** Thêm cột "Chỉ Redis" vào mục 2 của bảng so sánh, thay cả ba cột bằng số của lượt chạy này. Ghi rõ độ bền khác nhau giữa ba lõi và các giới hạn trong spec. Sửa kết luận nếu số đo không còn ủng hộ nó.
- [ ] **Step 4:** README chính: mục "Bản chỉ dùng Redis" gồm lệnh chạy, ba giới hạn đầu và đường dẫn tới bảng so sánh.
- [ ] **Step 5:** Chạy song song `make test` và `make worker-test` → PASS. **Commit** `no-issue docs(compare): add the redis only core`
