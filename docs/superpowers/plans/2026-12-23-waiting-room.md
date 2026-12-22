# Waiting Room Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Dịch vụ phòng chờ cấp số không trùng và cấp slot không vượt N, ở hai chế độ `inventory` và `session`.

**Architecture:** API Go stateless gom lô lấy số qua Lua trên Redis; Postgres giữ slot, claim, `serving` và mốc số. Một controller leader gọi số, nới mốc và phục hồi Redis.

**Tech Stack:** Go 1.26, pgx/v5, go-redis/v9, golang-jwt/v5, Prometheus client, Postgres 16, Redis 7.4, Docker Compose, Nginx.

**Spec:** `docs/superpowers/specs/2026-12-22-waiting-room-design.md`

## Global Constraints

- Mọi số đã cấp <= `ceiling` đã commit trong Postgres; ghi Postgres trước, Redis sau.
- Script `install` của một `epoch` chạy tối đa một lần: client Redis tắt tự retry; lỗi thì dùng `epoch` mới.
- Lô tối đa 500 yêu cầu hoặc 2 ms; `WAIT 1` tối đa 100 ms.
- Mốc mặc định 3.000.000 số, nới khi còn dưới 50%.
- Slot quá hạn chỉ giao cho người khác sau `expires_at` + 5 giây. Cửa sổ chưa nhận mặc định 10 giây.
- Pass hết hạn đúng lúc slot hết hạn. Lấy số bắt buộc có JWT user (EdDSA) do hệ thống chính ký.
- Test tích hợp chạy với Redis và Postgres thật; thiếu cấu hình thì fail, không skip âm thầm.

## Review Focus

- Install đến muộn từ controller cũ: bị từ chối, không kéo `seq` lùi (Task 3).
- Hai vé của cùng user nhận song song: một slot (Task 2).
- Confirm đua với việc thu hồi slot quá hạn: chỉ một bên thắng (Task 2).
- User hết hạn lấy số lại: nhận số mới; user còn slot: giữ số cũ (Task 5).
- Event không tồn tại hoặc ID lạ bị gọi dồn dập: 404, không dội vào Postgres (Task 5).

## Kết quả thử nghiệm Redis 7.4

`INFO` chạy được trong Lua (khoảng 34.000 EVAL/giây chưa gom lô). `run_id` giữ nguyên khi master cũ được nâng cấp lại, `master_replid` đổi. `master_replid` còn đổi khi replica đầu tiên gắn vào: gây một lần phục hồi thừa, chỉ tạo khoảng hở.

---

### Task 1: Token

**Files:** `internal/token/token.go`, `internal/token/token_test.go`

**Interfaces - Produces:**
- `New(signKey ed25519.PrivateKey, userKey ed25519.PublicKey) *Service`
- `(*Service) SignTicket(event, user string, no int64) (string, error)`; `ParseTicket(raw string) (Ticket, error)`; `Ticket{Event, User string; No int64}`
- `(*Service) SignPass(event, user, claimID string, exp time.Time) (string, error)`; `VerifyUser(raw string) (string, error)`

- [x] Test: ticket đi vòng đúng; sửa chữ ký bị từ chối; pass không dùng được như ticket; JWT user thiếu `exp`, hết hạn, `sub` rỗng hoặc dài hơn 128 byte bị từ chối.
- [x] Cài đặt; `go test ./internal/token` PASS; commit.

### Task 2: Store Postgres

**Files:** `internal/store/{store,events,claims}.go`, `internal/store/schema.sql`, `internal/store/store_test.go`, `compose.test.yml`, `Makefile`

**Interfaces - Produces:**
- `Open(ctx, url string, maxConns int32) (*Store, error)`; `Migrate(ctx) error`
- `CreateEvent(ctx, NewEvent) error`; `GetEvent(ctx, id) (Event, error)`; `UpdateEvent(ctx, id, Patch) (Event, error)`; `ActiveEvents(ctx) ([]Event, error)`
- `Claim(ctx, event, user string, no int64) (Claim, error)`; `Confirm`, `Heartbeat`, `Release(ctx, claimID string) (Claim, error)`; `TicketSpent(ctx, event string, no int64) (bool, error)`
- `BeginEpoch(ctx, id string, redisSeq, block int64) (Epoch, error)` với `Epoch{Epoch, Base, Ceiling int64}`; `ExtendCeiling(ctx, id string, epoch, old, block int64) (int64, error)`; `Progress(ctx, id string, epoch, issued, serving int64) error`; `Supply(ctx, id string, limit int, window time.Duration) (free, claims int, err error)`
- Lỗi: `ErrNotFound, ErrNotCalled, ErrNotOpen, ErrNoSlot, ErrSoldOut, ErrExpired, ErrAlreadyConfirmed, ErrWrongMode, ErrBadTransition`, `*CapacityError{Min int}`

- [x] Test: 2.000 user song song tranh 100 suất -> đúng 100; một user với nhiều vé song song -> một slot; quá hạn chỉ thu hồi sau 5 giây; confirm đua thu hồi; heartbeat gia hạn; release trả slot; giảm N dưới mức đang dùng -> `CapacityError`; `BeginEpoch` không bao giờ trùng dải.
- [x] Cài đặt; `make test` PASS; commit.

### Task 3: Queue Redis

**Files:** `internal/queue/{queue,batcher}.go`, `internal/queue/*.lua`, `internal/queue/queue_test.go`

**Interfaces - Produces:**
- `New(client redis.UniversalClient, waitReplicas int) *Queue`
- `(*Queue) Join(ctx, event, user string, replace int64) (int64, error)`; lỗi `ErrRecovering, ErrExhausted, ErrOverloaded`
- `Meta(ctx, event) (Meta, error)` với `Meta{Seq, Ceiling, Epoch int64; Valid bool}`; `Install(ctx, event string, epoch, base, ceiling int64) error`; `Extend(ctx, event string, epoch, ceiling int64) error`; `ExpireEvent(ctx, event) error`

- [x] Test: 5.000 user song song -> 1..5000 không trùng; gửi lại giữ số; chạm mốc -> `ErrExhausted`; install epoch cũ bị từ chối; failover hai lần giữa hai Redis khi chưa phục hồi -> `ErrRecovering`, sau phục hồi không trùng.
- [x] Cài đặt; `make test` PASS; commit.

### Task 4: Controller

**Files:** `internal/controller/{pacer,controller}.go` và test

**Interfaces - Produces:** `Pacer.Next(now time.Time, free, claims, rate int) int`; `Advance(serving, n, issued int64, gaps []store.Gap) int64`; `New(st, q, Config) *Controller`; `Run(ctx) error`; `Tick(ctx) error`

- [x] Test: 1.000 người bỏ hàng, 1 slot, tốc độ 100 -> gọi tới người 1.001 trong 120 giây mô phỏng; không gọi khi hết slot; nhảy khoảng hở; không vượt `issued`; `Tick` khởi tạo, nới mốc và phục hồi; hai controller chỉ một leader.
- [x] Cài đặt; `make test` PASS; commit.

### Task 5: HTTP API và binary

**Files:** `internal/httpapi/{server,cache}.go` và test, `internal/config/config.go`, `cmd/waitingroom/main.go`

**Interfaces - Produces:** các endpoint mục 8 của spec, thêm `/healthz`, `/readyz`, `/metrics`; lệnh `waitingroom api|controller|migrate|keygen`.

- [x] Test: luồng đầy đủ hai chế độ; thiếu JWT hoặc API key -> 401; ID lạ -> 404 có cache; `status` dùng dữ liệu cũ khi Postgres lỗi; lấy lại số sau quá hạn.
- [x] Cài đặt; `make test` PASS; commit.

### Task 6: Môi trường chạy, sự cố và tải

**Files:** `Dockerfile`, `compose.yml`, `deploy/*`, `cmd/wrload/main.go`, `scripts/chaos.sh`, `README.md`, `.github/workflows/test.yml`

`wrload` viết bằng Go thay cho k6 vì cần ký JWT EdDSA và kiểm tra trùng số/cấp lố ngay trong lúc tạo tải.

- [x] Compose: Postgres, Redis master + replica + 3 Sentinel, 2 API, 2 controller, Nginx.
- [x] `chaos.sh`: giết Redis master, controller leader và một API trong lúc tải; 0 số trùng, số suất cấp <= N.
- [x] Đo lấy số, status, nhận slot; ghi số đo và cấu hình máy vào README; commit và push.
