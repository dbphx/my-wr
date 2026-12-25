// Command wrdemo plays people using the first event of events.yml: they fill
// the system, some finish, and only that many are let in. It fails if anyone
// gets in beyond the capacity.
package main

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/dbphx/my-wr/internal/eventfile"
	"github.com/dbphx/my-wr/internal/store"
)

var (
	base   = flag.String("url", "http://127.0.0.1:8088", "base URL")
	path   = flag.String("file", "events.yml", "event file")
	client = &http.Client{Timeout: 5 * time.Second}
)

type person struct {
	name, ticket, claim string
	number              int64
}

func main() {
	flag.Parse()
	if err := run(); err != nil {
		fmt.Println("LỖI:", err)
		os.Exit(1)
	}
}

func call(method, path, header, value string, body, out any) (int, error) {
	b, _ := json.Marshal(body)
	req, err := http.NewRequest(method, *base+path, bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	if header != "" {
		req.Header.Set(header, value)
	}
	res, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	return res.StatusCode, json.NewDecoder(res.Body).Decode(out)
}

func run() error {
	f, err := eventfile.Load(*path)
	if err != nil {
		return err
	}
	ev, partner := f.Events[0], os.Getenv("WR_PARTNER_KEY")
	seed, err := base64.StdEncoding.DecodeString(os.Getenv("WR_DEV_USER_SEED"))
	switch {
	case err != nil || len(seed) != ed25519.SeedSize || partner == "":
		return fmt.Errorf("chạy bằng `make demo` để có khóa trong .env")
	case ev.Mode != store.ModeSession || ev.State != store.StateOpen || ev.Capacity < 1:
		return fmt.Errorf("sự kiện đầu tiên phải có mode: session, state: open và capacity từ 1")
	case f.Demo.Users < 1 || f.Demo.Finish < 1:
		return fmt.Errorf("demo.users và demo.finish phải từ 1")
	}
	key := ed25519.NewKeyFromSeed(seed)
	fmt.Printf("Sức chứa %d người, %d người cùng tới, mỗi lượt %d người mua xong\n\n", ev.Capacity, f.Demo.Users, f.Demo.Finish)

	waiting := make([]*person, f.Demo.Users)
	for i := range waiting {
		p := &person{name: fmt.Sprintf("demo-%d-%d", time.Now().Unix(), i+1)}
		id, err := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{
			"sub": p.name, "exp": time.Now().Add(time.Hour).Unix()}).SignedString(key)
		if err != nil {
			return err
		}
		var out struct {
			Ticket, Error string
			Number        int64
		}
		for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(500 * time.Millisecond) {
			code, err := call("POST", "/events/"+ev.ID+"/tickets", "Authorization", "Bearer "+id, nil, &out)
			if err == nil && code == http.StatusOK {
				break
			}
			if time.Now().After(deadline) { // a new event needs a moment to start
				return fmt.Errorf("lấy số: %d %s %v", code, out.Error, err)
			}
		}
		p.ticket, p.number = out.Ticket, out.Number
		waiting[i] = p
	}
	fmt.Printf("Đã phát số %d đến %d\n", waiting[0].number, waiting[len(waiting)-1].number)

	var inside []*person
	// admit has everyone waiting try to get in for a while, called or not.
	admit := func(wait time.Duration) (entered []int64, err error) {
		for end := time.Now().Add(wait); time.Now().Before(end); time.Sleep(300 * time.Millisecond) {
			var still []*person
			for _, p := range waiting {
				var out struct {
					ID    string `json:"claim_id"`
					Error string
				}
				code, err := call("POST", "/events/"+ev.ID+"/claims", "", "", map[string]string{"ticket": p.ticket}, &out)
				switch {
				case err != nil:
					return nil, err
				case code == http.StatusOK:
					p.claim = out.ID
					inside = append(inside, p)
					entered = append(entered, p.number)
				case out.Error == "not_called" || out.Error == "no_slot" || code >= 500:
					still = append(still, p)
				default:
					return nil, fmt.Errorf("vào hệ thống: %d %s", code, out.Error)
				}
			}
			waiting = still
			if len(inside) > ev.Capacity {
				return nil, fmt.Errorf("có %d người bên trong, vượt sức chứa %d", len(inside), ev.Capacity)
			}
		}
		return entered, nil
	}
	tell := func(op string, p *person) error {
		var out struct{ Error string }
		if code, err := call("POST", "/claims/"+p.claim+"/"+op, "X-API-Key", partner, nil, &out); err != nil || code != http.StatusOK {
			return fmt.Errorf("%s: %d %s %v", op, code, out.Error, err)
		}
		return nil
	}

	free := ev.Capacity
	for round := 0; ; round++ {
		want := min(free, len(waiting))
		entered, err := admit(4 * time.Second)
		if err != nil {
			return err
		}
		fmt.Printf("  vào %d người %v | bên trong %d/%d | còn chờ %d\n", len(entered), entered, len(inside), ev.Capacity, len(waiting))
		if len(entered) != want {
			return fmt.Errorf("có %d chỗ trống nhưng %d người vào (còn người của lần chạy trước? thử lại sau %d giây)", want, len(entered), ev.HoldSeconds)
		}
		if len(inside) == 0 {
			break
		}
		free = min(f.Demo.Finish, len(inside))
		fmt.Printf("\nLượt %d: %d người mua xong, rời đi\n", round+1, free)
		for _, p := range inside[:free] {
			if err := tell("release", p); err != nil {
				return err
			}
		}
		inside = inside[free:]
		for _, p := range inside { // those still shopping keep their place
			if err := tell("heartbeat", p); err != nil {
				return err
			}
		}
	}
	fmt.Printf("\nĐẠT: không lúc nào quá %d người bên trong\n", ev.Capacity)
	return nil
}
