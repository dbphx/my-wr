// Command waitingroom runs the waiting room API and controller.
package main

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"

	"github.com/dbphx/my-wr/internal/config"
	"github.com/dbphx/my-wr/internal/controller"
	"github.com/dbphx/my-wr/internal/eventfile"
	"github.com/dbphx/my-wr/internal/httpapi"
	"github.com/dbphx/my-wr/internal/kafkaroom"
	"github.com/dbphx/my-wr/internal/metrics"
	"github.com/dbphx/my-wr/internal/queue"
	"github.com/dbphx/my-wr/internal/redisroom"
	"github.com/dbphx/my-wr/internal/store"
	"github.com/dbphx/my-wr/internal/token"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: waitingroom api|controller|kafka|redis|migrate|apply|keygen|pubkey")
		os.Exit(2)
	}
	if err := run(ctx, os.Args[1]); err != nil {
		slog.Error("exit", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cmd string) error {
	switch cmd {
	case "keygen":
		pub, priv, err := ed25519.GenerateKey(nil)
		if err != nil {
			return err
		}
		fmt.Printf("seed=%s\npublic=%s\n", base64.StdEncoding.EncodeToString(priv.Seed()), base64.StdEncoding.EncodeToString(pub))
		return nil
	case "pubkey": // what others need to verify tickets and passes
		seed, err := base64.StdEncoding.DecodeString(os.Getenv("WR_SIGNING_SEED"))
		if err != nil || len(seed) != ed25519.SeedSize {
			return errors.New("WR_SIGNING_SEED must be a base64 seed from keygen")
		}
		fmt.Println(base64.StdEncoding.EncodeToString(ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey)))
		return nil
	case "api", "controller", "kafka", "redis", "migrate", "apply":
	default:
		return fmt.Errorf("unknown command %q", cmd)
	}

	cfg, err := config.Load(cmd)
	if err != nil {
		return err
	}
	if cmd == "kafka" {
		return runKafka(ctx, cfg)
	}
	if cmd == "redis" {
		return runRedis(ctx, cfg)
	}
	st, err := store.Open(ctx, cfg.DatabaseURL, int32(cfg.DBConns))
	if err != nil {
		return err
	}
	defer st.Close()
	if cmd == "migrate" {
		return st.Migrate(ctx)
	}
	if cmd == "apply" { // makes the events match the YAML file
		f, err := eventfile.Load(os.Getenv("WR_EVENTS_FILE"))
		if err != nil {
			return err
		}
		return f.Apply(ctx, st)
	}
	client := redis.NewUniversalClient(cfg.Redis)
	defer client.Close()
	q := queue.New(client, cfg.WaitReplicas)
	q.OnReplicationLag = metrics.ReplicationLag.Inc
	defer q.Close()

	if cmd == "controller" {
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", promhttp.Handler())
		mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
		ctl := controller.New(st, q, controller.Config{Block: int64(cfg.Block), Window: cfg.ClaimWindow})
		return serve(ctx, cfg.Addr, mux, func(ctx context.Context) { ctl.Run(ctx) })
	}
	h := httpapi.New(st, q, token.New(cfg.SigningKey, cfg.UserPublicKey), httpapi.Config{
		// Leave connections for the snapshot and the main system's calls.
		PartnerKey: cfg.PartnerKey, AdminKey: cfg.AdminKey, MaxClaims: max(1, cfg.DBConns*3/4)})
	return serve(ctx, cfg.Addr, h, h.Run)
}

// runKafka is the same API on Kafka and Redis, without Postgres. It exists to
// be compared; every instance also competes to call numbers.
func runKafka(ctx context.Context, cfg config.Config) error {
	client := redis.NewUniversalClient(cfg.Redis)
	defer client.Close()
	room, err := kafkaroom.Open(ctx, client, kafkaroom.Config{
		Brokers: cfg.KafkaBrokers, Replicas: cfg.KafkaReplicas, Window: cfg.ClaimWindow})
	if err != nil {
		return err
	}
	defer room.Close()
	return serveRoom(ctx, cfg, room, 2000)
}

// runRedis is the same API on Redis alone. It also exists to be compared.
func runRedis(ctx context.Context, cfg config.Config) error {
	client := redis.NewUniversalClient(cfg.Redis)
	defer client.Close()
	room := redisroom.New(client, redisroom.Config{Replicas: cfg.WaitReplicas, Window: cfg.ClaimWindow})
	defer room.Close()
	// Leave connections for joins, the snapshot and the main system's calls.
	return serveRoom(ctx, cfg, room, cfg.Redis.PoolSize*3/4)
}

// room is a core that holds everything and calls numbers itself.
type room interface {
	httpapi.Store
	httpapi.Queue
	Run(ctx context.Context)
}

func serveRoom(ctx context.Context, cfg config.Config, room room, maxClaims int) error {
	h := httpapi.New(room, room, token.New(cfg.SigningKey, cfg.UserPublicKey), httpapi.Config{
		PartnerKey: cfg.PartnerKey, AdminKey: cfg.AdminKey, MaxClaims: maxClaims})
	return serve(ctx, cfg.Addr, h, func(ctx context.Context) {
		var wg sync.WaitGroup
		wg.Go(func() { h.Run(ctx) })
		wg.Go(func() { room.Run(ctx) })
		wg.Wait()
	})
}

// serve runs the HTTP server and a background job until ctx ends.
func serve(ctx context.Context, addr string, h http.Handler, job func(context.Context)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); job(ctx) }()
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 75 * time.Second}
	failed := make(chan error, 1)
	go func() { failed <- srv.ListenAndServe() }()
	slog.Info("listening", "addr", addr)
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	sctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	err := srv.Shutdown(sctx)
	cancel()
	<-done
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
