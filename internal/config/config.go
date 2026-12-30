// Package config reads settings from the environment.
package config

import (
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type Config struct {
	Addr          string
	DatabaseURL   string
	DBConns       int
	Redis         *redis.UniversalOptions
	WaitReplicas  int
	SigningKey    ed25519.PrivateKey
	UserPublicKey ed25519.PublicKey
	PartnerKey    string
	AdminKey      string
	Block         int
	ClaimWindow   time.Duration
	KafkaBrokers  []string // only for the Kafka variant
	KafkaReplicas int
}

type reader struct{ errs []error }

func (r *reader) str(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	if def == "" {
		r.errs = append(r.errs, fmt.Errorf("%s is required", key))
	}
	return def
}

func (r *reader) num(key string, def, low int) int {
	n, err := strconv.Atoi(r.str(key, strconv.Itoa(def)))
	if err != nil || n < low {
		r.errs = append(r.errs, fmt.Errorf("%s must be a number of at least %d", key, low))
	}
	return n
}

func (r *reader) key(key string, size int) []byte {
	raw := r.str(key, "")
	if raw == "" {
		return nil
	}
	b, err := base64.StdEncoding.DecodeString(raw)
	if err != nil || len(b) != size {
		r.errs = append(r.errs, fmt.Errorf("%s must be %d bytes in base64", key, size))
		return nil
	}
	return b
}

// Load reads the settings one command needs.
func Load(cmd string) (Config, error) {
	var r reader
	c := Config{
		Addr:    r.str("WR_ADDR", ":8080"),
		DBConns: r.num("WR_DB_CONNS", 20, 4),
		Redis: &redis.UniversalOptions{
			Addrs:            strings.Split(r.str("WR_REDIS_ADDRS", ""), ","),
			MasterName:       os.Getenv("WR_REDIS_MASTER"), // set for Sentinel
			IsClusterMode:    os.Getenv("WR_REDIS_CLUSTER") == "true",
			Username:         os.Getenv("WR_REDIS_USERNAME"),
			Password:         os.Getenv("WR_REDIS_PASSWORD"),
			SentinelPassword: os.Getenv("WR_REDIS_SENTINEL_PASSWORD"),
			MaxRetries:       -1, // required by the queue package
			DialTimeout:      time.Second,
			ReadTimeout:      time.Second,
			WriteTimeout:     time.Second,
		},
		WaitReplicas: r.num("WR_REDIS_WAIT_REPLICAS", 1, 0),
		Block:        r.num("WR_NUMBER_BLOCK", 3_000_000, 1000),
		ClaimWindow:  time.Duration(r.num("WR_CLAIM_WINDOW_SECONDS", 10, 1)) * time.Second,
	}
	switch cmd {
	case "redis":
		if c.WaitReplicas < 1 {
			r.errs = append(r.errs, errors.New("WR_REDIS_WAIT_REPLICAS must be at least 1: Redis holds the only copy"))
		}
		if c.Redis.IsClusterMode || len(c.Redis.Addrs) > 1 && c.Redis.MasterName == "" {
			r.errs = append(r.errs, errors.New("WR_REDIS_CLUSTER is not supported here; use one server or WR_REDIS_MASTER with Sentinel"))
		}
		c.Redis.PoolSize = 256 // every change holds a connection while the replicas catch up
	case "kafka":
		c.KafkaBrokers = strings.Split(r.str("WR_KAFKA_BROKERS", ""), ",")
		c.KafkaReplicas = r.num("WR_KAFKA_REPLICAS", 3, 1)
	default:
		c.DatabaseURL = r.str("WR_DATABASE_URL", "")
	}
	if cmd == "api" || cmd == "kafka" || cmd == "redis" {
		if seed := r.key("WR_SIGNING_SEED", ed25519.SeedSize); seed != nil {
			c.SigningKey = ed25519.NewKeyFromSeed(seed)
		}
		c.UserPublicKey = r.key("WR_USER_PUBLIC_KEY", ed25519.PublicKeySize)
		c.PartnerKey = r.str("WR_PARTNER_KEY", "")
		c.AdminKey = r.str("WR_ADMIN_KEY", "")
	}
	return c, errors.Join(r.errs...)
}
