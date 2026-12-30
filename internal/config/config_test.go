package config

import (
	"encoding/base64"
	"strings"
	"testing"
)

func TestLoadRedis(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(make([]byte, 32))
	for k, v := range map[string]string{"WR_REDIS_ADDRS": "r:1", "WR_SIGNING_SEED": key, "WR_USER_PUBLIC_KEY": key,
		"WR_PARTNER_KEY": "p", "WR_ADMIN_KEY": "a", "WR_DATABASE_URL": "", "WR_REDIS_WAIT_REPLICAS": "", "WR_REDIS_CLUSTER": ""} {
		t.Setenv(k, v)
	}
	c, err := Load("redis")
	if err != nil || c.WaitReplicas != 1 || c.PartnerKey != "p" || c.SigningKey == nil {
		t.Fatalf("got %+v, %v", c, err)
	}
	for k, v := range map[string]string{"WR_REDIS_WAIT_REPLICAS": "0", "WR_REDIS_CLUSTER": "true", "WR_PARTNER_KEY": ""} {
		t.Run(k, func(t *testing.T) {
			t.Setenv(k, v)
			if _, err := Load("redis"); err == nil || !strings.Contains(err.Error(), k) {
				t.Fatalf("got %v", err)
			}
		})
	}
}
