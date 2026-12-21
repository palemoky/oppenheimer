package main

import (
	"testing"

	"github.com/palemoky/oppenheimer/pkg/idgen"
)

func TestLoadConfigDefaults(t *testing.T) {
	for _, k := range []string{
		"HTTP_ADDR", "GRPC_ADDR", "MYSQL_DSN", "RISK_REDIS_ADDR", "REDIS_PREFIX",
		"KAFKA_BROKERS", "KAFKA_PREFIX", "WORKER_ID", "DRAIN_DELAY",
	} {
		t.Setenv(k, "")
	}
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.httpAddr != ":8091" || cfg.grpcAddr != ":9089" {
		t.Errorf("addrs = %q, %q", cfg.httpAddr, cfg.grpcAddr)
	}
	if cfg.redisAddr != "127.0.0.1:6382" || cfg.redisPrefix != "risk:" {
		t.Errorf("redis = %q, prefix %q", cfg.redisAddr, cfg.redisPrefix)
	}
	if cfg.workerID != idgen.Leased {
		t.Errorf("workerID = %d, want leased", cfg.workerID)
	}
	if len(cfg.kafkaBrokers) != 1 || cfg.kafkaBrokers[0] != "127.0.0.1:9092" {
		t.Errorf("kafkaBrokers = %v", cfg.kafkaBrokers)
	}
}

func TestLoadConfigOverrides(t *testing.T) {
	t.Setenv("HTTP_ADDR", ":1")
	t.Setenv("GRPC_ADDR", ":2")
	t.Setenv("RISK_REDIS_ADDR", "r:1")
	t.Setenv("REDIS_PREFIX", "p:")
	t.Setenv("KAFKA_BROKERS", "a:1, b:2,")
	t.Setenv("WORKER_ID", "7")
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.httpAddr != ":1" || cfg.grpcAddr != ":2" || cfg.redisAddr != "r:1" || cfg.redisPrefix != "p:risk:" {
		t.Errorf("cfg = %+v", cfg)
	}
	if cfg.workerID != 7 || len(cfg.kafkaBrokers) != 2 {
		t.Errorf("workerID %d, brokers %v", cfg.workerID, cfg.kafkaBrokers)
	}
}

func TestLoadConfigRejectsBadWorkerID(t *testing.T) {
	for _, v := range []string{"x", "-2", "99999999"} {
		t.Setenv("WORKER_ID", v)
		if _, err := loadConfig(); err == nil {
			t.Errorf("WORKER_ID=%q: want error", v)
		}
	}
}
