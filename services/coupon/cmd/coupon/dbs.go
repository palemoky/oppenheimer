package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/sharding/shardmeta"
	coupon "github.com/palemoky/oppenheimer/services/coupon"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// 连接池的上限。分片之前 coupon 只有一个池、上限 50（mysqlx 的默认值）；分成三个池之后加起来仍然是 50：
// 集群上三个库在同一个 MySQL 实例上，副本数乘以这个和要放得进它的 max_connections。
// 全局库只有读模板、读批次（有进程内缓存）和要配额，用得少。
const (
	globalMaxOpenConns = 10
	shardMaxOpenConns  = 20
)

// databases 是 coupon 用的全部连接池：一个全局库加若干分片库（设计文档 8b（四）第 3 节，ADR-0070）。
type databases struct {
	global *sql.DB
	shards []*sql.DB
	store  *store.Store
}

// Close 关掉所有连接池。
func (d *databases) Close() {
	for _, db := range d.shards {
		_ = db.Close()
	}
	if d.global != nil {
		_ = d.global.Close()
	}
}

// openDatabases 打开全局库和各分片库，跑各自的迁移，核对每个分片库在布局里的身份。
//
// 分片库的个数等于 MYSQL_SHARD_DSNS 的个数，第 i 个是 coupon_db_i。DSN 的次序写反、少写一个、
// 拿别的布局的配置连上来，都在这里失败（shard_meta），不会悄悄把券写到找不到的地方。
func openDatabases(ctx context.Context, cfg config) (_ *databases, err error) {
	d := &databases{}
	defer func() {
		if err != nil {
			d.Close()
		}
	}()

	d.global, err = mysqlx.Open(ctx, mysqlx.Config{DSN: cfg.mysqlDSN, MaxOpenConns: globalMaxOpenConns})
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}
	if err := mysqlx.Migrate(ctx, d.global, coupon.Migrations, coupon.MigrationsDir); err != nil {
		return nil, fmt.Errorf("migrate: %w", err)
	}

	if len(cfg.shardDSNs) == 0 {
		return nil, errors.New("MYSQL_SHARD_DSNS is empty")
	}
	for i, dsn := range cfg.shardDSNs {
		db, err := mysqlx.Open(ctx, mysqlx.Config{DSN: dsn, MaxOpenConns: shardMaxOpenConns})
		if err != nil {
			return nil, fmt.Errorf("open mysql shard #%d: %w", i, err)
		}
		d.shards = append(d.shards, db)
	}
	d.store, err = store.New(d.global, d.shards)
	if err != nil {
		return nil, err
	}
	router := d.store.Router()
	for i, db := range d.shards {
		data := coupon.ShardMigrationData{Slots: router.SlotsOf(i)}
		if err := mysqlx.MigrateTemplate(ctx, db, coupon.ShardMigrations, coupon.ShardMigrationsDir, data); err != nil {
			return nil, fmt.Errorf("migrate shard #%d: %w", i, err)
		}
	}
	if err := shardmeta.Ensure(ctx, d.shards, router); err != nil {
		return nil, fmt.Errorf("check shard layout: %w", err)
	}
	return d, nil
}
