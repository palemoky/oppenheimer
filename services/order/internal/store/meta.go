package store

import (
	"context"
	"database/sql"

	"github.com/palemoky/oppenheimer/pkg/sharding"
	"github.com/palemoky/oppenheimer/pkg/sharding/shardmeta"
)

// ErrShardMetaMismatch 表示某个库里记录的分片身份与配置算出的不一致。
var ErrShardMetaMismatch = shardmeta.ErrMismatch

// EnsureShardMeta 核对 dbs[i] 确实是 router 布局里的 i 号库，在服务开始读写之前调用。
// 实现在 pkg/sharding/shardmeta（coupon 也用它）。
func EnsureShardMeta(ctx context.Context, dbs []*sql.DB, router *sharding.Router) error {
	return shardmeta.Ensure(ctx, dbs, router)
}
