// Package coupon 导出 coupon 服务的数据库迁移文件。
package coupon

import "embed"

// Migrations 包含全局库（coupon_db：模板、批次、各 slot 的配额账）的 goose 迁移。
// 00001 到 00004 建的用户券等表是分片之前的，数据由 coupon migrate-shards 搬到分片库。
//
//go:embed migrations/*.sql
var Migrations embed.FS

// MigrationsDir 是迁移文件在 Migrations 中的目录。
const MigrationsDir = "migrations"

// ShardMigrations 包含分片库（coupon_db_N）的 goose 迁移。它们是 text/template，
// 要用 mysqlx.MigrateTemplate 以 ShardMigrationData 渲染后应用，每个库渲染出本库 slot 的表。
// 设计文档 8b（四）第 3 节。
//
//go:embed migrations_shard/*.sql
var ShardMigrations embed.FS

// ShardMigrationsDir 是迁移文件在 ShardMigrations 中的目录。
const ShardMigrationsDir = "migrations_shard"

// ShardMigrationData 是分片库迁移模板的数据。
type ShardMigrationData struct {
	// Slots 是这个库持有的 slot（sharding.Router.SlotsOf）。
	Slots []int
}
