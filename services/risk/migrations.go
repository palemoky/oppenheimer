// Package risk 导出 risk 服务的数据库迁移文件。
package risk

import "embed"

// Migrations 包含 risk_db（规则集、名单、决策记录）的 goose 迁移。
//
//go:embed migrations/*.sql
var Migrations embed.FS

// MigrationsDir 是迁移文件在 Migrations 中的目录。
const MigrationsDir = "migrations"
