-- +goose Up

-- 用户券分片（设计文档 8b（四）第 4 节，ADR-0070）。这个库从此是“全局库”：只放模板、批次和下面的配额账。
-- 用户的券、锁定记录、退款分摊、流水搬到分片库（migrations_shard），旧表由 coupon migrate-shards 改名成 moved_*。
--
-- coupon_batch.allocated：这个批次已经分给各 slot 的总数。领券不再改这一行，只有“要一份配额”时改。
--   claimed 不再维护（搬迁时停在当时的数上），下一个版本删。
-- coupon_batch_slot：每个 slot 累计分到多少。恒等式：一个批次各 slot 的 quota 之和等于 allocated，两处在同一个事务里改。
--   分片库里那个 slot 的 batch_quota_N.quota 不会超过这里的数：它只会被设成这里已经提交过的值，而这里只增不减。
--
-- 一个版本里只放一条不可重入的 ALTER（设计文档 1c 的 2.6.1）。加列是瞬间的；CHECK 约束做不到瞬间
-- （要扫表核对已有的行），放在 00006。
ALTER TABLE coupon_batch
    ADD COLUMN allocated BIGINT NOT NULL DEFAULT 0 COMMENT '已经分给各 slot 的总数',
    ALGORITHM = INSTANT;

CREATE TABLE IF NOT EXISTS coupon_batch_slot (
    batch_id    BIGINT       NOT NULL,
    slot        INT          NOT NULL,
    quota       BIGINT       NOT NULL COMMENT '这个 slot 累计分到的配额，只增不减',
    created_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (batch_id, slot),
    CONSTRAINT chk_coupon_batch_slot_quota CHECK (quota >= 0 AND slot >= 0)
) ENGINE = InnoDB;

-- +goose Down
DROP TABLE IF EXISTS coupon_batch_slot;
ALTER TABLE coupon_batch DROP COLUMN allocated;
