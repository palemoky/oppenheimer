-- +goose Up

-- 分片库（coupon_db_N）的表，设计文档 8b（四）第 3 节，ADR-0070。
--
-- 这是 text/template：每个库渲染出本库持有的 slot 的一组表（mysqlx.MigrateTemplate，数据是 ShardMigrationData）。
-- 表名带全局的 slot 号，一个 slot 的表以后可以原样搬到另一个库。CHECK 约束名在 MySQL 里是库级唯一的，所以也带 slot 号。
-- 结构是全局库 00001 到 00004 合起来的最终样子，列的含义见那几个文件；这里只写和分片有关的。
-- 全部 IF NOT EXISTS：DDL 隐式提交，中途被杀后重跑要能接着做完。
{{range .Slots}}
-- 这个 slot 在每个批次里分到多少、领了多少。领券的最后一步是它的条件更新（WHERE claimed < quota）。
-- quota 只会被设成全局库 coupon_batch_slot 里已经提交过的累计值（取大的），所以可以重复设、乱序设。
-- 恒等式：claimed 等于这个 slot 里这个批次的券的张数。
CREATE TABLE IF NOT EXISTS batch_quota_{{.}} (
    batch_id    BIGINT       NOT NULL,
    quota       BIGINT       NOT NULL COMMENT '分到的累计配额',
    claimed     BIGINT       NOT NULL DEFAULT 0 COMMENT '已领的张数',
    created_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (batch_id),
    CONSTRAINT chk_batch_quota_{{.}} CHECK (claimed >= 0 AND claimed <= quota)
) ENGINE = InnoDB;

CREATE TABLE IF NOT EXISTS user_batch_claim_{{.}} (
    user_id     BIGINT       NOT NULL,
    batch_id    BIGINT       NOT NULL,
    claimed     INT          NOT NULL DEFAULT 0,
    created_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (user_id, batch_id),
    CONSTRAINT chk_user_batch_claim_{{.}}_claimed CHECK (claimed >= 0)
) ENGINE = InnoDB;

CREATE TABLE IF NOT EXISTS user_coupon_{{.}} (
    user_coupon_id  BIGINT       NOT NULL,
    user_id         BIGINT       NOT NULL,
    batch_id        BIGINT       NOT NULL,
    template_id     BIGINT       NOT NULL,
    status          TINYINT      NOT NULL COMMENT '1 AVAILABLE, 2 LOCKED, 3 REDEEMED, 4 EXPIRED',
    order_id        BIGINT       NOT NULL DEFAULT 0 COMMENT '锁定或核销它的订单；AVAILABLE、EXPIRED 时是 0',
    valid_from      DATETIME(6)  NOT NULL COMMENT '有效期的开始（含），领取时算好',
    valid_until     DATETIME(6)  NOT NULL COMMENT '有效期的结束（不含）',
    claim_key       VARCHAR(64)  CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL COMMENT '领取时的幂等键',
    version         INT          NOT NULL DEFAULT 0,
    created_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT '领取时间',
    updated_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    remind_at       DATETIME(6)  NULL COMMENT '什么时候该提醒快到期了；NULL：不提醒，或者已经处理过',
    PRIMARY KEY (user_coupon_id),
    UNIQUE KEY uk_user_coupon_claim_key (user_id, claim_key),
    KEY idx_user_coupon_user (user_id, user_coupon_id),
    KEY idx_user_coupon_batch (batch_id),
    KEY idx_user_coupon_expiry (status, valid_until),
    KEY idx_user_coupon_remind (remind_at, user_id)
) ENGINE = InnoDB;

CREATE TABLE IF NOT EXISTS coupon_lock_{{.}} (
    order_id        BIGINT        NOT NULL,
    user_id         BIGINT        NOT NULL DEFAULT 0,
    user_coupon_id  BIGINT        NOT NULL DEFAULT 0 COMMENT '0：这一行是先到的 Release 留下的标记',
    status          TINYINT       NOT NULL COMMENT '1 LOCKED, 2 REDEEMED, 3 RELEASED, 4 RETURNED（整单退完，券已退回）',
    discount        BIGINT        NOT NULL DEFAULT 0 COMMENT '锁定时算出的总优惠',
    currency        CHAR(3)       NOT NULL DEFAULT '',
    line_discounts  JSON          NULL,
    request_hash    BINARY(32)    NULL,
    created_at      DATETIME(6)   NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at      DATETIME(6)   NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (order_id),
    KEY idx_coupon_lock_coupon (user_coupon_id),
    CONSTRAINT chk_coupon_lock_{{.}}_discount CHECK (discount >= 0)
) ENGINE = InnoDB;

CREATE TABLE IF NOT EXISTS coupon_lock_item_{{.}} (
    order_id        BIGINT       NOT NULL,
    user_coupon_id  BIGINT       NOT NULL,
    seq             TINYINT      NOT NULL COMMENT '计算的先后，从 0 起（层小的在前）',
    discount        BIGINT       NOT NULL COMMENT '这张券的优惠',
    line_discounts  JSON         NULL,
    created_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (order_id, user_coupon_id),
    KEY idx_coupon_lock_item_coupon (user_coupon_id),
    CONSTRAINT chk_coupon_lock_item_{{.}}_discount CHECK (discount >= 0)
) ENGINE = InnoDB;

-- 退款单号不带基因，但每次读写手里都有订单号，按订单号定位。
CREATE TABLE IF NOT EXISTS coupon_refund_{{.}} (
    refund_id       BIGINT       NOT NULL COMMENT '订单服务生成的退款单号',
    user_coupon_id  BIGINT       NOT NULL,
    sku_id          BIGINT       NOT NULL,
    order_id        BIGINT       NOT NULL,
    amount          BIGINT       NOT NULL COMMENT '这张券在这一行上这一次退回的补贴（分），可以是 0',
    created_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (refund_id, user_coupon_id, sku_id),
    KEY idx_coupon_refund_order (order_id),
    CONSTRAINT chk_coupon_refund_{{.}}_amount CHECK (amount >= 0)
) ENGINE = InnoDB;

-- flow_id 是每张表自己的自增列，只在 slot 内唯一；没有地方按它跨表查。
CREATE TABLE IF NOT EXISTS coupon_flow_{{.}} (
    flow_id         BIGINT       NOT NULL AUTO_INCREMENT,
    user_coupon_id  BIGINT       NOT NULL,
    user_id         BIGINT       NOT NULL,
    action          TINYINT      NOT NULL COMMENT '1 领取, 2 锁定, 3 核销, 4 释放, 5 过期, 6 退回（整单退款）',
    order_id        BIGINT       NOT NULL DEFAULT 0,
    created_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (flow_id),
    KEY idx_coupon_flow_coupon (user_coupon_id)
) ENGINE = InnoDB;
{{end}}
-- 本地消息表按库建，不按 slot 拆：它只需要和业务写在同一个库里，行发完就没用了，搬 slot 时不用搬。
-- SQL 与 pkg/outbox.Schema 一致。
CREATE TABLE IF NOT EXISTS outbox (
    id            BIGINT          NOT NULL AUTO_INCREMENT,
    topic         VARCHAR(128)    NOT NULL,
    msg_key       VARBINARY(128)  NOT NULL,
    payload       MEDIUMBLOB      NOT NULL,
    created_at    DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    published_at  DATETIME(6)     NULL,
    trace_context VARCHAR(64)     NULL,
    PRIMARY KEY (id),
    KEY idx_outbox_pending (published_at, id)
) ENGINE = InnoDB;

-- 本库在分片布局里的身份，只有一行，启动时核对（pkg/sharding/shardmeta）。
CREATE TABLE IF NOT EXISTS shard_meta (
    id          TINYINT      NOT NULL COMMENT '恒为 1，保证只有一行',
    db_index    INT          NOT NULL COMMENT '本库的序号，从 0 开始',
    db_count    INT          NOT NULL COMMENT '总库数',
    slot_count  INT          NOT NULL COMMENT '总 slot 数',
    slots       VARCHAR(255) NOT NULL COMMENT '本库持有的 slot，升序，逗号分隔',
    updated_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    CONSTRAINT chk_shard_meta_single CHECK (id = 1)
) ENGINE = InnoDB;

-- +goose Down
DROP TABLE IF EXISTS shard_meta;
DROP TABLE IF EXISTS outbox;
{{range .Slots}}
DROP TABLE IF EXISTS coupon_flow_{{.}};
DROP TABLE IF EXISTS coupon_refund_{{.}};
DROP TABLE IF EXISTS coupon_lock_item_{{.}};
DROP TABLE IF EXISTS coupon_lock_{{.}};
DROP TABLE IF EXISTS user_coupon_{{.}};
DROP TABLE IF EXISTS user_batch_claim_{{.}};
DROP TABLE IF EXISTS batch_quota_{{.}};
{{end}}
