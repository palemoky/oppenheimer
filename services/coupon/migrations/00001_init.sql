-- +goose Up

-- 一种券的规则。建好之后不改：用户手里的券按 template_id 读规则，改了就等于改了已经发出去的券。
-- 要换规则就建一个新模板。
CREATE TABLE coupon_template (
    template_id   BIGINT       NOT NULL AUTO_INCREMENT,
    title         VARCHAR(64)  NOT NULL COMMENT '给人看的名字',
    kind          TINYINT      NOT NULL COMMENT '1 满减, 2 折扣, 3 无门槛',
    currency      CHAR(3)      NOT NULL DEFAULT 'CNY',
    threshold     BIGINT       NOT NULL DEFAULT 0 COMMENT '门槛，最小货币单位（分）；0 表示没有',
    face_value    BIGINT       NOT NULL DEFAULT 0 COMMENT '面额，满减和无门槛券用',
    pay_rate_bps  INT          NOT NULL DEFAULT 0 COMMENT '折扣券付的比例，万分比：8000 是八折',
    max_discount  BIGINT       NOT NULL DEFAULT 0 COMMENT '折扣券的封顶；0 表示不封顶',
    scope         TINYINT      NOT NULL COMMENT '1 全场, 2 一个商家, 3 列出的 SKU',
    merchant_id   BIGINT       NOT NULL DEFAULT 0,
    sku_ids       JSON         NULL COMMENT 'scope 是 3 时的 SKU 清单',
    -- 有效期两种写法：固定的起止，或者领取后若干天。领到的券上记的是算好的起止。
    valid_from    DATETIME(6)  NULL COMMENT '固定有效期的开始（含）',
    valid_until   DATETIME(6)  NULL COMMENT '固定有效期的结束（不含）',
    valid_days    INT          NOT NULL DEFAULT 0 COMMENT '大于 0：领取后这么多天内有效，上面两列为空',
    created_at    DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (template_id),
    CONSTRAINT chk_coupon_template_amounts CHECK (threshold >= 0 AND face_value >= 0 AND max_discount >= 0),
    CONSTRAINT chk_coupon_template_rate    CHECK (pay_rate_bps >= 0 AND pay_rate_bps < 10000),
    CONSTRAINT chk_coupon_template_valid   CHECK (
        (valid_days > 0 AND valid_from IS NULL AND valid_until IS NULL)
        OR (valid_days = 0 AND valid_from IS NOT NULL AND valid_until IS NOT NULL AND valid_from < valid_until))
) ENGINE = InnoDB;

-- 一次投放：这个模板发多少张、每人最多领几张、什么时候能领。
-- 恒等式：claimed 等于这个批次在 user_coupon 里的行数，且不超过 total。
CREATE TABLE coupon_batch (
    batch_id        BIGINT       NOT NULL AUTO_INCREMENT,
    template_id     BIGINT       NOT NULL,
    total           BIGINT       NOT NULL COMMENT '总量',
    claimed         BIGINT       NOT NULL DEFAULT 0 COMMENT '已领',
    per_user_limit  INT          NOT NULL COMMENT '每人最多领几张',
    claim_from      DATETIME(6)  NOT NULL COMMENT '领取时间的开始（含）',
    claim_until     DATETIME(6)  NOT NULL COMMENT '领取时间的结束（不含）',
    created_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (batch_id),
    KEY idx_coupon_batch_template (template_id),
    -- 应用层用条件更新防超发（WHERE claimed < total），CHECK 是最后一道防线。
    CONSTRAINT chk_coupon_batch_claimed CHECK (claimed >= 0 AND claimed <= total),
    CONSTRAINT chk_coupon_batch_limit   CHECK (per_user_limit > 0),
    CONSTRAINT chk_coupon_batch_window  CHECK (claim_from < claim_until)
) ENGINE = InnoDB;

-- 一个用户在一个批次里领了几张。每人限领靠它的条件更新（WHERE claimed < 上限）。
CREATE TABLE user_batch_claim (
    user_id     BIGINT       NOT NULL,
    batch_id    BIGINT       NOT NULL,
    claimed     INT          NOT NULL DEFAULT 0,
    created_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (user_id, batch_id),
    CONSTRAINT chk_user_batch_claim_claimed CHECK (claimed >= 0)
) ENGINE = InnoDB;

-- 用户手里的一张券。
-- 状态：AVAILABLE -> LOCKED -> REDEEMED；LOCKED -> AVAILABLE（释放）；AVAILABLE -> EXPIRED。每次更新都带状态的前置条件。
-- user_coupon_id 带用户的基因（和订单号同一个生成器），所有查询都带 user_id：以后按用户分片不用换主键。
CREATE TABLE user_coupon (
    user_coupon_id  BIGINT       NOT NULL,
    user_id         BIGINT       NOT NULL,
    batch_id        BIGINT       NOT NULL,
    template_id     BIGINT       NOT NULL,
    status          TINYINT      NOT NULL COMMENT '1 AVAILABLE, 2 LOCKED, 3 REDEEMED, 4 EXPIRED',
    order_id        BIGINT       NOT NULL DEFAULT 0 COMMENT '锁定或核销它的订单；AVAILABLE、EXPIRED 时是 0',
    valid_from      DATETIME(6)  NOT NULL COMMENT '有效期的开始（含），领取时算好',
    valid_until     DATETIME(6)  NOT NULL COMMENT '有效期的结束（不含）',
    -- 排序规则用二进制的：幂等键要逐字节相等才算同一个。默认的规则不分大小写、还会忽略重音，
    -- "kA" 和 "ka" 会被唯一键当成同一个键，第二个人就拿到了第一个键的券。0900_bin 也不忽略尾部的空格。
    claim_key       VARCHAR(64)  CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL COMMENT '领取时的幂等键',
    version         INT          NOT NULL DEFAULT 0,
    created_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT '领取时间',
    updated_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (user_coupon_id),
    -- 领券的幂等：同一用户同一个键只领到一张，重试拿到的是同一张。
    UNIQUE KEY uk_user_coupon_claim_key (user_id, claim_key),
    -- “我的券”：按用户、从新到旧翻页。
    KEY idx_user_coupon_user (user_id, user_coupon_id),
    -- 对账核对批次的已领数。
    KEY idx_user_coupon_batch (batch_id),
    -- 过期任务：找还没用、已经过了有效期的。
    KEY idx_user_coupon_expiry (status, valid_until)
) ENGINE = InnoDB;

-- 一笔订单对券的占用，同时是 Lock、Redeem、Release 的幂等记录。
-- 每个订单一行，状态只能 LOCKED -> REDEEMED 或 LOCKED -> RELEASED。
-- Release 先于 Lock 到达时，直接插入一行 RELEASED（user_coupon_id 是 0），挡住迟到的 Lock。
CREATE TABLE coupon_lock (
    order_id        BIGINT        NOT NULL,
    user_id         BIGINT        NOT NULL DEFAULT 0,
    user_coupon_id  BIGINT        NOT NULL DEFAULT 0 COMMENT '0：这一行是先到的 Release 留下的标记',
    status          TINYINT       NOT NULL COMMENT '1 LOCKED, 2 REDEEMED, 3 RELEASED',
    discount        BIGINT        NOT NULL DEFAULT 0 COMMENT '锁定时算出的总优惠',
    currency        CHAR(3)       NOT NULL DEFAULT '',
    line_discounts  JSON          NULL COMMENT '每一行的分摊：[{"sku_id":..,"discount":..}]，顺序和请求里的行一致',
    request_hash    BINARY(32)    NULL COMMENT '锁定请求内容的 SHA-256：同一个订单再来一次内容不同的 Lock 时拒绝',
    created_at      DATETIME(6)   NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at      DATETIME(6)   NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (order_id),
    KEY idx_coupon_lock_coupon (user_coupon_id),
    CONSTRAINT chk_coupon_lock_discount CHECK (discount >= 0)
) ENGINE = InnoDB;

-- 流水，只追加：一张券身上发生过的每一件事。给对账和排查用，业务判断不读它。
CREATE TABLE coupon_flow (
    flow_id         BIGINT       NOT NULL AUTO_INCREMENT,
    user_coupon_id  BIGINT       NOT NULL,
    user_id         BIGINT       NOT NULL,
    action          TINYINT      NOT NULL COMMENT '1 领取, 2 锁定, 3 核销, 4 释放, 5 过期',
    order_id        BIGINT       NOT NULL DEFAULT 0,
    created_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (flow_id),
    KEY idx_coupon_flow_coupon (user_coupon_id)
) ENGINE = InnoDB;

-- +goose Down
DROP TABLE coupon_flow;
DROP TABLE coupon_lock;
DROP TABLE user_coupon;
DROP TABLE user_batch_claim;
DROP TABLE coupon_batch;
DROP TABLE coupon_template;
