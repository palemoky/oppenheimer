-- +goose Up

-- 到期提醒（设计文档 8b（三）第 4 节，ADR-0069）。
--
-- user_coupon.remind_at：这张券什么时候该提醒“快到期了”。领券时算好（到期前 24 小时）；
--   不该提醒的是 NULL（从能用的那一刻到到期不满 48 小时的券）。提醒过了、或者轮到它时发现它不是可用的，置回 NULL。
--   所以 “remind_at <= 现在” 扫到的每一行都是还没处理的：处理过的行离开了索引的这个范围，不会每一轮被重新扫到。
--   索引带 user_id：提醒按用户合并，找候选只读索引。
--
-- 分两条语句：加列是瞬间的（只改元数据）；加索引要扫表，但不挡读写。
ALTER TABLE user_coupon
    ADD COLUMN remind_at DATETIME(6) NULL COMMENT '什么时候该提醒快到期了；NULL：不提醒，或者已经处理过',
    ALGORITHM = INSTANT;
ALTER TABLE user_coupon
    ADD KEY idx_user_coupon_remind (remind_at, user_id),
    ALGORITHM = INPLACE, LOCK = NONE;

-- 已经在用户手里、还可用的券按同一条规则补上。已经到期的不用补：提醒的时候会先看它还有没有效。
UPDATE user_coupon
   SET remind_at = valid_until - INTERVAL 24 HOUR
 WHERE status = 1
   AND valid_until >= GREATEST(created_at, valid_from) + INTERVAL 48 HOUR;

-- 本地消息表，SQL 与 pkg/outbox.Schema 一致。“标成已提醒”和 CouponEvent 在同一个事务里写入。
CREATE TABLE outbox (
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

-- +goose Down
DROP TABLE outbox;
ALTER TABLE user_coupon DROP KEY idx_user_coupon_remind;
ALTER TABLE user_coupon DROP COLUMN remind_at;
