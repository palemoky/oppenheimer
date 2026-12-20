-- +goose Up

-- 已支付订单的退款（设计文档 8b（二）第 5 节，ADR-0068）。
--
-- payments.refunded_amount：这张支付单已经退给用户的钱，等于 refunds 里它成功的退款之和，不超过 amount。
--   支付单的状态不因此改变：退过款的仍然是 SUCCEEDED。REFUNDED 仍然只表示“订单服务没有接受这笔支付”。
--   “不超过 amount”由退款时那一条条件更新保证（store.AddRefund），不加 CHECK 约束：加约束要校验全表，
--   集群上这张表有上千万行；ADD COLUMN 写明 ALGORITHM=INSTANT，只改元数据。
--
-- refunds：订单服务要求的每一笔退款和它的结果。主键是订单服务给的 refund_id，是幂等的依据：
--   同一条 refund_requested 到多少次，只有一行、只退一次钱。失败的也记，重复投递时按原来的结果作答。
--
-- 每条语句都可以重跑（列已经在就跳过、IF NOT EXISTS）。
SET @ddl = IF(
    (SELECT COUNT(*) FROM information_schema.columns
      WHERE table_schema = DATABASE() AND table_name = 'payments' AND column_name = 'refunded_amount') = 0,
    'ALTER TABLE payments
        ADD COLUMN refunded_amount BIGINT NOT NULL DEFAULT 0 COMMENT ''已经退给用户的钱（分），成功的退款之和'',
        ALGORITHM = INSTANT',
    'DO 0');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

CREATE TABLE IF NOT EXISTS refunds (
    refund_id    BIGINT      NOT NULL COMMENT '订单服务生成的退款单号',
    payment_id   BIGINT      NOT NULL,
    order_id     BIGINT      NOT NULL,
    user_id      BIGINT      NOT NULL,
    status       TINYINT     NOT NULL COMMENT '1 SUCCEEDED, 2 FAILED',
    amount       BIGINT      NOT NULL COMMENT '要求退的钱（分）；失败的没有退',
    currency     CHAR(3)     NOT NULL,
    fail_reason  VARCHAR(64) NULL COMMENT '失败的原因码',
    created_at   DATETIME(6) NOT NULL,
    PRIMARY KEY (refund_id),
    KEY idx_refunds_payment (payment_id),
    KEY idx_refunds_order (order_id),
    CONSTRAINT chk_refunds_amount CHECK (amount >= 0)
) ENGINE = InnoDB;

-- +goose Down
DROP TABLE IF EXISTS refunds;
ALTER TABLE payments DROP COLUMN refunded_amount;
