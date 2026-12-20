-- +goose Up

-- 本文件是 text/template，模板数据同 00001。
--
-- 退款（设计文档 8b（二）第 3 节，ADR-0068）。退款是订单下面独立的实体：一笔已支付的订单可以有几张退款单，
-- 各有各的状态；订单行和订单明细行在 PAID 之后不改。
--
-- refunds_N：一张退款单。
--   refund_id 和订单号同一个生成器、带用户基因，所以它和订单在同一个 slot，受理退款是这个 slot 上的本地事务。
--   status：1 PROCESSING（已受理，钱没退）, 2 SUCCEEDED, 3 FAILED。条件更新都带 WHERE status = 1。
--   amount：这一张退给用户的钱，等于它各行之和，受理时算定。可以是 0。
--   payment_id：付清订单的那张支付单，受理时从订单行抄来，写进 refund_requested 事件。
--   (user_id, idempotency_key) 唯一：同一个幂等键只产生一张退款单；request_hash 用来识别幂等键被复用到不同的请求。
--
-- refund_items_N：退款单里的一行。
--   “订单的某一行已经退了几件、退了多少钱”是从这里按 (order_id, sku_id) 加出来的（只算 PROCESSING 和 SUCCEEDED 的退款单），
--   订单明细行上不记。读和写都在锁住订单行的事务里，订单行锁就是这笔订单所有退款的互斥锁。
--
-- 每条都写成可重入的（IF NOT EXISTS），理由同 00001。
{{range .Slots}}
CREATE TABLE IF NOT EXISTS refunds_{{.}} (
    refund_id        BIGINT      NOT NULL COMMENT '由 idgen 生成，低 6 位是 user_id 的分片基因',
    order_id         BIGINT      NOT NULL,
    user_id          BIGINT      NOT NULL,
    payment_id       BIGINT      NOT NULL COMMENT '付清订单的支付单',
    status           TINYINT     NOT NULL COMMENT '与 proto RefundStatus 的数值一致：1 PROCESSING, 2 SUCCEEDED, 3 FAILED',
    amount           BIGINT      NOT NULL COMMENT '退给用户的钱（分），各行之和',
    currency         CHAR(3)     NOT NULL,
    idempotency_key  VARCHAR(64) NOT NULL,
    request_hash     BINARY(32)  NOT NULL COMMENT '请求内容（订单号、SKU 与件数）的 SHA-256',
    fail_reason      VARCHAR(64) NULL COMMENT '失败的原因码',
    completed_at     DATETIME(6) NULL COMMENT '出结果的时间',
    created_at       DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at       DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (refund_id),
    UNIQUE KEY uk_refunds_user_idem (user_id, idempotency_key),
    KEY idx_refunds_order (order_id),
    CONSTRAINT chk_refunds_{{.}}_amount CHECK (amount >= 0)
) ENGINE = InnoDB;

CREATE TABLE IF NOT EXISTS refund_items_{{.}} (
    refund_id   BIGINT      NOT NULL,
    order_id    BIGINT      NOT NULL,
    sku_id      BIGINT      NOT NULL,
    quantity    INT         NOT NULL COMMENT '这一张退款单在这一行上退的件数',
    amount      BIGINT      NOT NULL COMMENT '这一行退给用户的钱（分）',
    created_at  DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (refund_id, sku_id),
    KEY idx_refund_items_order (order_id, sku_id),
    CONSTRAINT chk_refund_items_{{.}}_quantity CHECK (quantity > 0),
    CONSTRAINT chk_refund_items_{{.}}_amount CHECK (amount >= 0)
) ENGINE = InnoDB;
{{end}}

-- +goose Down
{{range .Slots}}
DROP TABLE IF EXISTS refund_items_{{.}};
DROP TABLE IF EXISTS refunds_{{.}};
{{end}}
