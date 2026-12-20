-- +goose Up

-- 退款时券的补贴退回（设计文档 8b（二）第 6 节，ADR-0068）。
--
-- coupon_refund：一笔退款里，一张券在一行商品上退回的补贴。
--   退款单号是订单服务给的。订单的一行有几件、这张券在这一行上减了 d 分，退到累计第 r 件时这张券累计该退回
--   ⌊d × r ÷ 件数⌋，这一次记下的是它减去这张券在这一行上已经记下的（pkg/prorate，和订单服务退现金是同一条规则）。
--   一行全部退完时，这张券在这一行上记下的加起来正好是 d。
--   一笔退款涉及的每一行、订单的每一张券都记一行，金额是 0 也记：有没有这笔退款的行，就是“处理过没有”的依据。
--   现在没有下游用这些数（没有商家结算），它回答的是“这笔退款里店铺承担了多少、平台承担了多少”，并让对账核对得了。
--
-- coupon_lock.status 多一个取值 4 RETURNED：这笔订单整单退完，券已经退回（没过期的回到 AVAILABLE，过期的留在 REDEEMED）。
-- coupon_flow.action 多一个取值 6 退回。两列都是 TINYINT，不用改表，这里只把注释改对。
CREATE TABLE IF NOT EXISTS coupon_refund (
    refund_id       BIGINT       NOT NULL COMMENT '订单服务生成的退款单号',
    user_coupon_id  BIGINT       NOT NULL,
    sku_id          BIGINT       NOT NULL,
    order_id        BIGINT       NOT NULL,
    amount          BIGINT       NOT NULL COMMENT '这张券在这一行上这一次退回的补贴（分），可以是 0',
    created_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (refund_id, user_coupon_id, sku_id),
    KEY idx_coupon_refund_order (order_id),
    CONSTRAINT chk_coupon_refund_amount CHECK (amount >= 0)
) ENGINE = InnoDB;

ALTER TABLE coupon_lock
    MODIFY COLUMN status TINYINT NOT NULL COMMENT '1 LOCKED, 2 REDEEMED, 3 RELEASED, 4 RETURNED（整单退完，券已退回）';
ALTER TABLE coupon_flow
    MODIFY COLUMN action TINYINT NOT NULL COMMENT '1 领取, 2 锁定, 3 核销, 4 释放, 5 过期, 6 退回（整单退款）';

-- +goose Down
ALTER TABLE coupon_flow
    MODIFY COLUMN action TINYINT NOT NULL COMMENT '1 领取, 2 锁定, 3 核销, 4 释放, 5 过期';
ALTER TABLE coupon_lock
    MODIFY COLUMN status TINYINT NOT NULL COMMENT '1 LOCKED, 2 REDEEMED, 3 RELEASED';
DROP TABLE IF EXISTS coupon_refund;
