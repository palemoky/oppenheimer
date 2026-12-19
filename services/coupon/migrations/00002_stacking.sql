-- +goose Up

-- 多张券叠加（设计文档 8b（一），ADR-0067）。

-- 层决定计算的先后（小的在前），也决定互斥：一笔订单每层最多用一张券。exclusive 的券只能单独用。
-- 已有的模板按平台层、可以叠加。和模板别的列一样，建好之后不改。
ALTER TABLE coupon_template
    ADD COLUMN layer     TINYINT NOT NULL DEFAULT 2 COMMENT '1 店铺券, 2 平台券',
    ADD COLUMN exclusive TINYINT NOT NULL DEFAULT 0 COMMENT '1：只能单独用，不和别的券叠加',
    ADD CONSTRAINT chk_coupon_template_layer CHECK (layer IN (1, 2) AND exclusive IN (0, 1));

-- 一笔订单锁的每一张券：这张券减了多少、在每一行上各减了多少。
-- coupon_lock 仍然一笔订单一行（状态、总优惠、每行的总分摊、幂等和防悬挂都在它上面），这张表是它的明细；
-- 核销和释放从这里读出这笔订单的券。部分退款要知道店铺的钱和平台的钱各是多少，所以按券存，不只存合计。
CREATE TABLE coupon_lock_item (
    order_id        BIGINT       NOT NULL,
    user_coupon_id  BIGINT       NOT NULL,
    seq             TINYINT      NOT NULL COMMENT '计算的先后，从 0 起（层小的在前）',
    discount        BIGINT       NOT NULL COMMENT '这张券的优惠',
    line_discounts  JSON         NULL COMMENT '这张券在每一行上的分摊，格式同 coupon_lock.line_discounts',
    created_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (order_id, user_coupon_id),
    KEY idx_coupon_lock_item_coupon (user_coupon_id),
    CONSTRAINT chk_coupon_lock_item_discount CHECK (discount >= 0)
) ENGINE = InnoDB;

-- 已有的锁定记录各补一行明细（先到的 Release 留下的标记没有券，不补）。
INSERT INTO coupon_lock_item (order_id, user_coupon_id, seq, discount, line_discounts, created_at)
SELECT order_id, user_coupon_id, 0, discount, line_discounts, created_at
  FROM coupon_lock
 WHERE user_coupon_id <> 0;

-- +goose Down
DROP TABLE coupon_lock_item;
ALTER TABLE coupon_template
    DROP CONSTRAINT chk_coupon_template_layer,
    DROP COLUMN exclusive,
    DROP COLUMN layer;
