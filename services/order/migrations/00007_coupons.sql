-- +goose Up

-- 本文件是 text/template，模板数据同 00001。
--
-- 一笔订单用几张券（设计文档 8b（一）第 7 节，ADR-0067）。
-- orders_N：
--   coupons：这笔订单用的每一张券和它各自减掉的金额，[{"id": 券号, "discount": 分}]。
--     落库时写入券号（discount 是 0），锁券成功（CREATING -> PENDING_PAYMENT）时改成按计算先后排列、带着各自的优惠。
--     NULL 表示没有用券，或者这一行是加这一列之前（以及升级途中旧版本）写的：那时最多一张券，
--     就是 user_coupon_id，它的优惠就是 discount_amount。
--   user_coupon_id 留着，记券号最小的那一张；discount_amount 仍然是合计。
--
-- 不另建“订单用券”的子表：order 从不按券号查订单，这份数据只跟着订单行一起读写。
-- 每张券在每一行上减了多少，正本在券服务的 coupon_lock_item 里。
--
-- 放在最后、可空，写明 ALGORITHM=INSTANT：只改元数据，不重建表（理由同 00006）。
-- 列已经在就跳过，整版重跑能成功。
{{range .Slots}}
SET @ddl = IF(
    (SELECT COUNT(*) FROM information_schema.columns
      WHERE table_schema = DATABASE() AND table_name = 'orders_{{.}}' AND column_name = 'coupons') = 0,
    'ALTER TABLE orders_{{.}}
        ADD COLUMN coupons JSON NULL COMMENT ''用的每一张券和各自的优惠；NULL 时看 user_coupon_id'',
        ALGORITHM = INSTANT',
    'DO 0');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
{{end}}

-- +goose Down
{{range .Slots}}
ALTER TABLE orders_{{.}} DROP COLUMN coupons;
{{end}}
