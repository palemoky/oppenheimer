-- +goose Up

-- 本文件是 text/template，模板数据同 00001。
--
-- 优惠券（设计文档 8a 第 5、6 节）。
-- orders_N：
--   user_coupon_id：这笔订单要用的券，落库时写入，之后不改；0 表示没有用券。它在订单行上而不在别的表里，
--     因为每一条订单事件都要带上它（券服务靠它决定处理不处理），写事件的事务本来就在改这一行。
--   discount_amount：券减掉的金额，预占并锁券成功（CREATING -> PENDING_PAYMENT）时写入。
--     total_amount 的意思不变，仍然是应付：商品金额 = total_amount + discount_amount。
-- order_items_N：
--   discount_amount：这一行分摊到的优惠，同一时刻写入。一个订单各行加起来等于订单的 discount_amount。
--
-- 都放在最后、带默认值 0，并且写明 ALGORITHM=INSTANT：只改元数据，不重建表，已有的行读出来就是 0。
-- 写明的意思是“做不到就报错”，不让它悄悄退回成重建表：集群上这些表有上千万行，重建要按小时算。
-- 不加 CHECK 约束：加约束要校验全表，不是 INSTANT。金额的合法性由 order 在写入之前核对（service 的 checkLocked）。
--
-- 和 00002 一样，每条 ALTER 前先查 information_schema，列已经在就跳过，整版重跑能成功。
{{range .Slots}}
SET @ddl = IF(
    (SELECT COUNT(*) FROM information_schema.columns
      WHERE table_schema = DATABASE() AND table_name = 'orders_{{.}}' AND column_name = 'discount_amount') = 0,
    'ALTER TABLE orders_{{.}}
        ADD COLUMN user_coupon_id BIGINT NOT NULL DEFAULT 0 COMMENT ''用的券，落库时写入；0 表示没有用券'',
        ADD COLUMN discount_amount BIGINT NOT NULL DEFAULT 0 COMMENT ''券减掉的金额（分），锁券成功后写入；应付是 total_amount'',
        ALGORITHM = INSTANT',
    'DO 0');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(
    (SELECT COUNT(*) FROM information_schema.columns
      WHERE table_schema = DATABASE() AND table_name = 'order_items_{{.}}' AND column_name = 'discount_amount') = 0,
    'ALTER TABLE order_items_{{.}}
        ADD COLUMN discount_amount BIGINT NOT NULL DEFAULT 0 COMMENT ''这一行分摊到的优惠（分），锁券成功后写入'',
        ALGORITHM = INSTANT',
    'DO 0');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
{{end}}

-- +goose Down
{{range .Slots}}
ALTER TABLE order_items_{{.}} DROP COLUMN discount_amount;
ALTER TABLE orders_{{.}} DROP COLUMN user_coupon_id, DROP COLUMN discount_amount;
{{end}}
