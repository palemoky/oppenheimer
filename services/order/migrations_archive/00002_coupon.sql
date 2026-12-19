-- +goose Up

-- 本文件是 text/template，模板数据同 00001（这里用不到）。
--
-- 和热库的迁移 00006 对应：冷库的表和热表的列一一对应，归档原样搬运，摘要覆盖全部列。
--
-- 这两张表是压缩行格式（ROW_FORMAT = COMPRESSED），MySQL 的 INSTANT 加列不支持它，所以这里不写 ALGORITHM：
-- 会重建表（INPLACE，重建期间可读可写）。冷库只有归档任务在写、旧订单的查询在读，重建期间归档任务不要跑。
-- 在集群上执行之前先看表的大小，见阶段 8 计划的“部署到集群”一项。
--
-- 列已经在就跳过，整版重跑能成功（理由同热库的 00002）。
SET @ddl = IF(
    (SELECT COUNT(*) FROM information_schema.columns
      WHERE table_schema = DATABASE() AND table_name = 'orders_archive' AND column_name = 'discount_amount') = 0,
    'ALTER TABLE orders_archive
        ADD COLUMN user_coupon_id BIGINT NOT NULL DEFAULT 0 AFTER updated_at,
        ADD COLUMN discount_amount BIGINT NOT NULL DEFAULT 0 AFTER user_coupon_id',
    'DO 0');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @ddl = IF(
    (SELECT COUNT(*) FROM information_schema.columns
      WHERE table_schema = DATABASE() AND table_name = 'order_items_archive' AND column_name = 'discount_amount') = 0,
    'ALTER TABLE order_items_archive
        ADD COLUMN discount_amount BIGINT NOT NULL DEFAULT 0',
    'DO 0');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- +goose Down
ALTER TABLE order_items_archive DROP COLUMN discount_amount;
ALTER TABLE orders_archive DROP COLUMN user_coupon_id, DROP COLUMN discount_amount;
