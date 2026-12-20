-- +goose Up

-- 本文件是 text/template，模板数据同 00001（这里用不到）。
--
-- 和热库的迁移 00007 对应：冷库的表和热表的列一一对应，归档原样搬运，摘要覆盖全部列。
--
-- 和 00002 一样，压缩行格式的表加列不是 INSTANT，会重建表（INPLACE，重建期间可读可写）。
-- 重建期间归档任务不要跑；在集群上执行之前先看表的大小。
--
-- 列已经在就跳过，整版重跑能成功。
SET @ddl = IF(
    (SELECT COUNT(*) FROM information_schema.columns
      WHERE table_schema = DATABASE() AND table_name = 'orders_archive' AND column_name = 'coupons') = 0,
    'ALTER TABLE orders_archive ADD COLUMN coupons JSON NULL AFTER discount_amount',
    'DO 0');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- +goose Down
ALTER TABLE orders_archive DROP COLUMN coupons;
