-- +goose Up

-- allocated 的最后一道防线（设计文档 8b（四）的 4.3 第 1 条）：应用层在全局库的事务里核对 allocated + n <= total。
-- 加 CHECK 要扫一遍表核对已有的行，不能用 INSTANT；批次是小表。
ALTER TABLE coupon_batch
    ADD CONSTRAINT chk_coupon_batch_allocated CHECK (allocated >= 0 AND allocated <= total);

-- +goose Down
ALTER TABLE coupon_batch DROP CONSTRAINT chk_coupon_batch_allocated;
