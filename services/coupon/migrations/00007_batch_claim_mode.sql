-- +goose Up

-- 领券第二版（设计文档 8b（五），ADR-0072）：批次建的时候选怎么领。
--   0 direct：第一版，领券的请求自己在分片库里做事务。已有的批次都是它。
--   1 gated ：第二版，Redis 闸门当场放行，写 Kafka 后答复，券服务按批落库。
-- 一个批次只有一种，建好之后不改：两种模式对配额的用法不同（gated 要多少给多少），混着走会让闸门里的数对不上。
ALTER TABLE coupon_batch
    ADD COLUMN claim_mode TINYINT NOT NULL DEFAULT 0 COMMENT '0 direct, 1 gated',
    ALGORITHM = INSTANT;

-- +goose Down
ALTER TABLE coupon_batch DROP COLUMN claim_mode;
