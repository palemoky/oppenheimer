-- +goose Up

-- 本文件是 text/template，模板数据同 00001。
--
-- 订单的配送信息（设计文档 10b 第 4 节）：只有下单时带了 delivery 的订单才有一行，和订单行在同一个事务里写入，
-- 之后不改。不带配送的订单在这里没有行，orders 表不多一列。
--
-- 它是“工作表”：唯一的读者是支付成功时写 paid 事件的那个事务，把门店和收货地址带给派单。
-- 订单付款之后配送的记录在 location 的 dispatches 表里，所以归档时这里的行跟着订单删掉、不搬进冷库。
--
-- lat、lng 是用户的收货地址。
{{range .Slots}}
CREATE TABLE IF NOT EXISTS order_delivery_{{.}} (
    order_id          BIGINT      NOT NULL,
    store_id          BIGINT      NOT NULL,
    lat               DOUBLE      NOT NULL,
    lng               DOUBLE      NOT NULL,
    checked           TINYINT     NOT NULL COMMENT '受理时有没有问到 location；0 表示放行的（location 不可用或校验被关掉）',
    zone_version      BIGINT      NOT NULL COMMENT '判断时用的配送范围的版本；没校验时为 0',
    store_merchant_id BIGINT      NOT NULL COMMENT 'location 说的门店所属的商家；没校验时为 0',
    created_at        DATETIME(6) NOT NULL COMMENT '订单的受理时间，和 order_items 一样',
    PRIMARY KEY (order_id)
) ENGINE = InnoDB;
{{end}}

-- +goose Down
{{range .Slots}}
DROP TABLE IF EXISTS order_delivery_{{.}};
{{end}}
