-- +goose Up

-- 派单（设计文档 10b 第 5 节，ADR-0064）。
--
-- 三样东西在同一个库里，所以“把骑手占上”和“把这一单标成派给他”是一个本地事务：
--   riders.current_order_id  骑手的占用。NULL 就是空闲。事实只在这里，Redis 的 rider:busy 只是提示。
--   dispatches               一笔订单一行，派单自己的状态机。
--   dispatch_attempts        每一轮派给了谁、结果如何。

ALTER TABLE riders
    ADD COLUMN current_order_id BIGINT NULL COMMENT '正在进行的派单的订单号；NULL 表示空闲。只用条件更新改（ADR-0064）';

CREATE TABLE dispatches (
    order_id        BIGINT      NOT NULL COMMENT '主键是订单号：paid 事件重复投递时插入冲突，什么都不做',
    user_id         BIGINT      NOT NULL,
    store_id        BIGINT      NOT NULL,
    city_id         INT         NOT NULL COMMENT '门店所在的城市，建派单时从 stores 取',
    store_lat       DOUBLE      NOT NULL,
    store_lng       DOUBLE      NOT NULL,
    -- 收货地址，用户的住址。
    dest_lat        DOUBLE      NOT NULL,
    dest_lng        DOUBLE      NOT NULL,
    status          TINYINT     NOT NULL COMMENT '1 PENDING, 2 OFFERED, 3 ACCEPTED, 4 DELIVERED, 5 FAILED',
    attempt         INT         NOT NULL DEFAULT 1 COMMENT '第几轮派单，改派时加一。接单、拒绝、超时改派的更新都带着它',
    rider_id        BIGINT      NULL COMMENT 'OFFERED、ACCEPTED、DELIVERED 时是派给的骑手，其余为 NULL',
    offer_expire_at DATETIME(6) NULL COMMENT 'OFFERED 时骑手接单的截止时间',
    next_match_at   DATETIME(6) NOT NULL COMMENT 'PENDING 时下一次尝试匹配的时间',
    match_tries     INT         NOT NULL DEFAULT 0 COMMENT '这一轮里没找到骑手的次数，决定下一次隔多久再试；改派时清零',
    deadline_at     DATETIME(6) NOT NULL COMMENT '派单的总时限：到这时还是 PENDING 就置为 FAILED',
    fail_reason     VARCHAR(64) NULL,
    paid_at         DATETIME(6) NOT NULL COMMENT '订单的付款时间（paid 事件的时间）',
    created_at      DATETIME(6) NOT NULL,
    updated_at      DATETIME(6) NOT NULL,
    PRIMARY KEY (order_id),
    -- 匹配任务取“该试了的 PENDING”，超时任务取“过了截止时间的 OFFERED”，各走一个索引的一小段。
    KEY idx_dispatches_match (status, next_match_at),
    KEY idx_dispatches_offer (status, offer_expire_at)
) ENGINE = InnoDB;

CREATE TABLE dispatch_attempts (
    order_id   BIGINT      NOT NULL,
    attempt    INT         NOT NULL,
    rider_id   BIGINT      NOT NULL,
    outcome    TINYINT     NOT NULL COMMENT '0 还在等他接, 1 接了, 2 拒了, 3 超时没接',
    offered_at DATETIME(6) NOT NULL,
    closed_at  DATETIME(6) NULL,
    PRIMARY KEY (order_id, attempt)
) ENGINE = InnoDB;

-- 本地消息表（见 pkg/outbox）：派单的状态转换和要发布的 DispatchEvent 在同一个事务里写入。
-- 建表语句与 outbox.Schema 一致。
CREATE TABLE outbox (
    id            BIGINT          NOT NULL AUTO_INCREMENT,
    topic         VARCHAR(128)    NOT NULL,
    msg_key       VARBINARY(128)  NOT NULL,
    payload       MEDIUMBLOB      NOT NULL,
    created_at    DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    published_at  DATETIME(6)     NULL,
    trace_context VARCHAR(64)     NULL,
    PRIMARY KEY (id),
    KEY idx_outbox_pending (published_at, id)
) ENGINE = InnoDB;

-- +goose Down
DROP TABLE outbox;
DROP TABLE dispatch_attempts;
DROP TABLE dispatches;
ALTER TABLE riders DROP COLUMN current_order_id;
