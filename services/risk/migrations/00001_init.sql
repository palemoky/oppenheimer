-- +goose Up

-- 规则集：整套规则存成一份 JSON，一行就是一个版本。行不可变：发布是新插一行，回滚是把指针挪回旧版本，
-- 这样任何时刻都能说清“某次决策用的是哪一版规则”。节点号的租约表由 idgen 自己建，不在这里。
CREATE TABLE rule_set (
    version    BIGINT       NOT NULL AUTO_INCREMENT,
    content    MEDIUMTEXT   NOT NULL COMMENT '整套规则，JSON',
    note       VARCHAR(255) NOT NULL DEFAULT '' COMMENT '发布说明',
    created_at DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (version)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

-- 当前生效的规则集版本。只有一行（id 恒为 1）；发布在一个事务里“插 rule_set 一行 + 挪这个指针”，回滚只挪指针。
CREATE TABLE rule_set_active (
    id         TINYINT     NOT NULL COMMENT '恒为 1',
    version    BIGINT      NOT NULL,
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

-- 黑白灰名单。value 用二进制排序规则：设备号、地址这类值大小写敏感，不能被默认的不区分大小写规则合并。
-- 移除只改 status，行留着：增量同步靠 (updated_at, id) 往后扫，物理删除的行扫不到，副本就不知道它被移除了。
CREATE TABLE list_entry (
    id         BIGINT       NOT NULL AUTO_INCREMENT,
    dim        TINYINT      NOT NULL COMMENT '1 用户, 2 设备, 3 IP, 4 地址',
    value      VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
    list_type  TINYINT      NOT NULL COMMENT '1 黑, 2 白, 3 灰',
    status     TINYINT      NOT NULL DEFAULT 1 COMMENT '1 生效, 2 已移除',
    reason     VARCHAR(64)  NOT NULL DEFAULT '',
    expire_at  DATETIME(3)  NULL COMMENT '为空表示不过期',
    created_at DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_dim_value (dim, value),
    KEY idx_updated (updated_at, id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

-- 决策记录：每次 Decide 一行，供复盘和申诉查“当时为什么这么判”。record 是序列化的 DecisionRecord，
-- 命中的规则、特征值都在里面，列里只放要查的字段。
CREATE TABLE decision (
    decision_id      BIGINT      NOT NULL,
    user_id          BIGINT      NOT NULL,
    scene            TINYINT     NOT NULL,
    decision         TINYINT     NOT NULL,
    reason           VARCHAR(64) NOT NULL DEFAULT '',
    rule_set_version BIGINT      NOT NULL,
    degraded         TINYINT(1)  NOT NULL DEFAULT 0 COMMENT '是否在降级下做的决定',
    decide_time      DATETIME(3) NOT NULL,
    record           MEDIUMBLOB  NOT NULL COMMENT '序列化的 DecisionRecord',
    PRIMARY KEY (decision_id),
    KEY idx_user_time (user_id, decide_time),
    KEY idx_time (decide_time)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

-- +goose Down
DROP TABLE decision;
DROP TABLE list_entry;
DROP TABLE rule_set_active;
DROP TABLE rule_set;
