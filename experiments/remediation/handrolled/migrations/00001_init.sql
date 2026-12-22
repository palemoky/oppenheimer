-- +goose Up

-- 处置单。一行就是一张单，状态机的每一次推进都是带前置条件的更新（WHERE status = ? AND lease_token = ?）。
--
-- due_at 是“这一行什么时候该被处理进程拿起来”，整个流程只靠它驱动：
--   等审批时它等于 expires_at：到点还没人决定，处理进程拿起来把它作废；
--   批准之后它是现在：处理进程马上拿起来往下做；
--   被拿起来时它被推到“现在加租约”：进程死了，租约到期后别的进程再拿；
--   重试时它是“现在加退避”；终态是 NULL，不会再被拿。
-- 所有的时间比较都用数据库的时钟（NOW(6)），不用进程自己的：几个进程的时钟不一定一致。
CREATE TABLE remediation (
    id          VARCHAR(64)  CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL COMMENT '幂等键',
    fingerprint CHAR(64)     NOT NULL COMMENT '内容的摘要：同一个 id 再提一次时核对是不是同一张单',
    proposal    JSON         NOT NULL COMMENT '单的内容，提出之后不变',
    status      TINYINT      NOT NULL COMMENT '1 等审批, 2 已批准, 3 执行中, 4 核对中, 5 成功, 6 失败, 7 拒绝, 8 过期, 9 前提不成立',
    decision    TINYINT      NOT NULL DEFAULT 0 COMMENT '0 还没有, 1 批准, 2 拒绝',
    decided_by  VARCHAR(64)  NOT NULL DEFAULT '',
    attempts    INT          NOT NULL DEFAULT 0 COMMENT '当前这一步已经失败了几次；进到下一步时清零',
    last_error  VARCHAR(512) NOT NULL DEFAULT '',
    lease_token BIGINT       NOT NULL DEFAULT 0 COMMENT '每被拿起来一次加一；写结果时带着它，晚到的旧进程写不进去',
    expires_at  DATETIME(6)  NOT NULL COMMENT '等审批的截止时刻',
    due_at      DATETIME(6)  NULL COMMENT '什么时候该被处理进程拿起来；终态为 NULL',
    created_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    KEY idx_due (due_at)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

-- 状态变化的流水，只追加，和状态的更新在同一个事务里写。Temporal 的事件历史是白送的，手写的要自己留。
CREATE TABLE remediation_event (
    seq         BIGINT       NOT NULL AUTO_INCREMENT,
    id          VARCHAR(64)  CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
    from_status TINYINT      NOT NULL COMMENT '0 表示新建',
    to_status   TINYINT      NOT NULL,
    note        VARCHAR(512) NOT NULL DEFAULT '',
    created_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (seq),
    KEY idx_id (id, seq)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

-- +goose Down
DROP TABLE remediation_event;
DROP TABLE remediation;
