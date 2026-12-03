-- +goose Up

-- 门店。一张表带三种空间索引用的列，几种做法对着同一份数据比（设计文档 10a 第 3、4 节，ADR-0046）。
-- lat、lng 是事实，geohash、h3_cell、pos 都是由它们算出来的，写入时一起算好（internal/store）。
CREATE TABLE stores (
    id          BIGINT          NOT NULL,
    merchant_id BIGINT          NOT NULL,
    city_id     INT             NOT NULL,
    lat         DOUBLE          NOT NULL COMMENT 'WGS84 纬度，度',
    lng         DOUBLE          NOT NULL COMMENT 'WGS84 经度，度',
    -- 10 位的格子约 1.2 米乘 0.6 米，比任何查询用到的前缀都长。
    -- ascii_bin：前缀查询（LIKE 'abcde%'）按字节比较才能走索引的范围扫描，也不需要大小写折叠。
    geohash     CHAR(10) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT 'GeoHash，10 位',
    -- 固定存分辨率 9 的格子（边长约 200 米）。更粗的分辨率查询时换算成这一列上的范围，见 internal/storeindex 的 H3 实现。
    h3_cell     BIGINT UNSIGNED NOT NULL COMMENT 'H3 格子编号，分辨率 9',
    -- 空间索引要求列 NOT NULL 并且带 SRID，否则优化器不用它。
    pos         POINT           NOT NULL SRID 4326 COMMENT '同一个位置，给 MySQL 空间索引用',
    created_at  DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at  DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    -- GeoHash 前缀查询实际用的索引，把查询要的列都带上（主键 id 本来就在二级索引的叶子里）。
    -- 只有 geohash 一列的索引每命中一行要回主键索引取一次坐标（回表）。商圈里一次查询的候选占全表的三成，
    -- 实测 2.9 万行候选：覆盖索引 3.9 毫秒，回表 14.9 毫秒，比全表扫描（12.5 毫秒）还慢，
    -- 所以没有覆盖索引时优化器在商圈里会放弃索引、直接扫全表。代价是索引更大（10 万家门店分批写入后 10.0 MB 对 4.7 MB；
    -- 在已有数据上一次建出来是 5.5 MB 对 4.5 MB），门店搬家多维护一个索引。
    KEY idx_stores_geohash_cover (geohash, lat, lng, merchant_id),
    -- 只留作对比（基准里量回表的代价），服务不用它。
    KEY idx_stores_geohash (geohash),
    -- 和 geohash 的覆盖索引一样带上查询要的列。第一轮基准里它只有 h3_cell 一列，H3 的延迟和“回表的 GeoHash”几乎一样，
    -- 量到的是回表，不是 H3（ADR-0046 的“实测”）。
    KEY idx_stores_h3_cell (h3_cell, lat, lng, merchant_id),
    SPATIAL KEY idx_stores_pos (pos),
    CONSTRAINT chk_stores_lat CHECK (lat BETWEEN -90 AND 90),
    CONSTRAINT chk_stores_lng CHECK (lng BETWEEN -180 AND 180)
) ENGINE = InnoDB;

-- 配送范围的变更序号，只有一行。
--
-- 服务按“version 大于我上次见到的”增量拉取配送范围，这要求**提交的顺序和序号的顺序一致**。
-- 序号如果用 MAX(version)+1 或者自增列来取，两个并发的事务可能这样交错：甲拿到 5、乙拿到 6、乙先提交。
-- 这时拉取的一方看到 6，把水位推到 6；甲随后提交的 5 永远不会再被拉到，这个副本上那家门店的范围一直是旧的。
-- 所以改配送范围的事务先 UPDATE 这一行取号，行锁一直持有到提交：拿到 5 的事务提交之前，没有人能拿到 6。
-- 代价是配送范围的写入全部串行，它本来就是低频的管理操作。
CREATE TABLE zone_version_seq (
    id      TINYINT NOT NULL,
    version BIGINT  NOT NULL,
    PRIMARY KEY (id),
    CONSTRAINT chk_zone_version_seq_single CHECK (id = 1)
) ENGINE = InnoDB;

INSERT INTO zone_version_seq (id, version) VALUES (1, 0);

-- 门店的配送范围，一个门店一个多边形。
-- version 是全表单调递增的变更序号（不是每个门店各自从 1 数），从 zone_version_seq 取。
CREATE TABLE delivery_zones (
    store_id    BIGINT      NOT NULL,
    version     BIGINT      NOT NULL COMMENT '全表递增的变更序号',
    -- [[lat, lng], ...]，不重复首尾的点。入库前校验过：至少 3 个点、不自相交。
    vertices    JSON        NOT NULL,
    -- 外接矩形。判断时先用它挡掉大部分不在范围里的点。
    min_lat     DOUBLE      NOT NULL,
    max_lat     DOUBLE      NOT NULL,
    min_lng     DOUBLE      NOT NULL,
    max_lng     DOUBLE      NOT NULL,
    updated_at  DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (store_id),
    UNIQUE KEY uk_delivery_zones_version (version)
) ENGINE = InnoDB;

-- 骑手只有身份，位置不进 MySQL（每秒上万次、很快过时的数据，在 Redis 里只留最新值）。
CREATE TABLE riders (
    id          BIGINT      NOT NULL,
    city_id     INT         NOT NULL,
    status      TINYINT     NOT NULL DEFAULT 1 COMMENT '1 ACTIVE, 2 DISABLED',
    created_at  DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    KEY idx_riders_city (city_id)
) ENGINE = InnoDB;

-- +goose Down
DROP TABLE riders;
DROP TABLE delivery_zones;
DROP TABLE zone_version_seq;
DROP TABLE stores;
