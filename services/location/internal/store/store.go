// Package store 是 location 服务的 SQL 访问层。
//
// 每个方法对应一条或一组语句，只负责把结果翻译成 Go 值。门店表上由坐标算出来的三列
// （geohash、h3_cell、pos）在这里统一算好再写，调用方只给坐标，三列不会和坐标对不上。
package store

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"fmt"
	"slices"
	"strings"

	"github.com/uber/h3-go/v4"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
)

const (
	// GeoHashPrecision 是 stores.geohash 的长度，和迁移文件里的 CHAR(10) 一致。
	// 查询用的前缀不会比它长（geo.Cover 的 maxPrecision 传这个数）。
	GeoHashPrecision = 10

	// H3Resolution 是 stores.h3_cell 的分辨率。9 级的六边形边长约 200 米。
	H3Resolution = 9

	// insertBatch 是一条多行 INSERT 的行数。一行最多 9 个占位符，1000 行离预处理语句 65535 个占位符的上限还远。
	insertBatch = 1000

	// boxCells 是按矩形查门店时最多用多少个 GeoHash 前缀，每个前缀是索引上的一段范围。
	// 32 正好是一个字符的全部格子，所以再大的矩形也有一档放得下。
	boxCells = 32
)

// Store 是 stores 表的一行里由调用方给的部分。
type Store struct {
	ID         int64
	MerchantID int64
	CityID     int32
	Pos        geo.Point
}

// Zone 是一家门店的配送范围。Vertices 是多边形的顶点，首尾不重复。
type Zone struct {
	StoreID  int64
	Vertices []geo.Point
}

// Rider 是 riders 表的一行。
type Rider struct {
	ID     int64
	CityID int32
}

// DB 包着连接池。
type DB struct {
	db *sql.DB
}

// New 创建访问层。
func New(db *sql.DB) *DB { return &DB{db: db} }

// H3Cell 返回坐标所在的 H3 格子（分辨率 H3Resolution）。
func H3Cell(p geo.Point) (h3.Cell, error) {
	c, err := h3.LatLngToCell(h3.NewLatLng(p.Lat, p.Lng), H3Resolution)
	if err != nil {
		return 0, fmt.Errorf("h3 cell of %+v: %w", p, err)
	}
	return c, nil
}

// UpsertStores 写入门店，已存在的门店号整行覆盖。重复执行的结果相同。
func (d *DB) UpsertStores(ctx context.Context, stores []Store) error {
	for batch := range slices.Chunk(stores, insertBatch) {
		var sb strings.Builder
		sb.WriteString("INSERT INTO stores (id, merchant_id, city_id, lat, lng, geohash, h3_cell, pos) VALUES ")
		args := make([]any, 0, len(batch)*9)
		for i, s := range batch {
			if !s.Pos.Valid() {
				return fmt.Errorf("store %d: invalid position %+v", s.ID, s.Pos)
			}
			cell, err := H3Cell(s.Pos)
			if err != nil {
				return fmt.Errorf("store %d: %w", s.ID, err)
			}
			if i > 0 {
				sb.WriteByte(',')
			}
			// POINT(x, y) 的 x 是经度、y 是纬度；ST_SRID 只是贴上坐标系的编号，不调换两个数。
			// 实测过：这样写进去的点 ST_Latitude 取出来是纬度。用 WKT（'POINT(31.2 121.4)'）的话，
			// SRID 4326 规定的顺序是纬度在前，和这里相反，两种写法混用是这一列最容易出的错。
			sb.WriteString("(?, ?, ?, ?, ?, ?, ?, ST_SRID(POINT(?, ?), 4326))")
			args = append(args, s.ID, s.MerchantID, s.CityID, s.Pos.Lat, s.Pos.Lng,
				geo.Encode(s.Pos, GeoHashPrecision), int64(cell), s.Pos.Lng, s.Pos.Lat)
		}
		sb.WriteString(` AS new ON DUPLICATE KEY UPDATE merchant_id = new.merchant_id, city_id = new.city_id,
			lat = new.lat, lng = new.lng, geohash = new.geohash, h3_cell = new.h3_cell, pos = new.pos`)
		if _, err := d.db.ExecContext(ctx, sb.String(), args...); err != nil {
			return fmt.Errorf("upsert %d stores: %w", len(batch), err)
		}
	}
	return nil
}

// UpsertRiders 写入骑手，已存在的骑手号只更新城市。
func (d *DB) UpsertRiders(ctx context.Context, riders []Rider) error {
	for batch := range slices.Chunk(riders, insertBatch) {
		var sb strings.Builder
		sb.WriteString("INSERT INTO riders (id, city_id) VALUES ")
		args := make([]any, 0, len(batch)*2)
		for i, r := range batch {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString("(?, ?)")
			args = append(args, r.ID, r.CityID)
		}
		sb.WriteString(" AS new ON DUPLICATE KEY UPDATE city_id = new.city_id")
		if _, err := d.db.ExecContext(ctx, sb.String(), args...); err != nil {
			return fmt.Errorf("upsert %d riders: %w", len(batch), err)
		}
	}
	return nil
}

// PutZones 写入或替换一批门店的配送范围，返回这一批里最大的变更序号。
//
// 一批一个事务。事务开头在 zone_version_seq 上取一段连续的序号，行锁持有到提交，
// 所以序号的顺序就是提交的顺序（为什么必须这样，见迁移文件里 zone_version_seq 的注释）。
//
// 这里只检查“是不是多边形”（至少 3 个合法的点）；是不是自相交由调用方在这之前检查。
func (d *DB) PutZones(ctx context.Context, zones []Zone) (maxVersion int64, err error) {
	for batch := range slices.Chunk(zones, insertBatch) {
		err := mysqlx.InTx(ctx, d.db, func(tx *sql.Tx) error {
			n := int64(len(batch))
			if _, err := tx.ExecContext(ctx, "UPDATE zone_version_seq SET version = version + ? WHERE id = 1", n); err != nil {
				return fmt.Errorf("allocate zone versions: %w", err)
			}
			var last int64
			if err := tx.QueryRowContext(ctx, "SELECT version FROM zone_version_seq WHERE id = 1").Scan(&last); err != nil {
				return fmt.Errorf("read zone version: %w", err)
			}
			first := last - n + 1

			var sb strings.Builder
			sb.WriteString("INSERT INTO delivery_zones (store_id, version, vertices, min_lat, max_lat, min_lng, max_lng) VALUES ")
			args := make([]any, 0, len(batch)*7)
			for i, z := range batch {
				box, err := zoneBox(z)
				if err != nil {
					return err
				}
				vertices, err := encodeVertices(z.Vertices)
				if err != nil {
					return fmt.Errorf("zone of store %d: %w", z.StoreID, err)
				}
				if i > 0 {
					sb.WriteByte(',')
				}
				sb.WriteString("(?, ?, ?, ?, ?, ?, ?)")
				args = append(args, z.StoreID, first+int64(i), vertices, box.MinLat, box.MaxLat, box.MinLng, box.MaxLng)
			}
			sb.WriteString(` AS new ON DUPLICATE KEY UPDATE version = new.version, vertices = new.vertices,
				min_lat = new.min_lat, max_lat = new.max_lat, min_lng = new.min_lng, max_lng = new.max_lng`)
			if _, err := tx.ExecContext(ctx, sb.String(), args...); err != nil {
				return fmt.Errorf("upsert %d zones: %w", len(batch), err)
			}
			maxVersion = last
			return nil
		})
		if err != nil {
			return 0, err
		}
	}
	return maxVersion, nil
}

// zoneBox 返回多边形的外接矩形。
//
// 配送范围只有几公里，这里不处理跨 180 度经线的多边形：那样的外接矩形要用“最小经度大于最大经度”来表示，
// 判断的代码也要跟着分情况。模拟的城市都不在那条线上；真有这样的范围时，按最小、最大经度算出来的矩形会绕地球一圈，
// 宽度超过 180 度，在这里拒绝。
func zoneBox(z Zone) (geo.Box, error) {
	if len(z.Vertices) < 3 {
		return geo.Box{}, fmt.Errorf("zone of store %d: %d vertices, need at least 3", z.StoreID, len(z.Vertices))
	}
	first := z.Vertices[0]
	box := geo.Box{MinLat: first.Lat, MaxLat: first.Lat, MinLng: first.Lng, MaxLng: first.Lng}
	for _, v := range z.Vertices {
		if !v.Valid() {
			return geo.Box{}, fmt.Errorf("zone of store %d: invalid vertex %+v", z.StoreID, v)
		}
		box.MinLat, box.MaxLat = min(box.MinLat, v.Lat), max(box.MaxLat, v.Lat)
		box.MinLng, box.MaxLng = min(box.MinLng, v.Lng), max(box.MaxLng, v.Lng)
	}
	if box.MaxLng-box.MinLng > 180 {
		return geo.Box{}, fmt.Errorf("zone of store %d: spans the antimeridian, not supported", z.StoreID)
	}
	return box, nil
}

// encodeVertices 把顶点编成 [[lat, lng], ...]。
func encodeVertices(vs []geo.Point) (string, error) {
	pairs := make([][2]float64, len(vs))
	for i, v := range vs {
		pairs[i] = [2]float64{v.Lat, v.Lng}
	}
	b, err := json.Marshal(pairs)
	if err != nil {
		return "", fmt.Errorf("encode vertices: %w", err)
	}
	return string(b), nil
}

// DecodeVertices 是 encodeVertices 的逆运算，读配送范围时用。
func DecodeVertices(raw []byte) ([]geo.Point, error) {
	var pairs [][2]float64
	if err := json.Unmarshal(raw, &pairs); err != nil {
		return nil, fmt.Errorf("decode vertices: %w", err)
	}
	vs := make([]geo.Point, len(pairs))
	for i, p := range pairs {
		vs[i] = geo.Point{Lat: p[0], Lng: p[1]}
	}
	return vs, nil
}

// Counts 是三张表的行数，给造数工具和启动日志用。
type Counts struct {
	Stores, Zones, Riders int64
	// ZoneVersion 是配送范围当前的变更序号。
	ZoneVersion int64
}

// Count 数三张表的行数。
func (d *DB) Count(ctx context.Context) (Counts, error) {
	var c Counts
	err := d.db.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM stores), (SELECT COUNT(*) FROM delivery_zones), (SELECT COUNT(*) FROM riders),
		(SELECT version FROM zone_version_seq WHERE id = 1)`).Scan(&c.Stores, &c.Zones, &c.Riders, &c.ZoneVersion)
	if err != nil {
		return Counts{}, fmt.Errorf("count rows: %w", err)
	}
	return c, nil
}

// ZoneRow 是 delivery_zones 的一行。
type ZoneRow struct {
	StoreID  int64
	Version  int64
	Vertices []geo.Point
	// MerchantID 是这家门店所属的商家（stores.merchant_id，写入后不改）。门店表里没有这家门店时是 0。
	MerchantID int64
}

// ZonesAfter 返回变更序号大于 after 的配送范围，按序号升序，最多 limit 行。
//
// 增量拉取靠的是“提交的顺序和序号的顺序一致”（PutZones 保证的）：读到序号 n 的时候，
// 所有小于 n 的变更都已经提交、都在这次或者之前的结果里，所以调用方可以放心地把水位推到 n。
func (d *DB) ZonesAfter(ctx context.Context, after int64, limit int) ([]ZoneRow, error) {
	rows, err := d.db.QueryContext(ctx,
		`SELECT z.store_id, z.version, z.vertices, IFNULL(s.merchant_id, 0)
		   FROM delivery_zones z LEFT JOIN stores s ON s.id = z.store_id
		  WHERE z.version > ? ORDER BY z.version LIMIT ?`, after, limit)
	if err != nil {
		return nil, fmt.Errorf("query zones after version %d: %w", after, err)
	}
	defer rows.Close()
	var out []ZoneRow
	for rows.Next() {
		var z ZoneRow
		var raw []byte
		if err := rows.Scan(&z.StoreID, &z.Version, &raw, &z.MerchantID); err != nil {
			return nil, fmt.Errorf("scan zone: %w", err)
		}
		if z.Vertices, err = DecodeVertices(raw); err != nil {
			return nil, fmt.Errorf("zone of store %d (version %d): %w", z.StoreID, z.Version, err)
		}
		out = append(out, z)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read zones after version %d: %w", after, err)
	}
	return out, nil
}

// CityIDs 返回出现在门店或骑手表里的全部城市号，升序。
func (d *DB) CityIDs(ctx context.Context) ([]int32, error) {
	rows, err := d.db.QueryContext(ctx, "SELECT city_id FROM stores UNION SELECT city_id FROM riders ORDER BY city_id")
	if err != nil {
		return nil, fmt.Errorf("query city ids: %w", err)
	}
	defer rows.Close()
	var out []int32
	for rows.Next() {
		var id int32
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan city id: %w", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read city ids: %w", err)
	}
	return out, nil
}

// StoresInBox 返回一个城市在矩形里（含边）的门店，最多 limit 家，顺序不保证。给运维地图用（ADR-0085）。
// box 必须是合法的、不跨 180 度经线的。
func (d *DB) StoresInBox(ctx context.Context, cityID int32, box geo.Box, limit int) ([]Store, error) {
	query, args := storesInBoxQuery(cityID, box, limit)
	rows, err := d.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query stores in box: %w", err)
	}
	defer rows.Close()
	var out []Store
	for rows.Next() {
		var s Store
		if err := rows.Scan(&s.ID, &s.MerchantID, &s.CityID, &s.Pos.Lat, &s.Pos.Lng); err != nil {
			return nil, fmt.Errorf("scan store: %w", err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read stores in box: %w", err)
	}
	return out, nil
}

// storesInBoxQuery 返回 StoresInBox 的 SQL 和参数。单独拿出来是为了在测试里 EXPLAIN 同一条语句。
//
// 用 GeoHash 的前缀而不是 pos 上的空间索引：lat、lng 就在这个索引里，不在矩形里的候选不用回表就能去掉；
// 空间索引每一行要做球面上的计算，而且宽的视野要拆成几个多边形（见 storeindex.MySQLSpatial）。
// city_id 不在索引里，要回表才能比，但只有落在矩形里的行才回表，够 limit 家就停。
func storesInBoxQuery(cityID int32, box geo.Box, limit int) (string, []any) {
	prefixes := geo.CoverBox(box, boxCells, GeoHashPrecision)
	args := make([]any, 0, len(prefixes)+6)
	for _, p := range prefixes {
		// 前缀只由 GeoHash 的 32 个字符组成，没有 LIKE 的通配符，不用转义。
		args = append(args, p+"%")
	}
	args = append(args, box.MinLat, box.MaxLat, box.MinLng, box.MaxLng, cityID, limit)
	// FORCE INDEX 的理由同 storeindex.GeoHash：该走哪个索引是确定的，不让优化器按统计信息去猜。
	return `SELECT id, merchant_id, city_id, lat, lng FROM stores FORCE INDEX (idx_stores_geohash_cover)
		WHERE (geohash LIKE ?` + strings.Repeat(" OR geohash LIKE ?", len(prefixes)-1) + `)
		  AND lat BETWEEN ? AND ? AND lng BETWEEN ? AND ? AND city_id = ? LIMIT ?`, args
}
