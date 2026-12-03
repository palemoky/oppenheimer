// Package storeindex 放“附近的门店”的几种实现（设计文档 10a 第 4 节，ADR-0046）。
//
// 所有实现都是同样的两步：
//
//  1. 用各自的索引取出候选：一个保证盖住整个圆、但比圆大的集合。
//  2. 对每个候选算真实的球面距离，去掉圆外的，按距离排序，截断到 limit（本文件的 rank）。
//
// 索引只决定第 1 步取出多少候选、花多少时间；第 2 步是公用的。所以只要候选集盖住了圆，
// 各种实现的结果逐项相同，对拍测试查的就是这一条。
package storeindex

import (
	"cmp"
	"context"
	"slices"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
)

// 查询参数的上限（设计文档 10a 第 2 节）。超出的在 service 层就被拒绝，实现可以假定参数在范围内。
const (
	MaxRadiusM = 10_000
	MaxLimit   = 100
)

// Hit 是结果里的一家门店。
type Hit struct {
	StoreID    int64
	MerchantID int64
	Pos        geo.Point
	// DistanceM 是到查询点的球面距离，米。
	DistanceM float64
}

// Result 是一次查询的结果。
type Result struct {
	// Hits 按距离升序，距离相同的按门店号升序，最多 limit 个。
	Hits []Hit
	// Candidates 是索引取出的候选数（过滤之前）。它和 len(Hits) 的差距就是这种索引“多取了多少”，
	// 基准和指标都看它。
	Candidates int
}

// Index 是“附近的门店”的一种实现。
type Index interface {
	// Name 是实现的名字，用在指标的标签、基准和测试的名字里。
	Name() string
	// Nearby 返回以 center 为圆心、radiusM 以内的门店。恰好在半径上的算在内。
	Nearby(ctx context.Context, center geo.Point, radiusM float64, limit int) (Result, error)
}

// Candidate 是索引取出的一家候选门店：还不知道在不在圆里。
type Candidate struct {
	StoreID    int64
	MerchantID int64
	Pos        geo.Point
}

// rank 是所有实现公用的第 2 步：算距离、过滤、排序、截断。
//
// 距离一律用 geo.Haversine 现算，不用存储给的距离：MySQL 和 Redis 用的地球半径和这里的不一样（见 geo.EarthRadiusM），
// 用它们的数，边界上的门店在不同的实现里会一个算在内、一个算在外。
func rank(center geo.Point, radiusM float64, limit int, candidates []Candidate) Result {
	hits := make([]Hit, 0, min(len(candidates), 256))
	for _, c := range candidates {
		d := geo.Haversine(center, c.Pos)
		if d <= radiusM {
			hits = append(hits, Hit{StoreID: c.StoreID, MerchantID: c.MerchantID, Pos: c.Pos, DistanceM: d})
		}
	}
	// 全部排序再截断。圆里最多几千家门店，排序是几十微秒的事，比取候选的那次查询小两个数量级，
	// 不值得为它写一个只留前 limit 个的堆。
	slices.SortFunc(hits, func(a, b Hit) int {
		return cmp.Or(cmp.Compare(a.DistanceM, b.DistanceM), cmp.Compare(a.StoreID, b.StoreID))
	})
	if len(hits) > limit {
		hits = hits[:limit]
	}
	return Result{Hits: hits, Candidates: len(candidates)}
}
