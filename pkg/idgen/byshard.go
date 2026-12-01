package idgen

import (
	"errors"
	"fmt"
)

// ByShard 按分片键从几个发号器里选一个来发号：给哪个库的用户发号，就用从那个库租来的节点号（ADR-0053）。
//
// 为什么这样分：节点号的租约续不上时发号器停发（ErrLeaseExpired）。只有一个发号器、租约放在一个库上时，
// 那个库不在，所有用户的下单都停，哪怕他们的订单要落的是别的库。按库各租一个之后，一个库不在只停它自己的
// 用户，而这些用户的订单本来也落不了库：发号和落库的故障域对齐了。
//
// 唯一性：每个发号器的节点号各不相同（各库的租约表管互不重叠的一段），所以它们发的号不会相同；
// 单个发号器自己的保证不变。
type ByShard struct {
	gens []*Generator
	pick func(shardKey int64) int
}

// NewByShard 返回按 pick(shardKey) 选发号器的 ByShard。pick 必须是纯函数，返回 [0, len(gens)) 里的下标。
func NewByShard(gens []*Generator, pick func(shardKey int64) int) (*ByShard, error) {
	if len(gens) == 0 || pick == nil {
		return nil, errors.New("idgen: ByShard needs at least one generator and a pick function")
	}
	seen := make(map[int64]int, len(gens))
	for i, g := range gens {
		if g == nil {
			return nil, fmt.Errorf("idgen: generator %d is nil", i)
		}
		if j, dup := seen[g.WorkerID()]; dup {
			return nil, fmt.Errorf("idgen: generators %d and %d share worker id %d", j, i, g.WorkerID())
		}
		seen[g.WorkerID()] = i
	}
	return &ByShard{gens: gens, pick: pick}, nil
}

// Next 用 shardKey 所在分片的发号器生成一个 ID。
func (s *ByShard) Next(shardKey int64) (int64, error) {
	i := s.pick(shardKey)
	if i < 0 || i >= len(s.gens) {
		return 0, fmt.Errorf("idgen: shard key %d maps to generator %d, have %d", shardKey, i, len(s.gens))
	}
	return s.gens[i].Next(shardKey)
}
