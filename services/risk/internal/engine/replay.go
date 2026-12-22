package engine

import (
	"errors"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/services/risk/internal/expr"
)

// Outcome 是回放时一条规则对一条历史记录的结果。
type Outcome uint8

// 回放的结果。
const (
	// OutcomeMiss：能求值，没命中。
	OutcomeMiss Outcome = iota + 1
	// OutcomeHit：能求值，命中。
	OutcomeHit
	// OutcomeMissing：规则读的特征里有记录上没有的，求不了值。两种来历分不开：当时的规则集没有这个计数
	// （新规则用了新计数，历史上没有它的数），或者当时请求没有那个维度、依赖不可用。
	OutcomeMissing
	// OutcomeError：求值出错（除以 0 之类）。
	OutcomeError
)

// ReplayRule 是一条规则回放一条记录的结果。
type ReplayRule struct {
	ID      string
	Action  riskv1.Decision
	Outcome Outcome
	// Enforced 表示按规则集里写的模式和灰度，这条规则对这个用户是生效的（不是观察）。
	Enforced bool
}

// ReplayResult 是一条历史记录在这个规则集下的结果。Rules 指向工作区里的内存，下一次 Replay 之前有效。
type ReplayResult struct {
	Rules []ReplayRule
	// AsWritten 是按规则集里写的模式和灰度得到的决策：发布它之后会怎样。
	AsWritten riskv1.Decision
	// AllEnforced 是假设所有没关的规则都全量生效得到的决策：观察期结束、灰度放到 100% 之后会怎样。
	AllEnforced riskv1.Decision
}

// Replay 用一条历史决策记下来的特征给这个规则集求值（设计文档 9b 第 3 节）。不碰 Redis、不查名单：
// 特征全部来自记录。记录上没有的特征就是没有，读到它的规则算 OutcomeMissing，不当成 0。
//
// 名字对得上但类型对不上的特征（规则集改过一个特征的类型）按没有算。
//
// 它回答的是“这些请求原样再来一遍，新规则会怎么判”，不是“当时换成新规则会发生什么”：
// 被新规则拦下的请求不会再让后面的计数加一，这个连锁反应回放不出来。
func (s *Set) Replay(sc *Scratch, scene riskv1.Scene, userID int64, feats []*riskv1.Feature) ReplayResult {
	res := ReplayResult{AsWritten: riskv1.Decision_DECISION_PASS, AllEnforced: riskv1.Decision_DECISION_PASS}
	sc.vals.Reset()
	sc.replay = sc.replay[:0]
	if !validScene(scene) {
		return res
	}
	v := sc.vals
	for _, f := range feats {
		slot, typ, ok := s.schema.Lookup(f.GetName())
		if !ok {
			continue
		}
		switch x := f.GetValue().(type) {
		case *riskv1.Feature_IntValue:
			if typ == expr.TypeInt {
				v.SetInt(slot, x.IntValue)
			}
		case *riskv1.Feature_StringValue:
			if typ == expr.TypeString {
				v.SetString(slot, x.StringValue)
			}
		case *riskv1.Feature_BoolValue:
			if typ == expr.TypeBool {
				v.SetBool(slot, x.BoolValue)
			}
		}
	}
	for i := range s.scenes[scene].rules {
		r := &s.scenes[scene].rules[i]
		rr := ReplayRule{ID: r.id, Action: r.action, Enforced: !r.shadow && inRollout(userID, r.seed, r.rollout)}
		hit, err := r.prog.Eval(v)
		switch {
		case errors.Is(err, expr.ErrMissing):
			rr.Outcome = OutcomeMissing
		case err != nil:
			rr.Outcome = OutcomeError
		case hit:
			rr.Outcome = OutcomeHit
			res.AllEnforced = max(res.AllEnforced, r.action)
			if rr.Enforced {
				res.AsWritten = max(res.AsWritten, r.action)
			}
		default:
			rr.Outcome = OutcomeMiss
		}
		sc.replay = append(sc.replay, rr)
	}
	res.Rules = sc.replay
	return res
}
