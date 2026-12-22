// Package engine 把一个规则集（计数的声明加规则）编译成可以直接求值的形状，并对一次请求求值。
//
// 规则集是一个整体（ADR-0075）：Compile 要么整套成功，要么报错、什么都不产生。编译出来的 Set 不可变，
// 多个 goroutine 同时用；换规则集就是换一个 *Set 的指针（见 Holder）。
//
// 一次决策分三步，中间那一步的 I/O 由调用方做，这个包不碰 Redis：
//
//	set.Prepare(scratch, in)      // 填好请求自带的特征，算出这个场景要动哪些计数（scratch.Ops）
//	counters.Apply(..., scratch.Ops, scratch.Out)   // 调用方：一条管道
//	set.Decide(scratch, in, countersOK)             // 填计数、逐条求值、取最严的
//
// 取不到的特征不填。规则读到没填的特征时被跳过，不把缺的值当 0：当成 0 等于悄悄放行。
package engine

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"hash/fnv"
	"regexp"
	"strconv"
	"time"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/services/risk/internal/expr"
	"github.com/palemoky/oppenheimer/services/risk/internal/window"
)

// 上限。规则集是人写的，超过这些数多半是写错了；它们也限定了一次决策最坏的代价。
const (
	MaxRules    = 500
	MaxCounters = 64
	// MaxSourceBytes 是规则集 JSON 的大小上限。
	MaxSourceBytes = 1 << 20
)

// Dim 是计数和名单的维度：按什么来数。
type Dim uint8

// 四个维度。数值和 list.Dim、list_entry.dim 一致。
const (
	DimUser    Dim = iota + 1 // 用户号
	DimDevice                 // 客户端自报的设备号
	DimIP                     // gateway 认定的客户端地址
	DimAddress                // 收货地址的键
)

var dimNames = map[string]Dim{"user": DimUser, "device": DimDevice, "ip": DimIP, "address": DimAddress}

var sceneNames = map[string]riskv1.Scene{
	"order_submit": riskv1.Scene_SCENE_ORDER_SUBMIT,
	"coupon_claim": riskv1.Scene_SCENE_COUPON_CLAIM,
	"pay":          riskv1.Scene_SCENE_PAY,
}

// numScenes 是按场景下标的数组的长度（场景的枚举值从 1 起，0 不用）。
const numScenes = 4

// SetSource 是规则集的源：rule_set 表里 content 那一列的 JSON。
type SetSource struct {
	Counters []CounterSource `json:"counters"`
	Rules    []RuleSource    `json:"rules"`
}

// CounterSource 声明一个滑动窗口计数。Name 就是规则里用的特征名。
type CounterSource struct {
	Name string `json:"name"`
	// Kind 是 "count"（次数）或 "distinct"（不同的个数）。
	Kind string `json:"kind"`
	// Dim 是按什么来数：user、device、ip、address。
	Dim string `json:"dim"`
	// Member 只用于 distinct：数的是哪个维度上不同的值。比如 Dim=device、Member=user 是“这台设备上有几个账号”。
	Member string `json:"member,omitempty"`
	// Scenes 是哪些场景的请求会让它加一。别的场景的规则也可以读它，只是不加。
	Scenes []string `json:"scenes,omitempty"`
	// Events 是哪些业务事件会让它加一（events.go 里的名字，比如 "order.closed"）。和 Scenes 只能有一个。
	// 事件喂的计数只能是 Dim=user 的 distinct，Member 是 "order" 或 "payment"：见 compileEventCounter。
	Events []string `json:"events,omitempty"`
	// Window 是窗口的长度，time.ParseDuration 的写法（"1m"、"10m"、"1h"）。
	Window  string `json:"window"`
	Buckets int    `json:"buckets"`
}

// RuleSource 是一条规则。
type RuleSource struct {
	ID    string `json:"id"`
	Scene string `json:"scene"`
	// Expr 是条件，结果为真算命中。语言见 internal/expr。
	Expr string `json:"expr"`
	// Action 是 "reject" 或 "verify"。
	Action string `json:"action"`
	// Reason 是原因码，大写字母、数字、下划线。它会进指标的标签，所以是规则集里有限的几个，不能拼进变化的值。
	Reason string `json:"reason"`
	// Mode 是 "off"、"shadow"（只留痕）、"enforce"。
	Mode string `json:"mode"`
	// Rollout 是灰度的百分比，只对 enforce 有意义；没写是 100。落在比例之外的用户按 shadow 算。
	Rollout *int `json:"rollout,omitempty"`
}

// 请求自带的特征。名字是给写规则的人看的契约，改名等于让已有的规则集编译不过。
const (
	FeatUserID       = "req.user_id"
	FeatItemQuantity = "req.item_quantity"
	FeatCouponCount  = "req.coupon_count"
	FeatBatchID      = "req.batch_id"
	FeatDeviceID     = "req.device_id"
	FeatClientIP     = "req.client_ip"
	FeatHasDevice    = "req.has_device"
	FeatHasAddress   = "req.has_address"
	FeatListBlack    = "list.black"
	FeatListGrey     = "list.grey"
)

// builtins 的次序就是下标的次序，后面接计数。
var builtins = []expr.Field{
	{Name: FeatUserID, Type: expr.TypeInt},
	{Name: FeatItemQuantity, Type: expr.TypeInt},
	{Name: FeatCouponCount, Type: expr.TypeInt},
	{Name: FeatBatchID, Type: expr.TypeInt},
	{Name: FeatDeviceID, Type: expr.TypeString},
	{Name: FeatClientIP, Type: expr.TypeString},
	{Name: FeatHasDevice, Type: expr.TypeBool},
	{Name: FeatHasAddress, Type: expr.TypeBool},
	{Name: FeatListBlack, Type: expr.TypeBool},
	{Name: FeatListGrey, Type: expr.TypeBool},
}

const (
	slotUserID = iota
	slotItemQuantity
	slotCouponCount
	slotBatchID
	slotDeviceID
	slotClientIP
	slotHasDevice
	slotHasAddress
	slotListBlack
	slotListGrey
	numBuiltins
)

var (
	ruleIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,63}$`)
	reasonPattern = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,63}$`)
)

// Input 是一次请求里和决策有关的东西。
type Input struct {
	Scene        riskv1.Scene
	UserID       int64
	DeviceID     string
	ClientIP     string
	AddressKey   string
	ItemQuantity int64
	CouponCount  int64
	BatchID      int64
	// UserKey 是 UserID 的十进制，可以不填（Prepare 自己算）。
	UserKey string

	// ListsKnown 为假表示名单查不了（还没加载到），Black、Grey 不可信，读它们的规则跳过。
	ListsKnown bool
	Black      bool
	Grey       bool
}

// Hit 是一条命中的规则。
type Hit struct {
	RuleID string
	Action riskv1.Decision
	Mode   riskv1.RuleMode
	Reason string
}

// Result 是求值的结果。Hits、Skipped、Errored 指向 Scratch 里的缓冲，下一次 Prepare 之后失效。
type Result struct {
	Decision riskv1.Decision
	// Reason 是决定了结果的那条规则的原因码；通过时是空串。
	Reason string
	Hits   []Hit
	// Skipped 是因为特征取不到（计数或名单不可用）而没有求值的规则。有这样的规则时 Degraded 为真。
	// 因为请求本身没有那个维度（比如没带设备号）而不适用的规则不在里面。
	Skipped  []string
	Degraded bool
	// Errored 是求值时出了运行时错误（除以 0、溢出）的规则。它们按没命中算。
	Errored []string
}

// Scratch 是一次决策用的工作区，调用方放在 sync.Pool 里复用。它属于产生它的那个 Set：换了规则集之后
// 要用新的 Set 的 NewScratch 重新要。
type Scratch struct {
	set  *Set
	vals *expr.Values
	// Ops 是这次请求要动的计数，Prepare 填；调用方把它交给 window.Counters.Apply，结果写进 Out。
	Ops []window.Op
	Out []int64
	// uses[i] 是 Ops[i] 对应的计数。
	uses    []*counter
	hits    []Hit
	skipped []string
	errored []string
	replay  []ReplayRule
}

type counter struct {
	spec   window.Spec
	slot   int
	dim    Dim
	member Dim
	// incr[scene] 为真表示这个场景的请求让它加一。
	incr [numScenes]bool
	// events[e] 为真表示这种事件让它加一；eventMember 是数事件里的哪个编号。只有事件喂的计数才有。
	events      [numEvents]bool
	eventMember eventMember
}

type rule struct {
	id      string
	prog    *expr.Program
	action  riskv1.Decision
	reason  string
	shadow  bool
	rollout uint64
	// seed 是规则号的哈希，和用户号混在一起决定这个用户落不落在灰度里。
	seed uint64
}

type scene struct {
	// counters 是这个场景要动的计数：会加一的，加上这个场景的规则读到的。
	counters []*counter
	rules    []rule
}

// Set 是编译好的规则集。不可变。
type Set struct {
	version int64
	schema  *expr.Schema
	scenes  [numScenes]scene
	nRules  int
	// byEvent[e] 是这种事件要加一的计数。
	byEvent [numEvents][]*counter
}

// Version 是规则集的版本号。
func (s *Set) Version() int64 { return s.version }

// Schema 是这个规则集的特征表（请求自带的加计数），留痕时按它把特征值取出来。
func (s *Set) Schema() *expr.Schema { return s.schema }

// Parse 解析规则集的 JSON。不认识的字段是错误：拼错的字段名（比如 "rolout"）不能被悄悄忽略。
func Parse(content []byte) (SetSource, error) {
	if len(content) > MaxSourceBytes {
		return SetSource{}, fmt.Errorf("engine: rule set is %d bytes, limit %d", len(content), MaxSourceBytes)
	}
	var src SetSource
	if err := json.Unmarshal(content, &src, json.RejectUnknownMembers(true)); err != nil {
		return SetSource{}, fmt.Errorf("engine: parse rule set: %w", err)
	}
	return src, nil
}

// Compile 编译一个规则集。任何一处不对整套都不成立，错误里带着是哪个计数或哪条规则。
func Compile(version int64, src SetSource) (*Set, error) {
	if len(src.Counters) > MaxCounters {
		return nil, fmt.Errorf("engine: %d counters, limit %d", len(src.Counters), MaxCounters)
	}
	if len(src.Rules) > MaxRules {
		return nil, fmt.Errorf("engine: %d rules, limit %d", len(src.Rules), MaxRules)
	}

	fields := append([]expr.Field(nil), builtins...)
	counters := make([]*counter, 0, len(src.Counters))
	for i, cs := range src.Counters {
		c, err := compileCounter(cs)
		if err != nil {
			return nil, fmt.Errorf("engine: counter %d (%q): %w", i, cs.Name, err)
		}
		c.slot = len(fields)
		fields = append(fields, expr.Field{Name: cs.Name, Type: expr.TypeInt})
		counters = append(counters, c)
	}
	var byEvent [numEvents][]*counter
	for _, c := range counters {
		for e := range numEvents {
			if c.events[e] {
				byEvent[e] = append(byEvent[e], c)
			}
		}
	}
	// 名字重复（计数之间，或者计数和请求自带的特征之间）由 NewSchema 查出来。
	schema, err := expr.NewSchema(fields)
	if err != nil {
		return nil, fmt.Errorf("engine: %w", err)
	}

	set := &Set{version: version, schema: schema, nRules: len(src.Rules), byEvent: byEvent}
	// used[scene][slot] 记这个场景的规则读了哪些计数。
	var used [numScenes]map[int]bool
	seen := make(map[string]bool, len(src.Rules))
	for i, rs := range src.Rules {
		sc, r, off, err := compileRule(rs, schema)
		if err != nil {
			return nil, fmt.Errorf("engine: rule %d (%q): %w", i, rs.ID, err)
		}
		if seen[rs.ID] {
			return nil, fmt.Errorf("engine: rule %d: duplicate id %q", i, rs.ID)
		}
		seen[rs.ID] = true
		if off {
			// 关着的规则也要编译得过（否则打开它的那次发布才发现写错了），但不进求值的清单。
			continue
		}
		set.scenes[sc].rules = append(set.scenes[sc].rules, r)
		if used[sc] == nil {
			used[sc] = make(map[int]bool)
		}
		for _, slot := range r.prog.Deps() {
			used[sc][slot] = true
		}
	}
	for sc := 1; sc < numScenes; sc++ {
		for _, c := range counters {
			if c.incr[sc] || used[sc][c.slot] {
				set.scenes[sc].counters = append(set.scenes[sc].counters, c)
			}
		}
	}
	return set, nil
}

func compileCounter(cs CounterSource) (*counter, error) {
	if len(cs.Events) > 0 {
		return compileEventCounter(cs)
	}
	var kind window.Kind
	switch cs.Kind {
	case "count":
		kind = window.KindCount
	case "distinct":
		kind = window.KindDistinct
	default:
		return nil, fmt.Errorf("kind %q must be count or distinct", cs.Kind)
	}
	dim, ok := dimNames[cs.Dim]
	if !ok {
		return nil, fmt.Errorf("dim %q must be user, device, ip or address", cs.Dim)
	}
	c := &counter{dim: dim}
	if kind == window.KindDistinct {
		c.member, ok = dimNames[cs.Member]
		if !ok {
			return nil, fmt.Errorf("member %q must be user, device, ip or address", cs.Member)
		}
		if c.member == dim {
			return nil, errors.New("member must differ from dim: a key always has exactly one of itself")
		}
	} else if cs.Member != "" {
		return nil, errors.New("member is only for distinct counters")
	}
	if len(cs.Scenes) == 0 {
		return nil, errors.New("scenes is empty: nothing would ever increment it")
	}
	for _, name := range cs.Scenes {
		sc, ok := sceneNames[name]
		if !ok {
			return nil, fmt.Errorf("scene %q must be order_submit, coupon_claim or pay", name)
		}
		if c.incr[sc] {
			return nil, fmt.Errorf("scene %q listed twice", name)
		}
		c.incr[sc] = true
	}
	w, err := time.ParseDuration(cs.Window)
	if err != nil {
		return nil, fmt.Errorf("window %q: %w", cs.Window, err)
	}
	c.spec, err = window.NewSpec(cs.Name, kind, w, cs.Buckets)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func compileRule(rs RuleSource, schema *expr.Schema) (sc riskv1.Scene, r rule, off bool, err error) {
	if !ruleIDPattern.MatchString(rs.ID) {
		return 0, rule{}, false, fmt.Errorf("id must match %s", ruleIDPattern)
	}
	sc, ok := sceneNames[rs.Scene]
	if !ok {
		return 0, rule{}, false, fmt.Errorf("scene %q must be order_submit, coupon_claim or pay", rs.Scene)
	}
	r.id = rs.ID
	switch rs.Action {
	case "reject":
		r.action = riskv1.Decision_DECISION_REJECT
	case "verify":
		r.action = riskv1.Decision_DECISION_VERIFY
	default:
		return 0, rule{}, false, fmt.Errorf("action %q must be reject or verify", rs.Action)
	}
	if !reasonPattern.MatchString(rs.Reason) {
		return 0, rule{}, false, fmt.Errorf("reason %q must match %s", rs.Reason, reasonPattern)
	}
	r.reason = rs.Reason
	switch rs.Mode {
	case "off":
		off = true
	case "shadow":
		r.shadow = true
	case "enforce":
	default:
		return 0, rule{}, false, fmt.Errorf("mode %q must be off, shadow or enforce", rs.Mode)
	}
	r.rollout = 100
	if rs.Rollout != nil {
		if *rs.Rollout < 0 || *rs.Rollout > 100 {
			return 0, rule{}, false, fmt.Errorf("rollout %d must be in [0, 100]", *rs.Rollout)
		}
		r.rollout = uint64(*rs.Rollout)
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(rs.ID))
	r.seed = h.Sum64()
	r.prog, err = expr.Compile(rs.Expr, schema)
	if err != nil {
		return 0, rule{}, false, err
	}
	return sc, r, off, nil
}

// NewScratch 返回一个属于这个规则集的工作区。
func (s *Set) NewScratch() *Scratch {
	return &Scratch{
		set:  s,
		vals: expr.NewValues(s.schema),
		Ops:  make([]window.Op, 0, MaxCounters),
		Out:  make([]int64, MaxCounters),
		uses: make([]*counter, 0, MaxCounters),
	}
}

// Owns 报告工作区是不是这个规则集的。从池里拿出来的工作区可能是换规则集之前的，要先问这一句。
func (s *Set) Owns(sc *Scratch) bool { return sc != nil && sc.set == s }

// Values 是这次求值看到的特征，留痕用。Decide 之后读。
func (sc *Scratch) Values() *expr.Values { return sc.vals }

func validScene(s riskv1.Scene) bool { return s >= 1 && int(s) < numScenes }

// Prepare 填好请求自带的特征，并算出这个场景要动的计数（sc.Ops）。请求没有某个维度（没带设备号）时，
// 按那个维度的计数不在 Ops 里，对应的特征不填。
func (s *Set) Prepare(sc *Scratch, in *Input) {
	sc.vals.Reset()
	sc.Ops = sc.Ops[:0]
	sc.uses = sc.uses[:0]
	sc.hits = sc.hits[:0]
	sc.skipped = sc.skipped[:0]
	sc.errored = sc.errored[:0]

	v := sc.vals
	v.SetInt(slotUserID, in.UserID)
	v.SetInt(slotItemQuantity, in.ItemQuantity)
	v.SetInt(slotCouponCount, in.CouponCount)
	v.SetInt(slotBatchID, in.BatchID)
	v.SetString(slotDeviceID, in.DeviceID)
	v.SetString(slotClientIP, in.ClientIP)
	v.SetBool(slotHasDevice, in.DeviceID != "")
	v.SetBool(slotHasAddress, in.AddressKey != "")
	if in.ListsKnown {
		v.SetBool(slotListBlack, in.Black)
		v.SetBool(slotListGrey, in.Grey)
	}

	if !validScene(in.Scene) {
		return
	}
	// 用户号的十进制。调用方已经为查名单算过一遍时由它带进来（UserKey），省一次分配。
	userKey := in.UserKey
	if userKey == "" {
		userKey = strconv.FormatInt(in.UserID, 10)
	}
	dimValue := func(d Dim) string {
		switch d {
		case DimUser:
			return userKey
		case DimDevice:
			return in.DeviceID
		case DimIP:
			return in.ClientIP
		case DimAddress:
			return in.AddressKey
		}
		return ""
	}
	for _, c := range s.scenes[in.Scene].counters {
		key := dimValue(c.dim)
		if key == "" {
			continue
		}
		op := window.Op{Spec: c.spec, Key: key}
		if c.incr[in.Scene] {
			if c.spec.Kind == window.KindCount {
				op.Incr = 1
			} else {
				// 成员那个维度没有值时只读不加：比如没带设备号的请求不往“这个地址上有几台设备”里加东西。
				op.Member = dimValue(c.member)
			}
		}
		sc.Ops = append(sc.Ops, op)
		sc.uses = append(sc.uses, c)
	}
}

// Decide 求值。countersOK 为假表示 sc.Out 里没有可用的数（Redis 不可用），计数的特征都不填。
func (s *Set) Decide(sc *Scratch, in *Input, countersOK bool) Result {
	res := Result{Decision: riskv1.Decision_DECISION_PASS}
	if !validScene(in.Scene) {
		return res
	}
	if countersOK {
		for i, c := range sc.uses {
			sc.vals.SetInt(c.slot, sc.Out[i])
		}
	}
	// 有东西取不到时，读到缺的特征的规则才算“因为降级被跳过”。请求没有那个维度造成的缺，不算降级。
	unavailable := !in.ListsKnown || (!countersOK && len(sc.uses) > 0)

	for i := range s.scenes[in.Scene].rules {
		r := &s.scenes[in.Scene].rules[i]
		hit, err := r.prog.Eval(sc.vals)
		if err != nil {
			switch {
			case errors.Is(err, expr.ErrMissing):
				if unavailable && s.missingIsDegraded(sc, in, r, countersOK) {
					sc.skipped = append(sc.skipped, r.id)
				}
			default:
				sc.errored = append(sc.errored, r.id)
			}
			continue
		}
		if !hit {
			continue
		}
		mode := riskv1.RuleMode_RULE_MODE_ENFORCE
		if r.shadow || !inRollout(in.UserID, r.seed, r.rollout) {
			mode = riskv1.RuleMode_RULE_MODE_SHADOW
		}
		sc.hits = append(sc.hits, Hit{RuleID: r.id, Action: r.action, Mode: mode, Reason: r.reason})
		// 取最严的；一样严的取规则集里靠前的那一条。
		if mode == riskv1.RuleMode_RULE_MODE_ENFORCE && r.action > res.Decision {
			res.Decision = r.action
			res.Reason = r.reason
		}
	}
	res.Hits = sc.hits
	res.Skipped = sc.skipped
	res.Errored = sc.errored
	res.Degraded = len(sc.skipped) > 0
	return res
}

// missingIsDegraded 判断一条读到缺失特征的规则，缺的是不是“本来该有、因为依赖不可用才没有”的。
// 规则读的特征里只要有一个是这样的就算。
func (s *Set) missingIsDegraded(sc *Scratch, in *Input, r *rule, countersOK bool) bool {
	for _, slot := range r.prog.Deps() {
		if sc.vals.Has(slot) {
			continue
		}
		if slot == slotListBlack || slot == slotListGrey {
			if !in.ListsKnown {
				return true
			}
			continue
		}
		if slot >= numBuiltins && !countersOK {
			// 计数：只有这次请求本来会去取它（在 uses 里）才算。
			for _, c := range sc.uses {
				if c.slot == slot {
					return true
				}
			}
		}
	}
	return false
}

// inRollout 决定一个用户落不落在一条规则的灰度比例里。同一个用户对同一条规则永远落在同一边；
// 不同的规则用不同的种子，所以“10% 的用户”对每条规则不是同一批人。
func inRollout(userID int64, seed, percent uint64) bool {
	if percent >= 100 {
		return true
	}
	if percent == 0 {
		return false
	}
	return mix64(uint64(userID)^seed)%100 < percent //nolint:gosec // 只是拿用户号的位做哈希，符号无所谓
}

// mix64 是 splitmix64 的收尾那一步：把相邻的用户号打散。用户号是连着发的，直接取模会让一段连续的用户落在同一边。
func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}
