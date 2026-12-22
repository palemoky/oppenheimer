// Package replay 是规则集的离线回放（设计文档 9b 第 3 节）：拿留痕表里记下的特征给一个新规则集求值，
// 报每条规则的命中情况、决策的变化，给了攻击号段时再报拦截率和误杀率。
//
// 它只读 decision 表，不碰 Redis、不查名单，可以对着从库跑。
package replay

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/api/eventx"
	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/services/risk/internal/engine"
)

const (
	// DefaultLimit 是一次回放最多扫的条数。
	//
	// 上限是为了内存：按用户数统计要记住见过的每个用户（map[int64]uint8，每个用户约二三十字节），
	// 最坏情况每条一个用户，500 万条约 100 到 150 MB，在开发机上跑得动；其余的统计和条数无关。
	// 时间上，每条的求值是微秒级，瓶颈是读库，500 万条按每页 2000 条是 2500 次查询，几分钟内跑完。
	// 要扫更多就缩小时间范围分几次跑，或者显式调大 -limit。
	DefaultLimit = 5_000_000
	// DefaultPageSize 是一页读多少条。一页的 record 加起来是几 MB，一次查询的时长在秒级以内。
	DefaultPageSize = 2000
	// DefaultPageTimeout 是一页查询（连同处理这一页）的时限。整次回放不设总时限：
	// 它的长短取决于时间范围，由 -limit 管住；每一页有时限，库卡住时不会一直挂着。
	DefaultPageTimeout = 30 * time.Second
)

// Caveats 是回放回答不了的问题，原样放进输出（设计文档 9b 第 3 节“它回答不了的”）。
var Caveats = []string{
	"New counters have no history: a rule that reads a counter the old rule set did not keep counts as 'missing', not as a miss. Evaluate such a rule by shipping it in shadow mode first.",
	"No knock-on effects: features are replayed as they were recorded. A request the new rules would block would not have incremented later counters, so later requests may look worse here than they would have been.",
	"Blocked requests have no follow-up: for a request that was rejected at the time there is no record of what would have happened had it passed.",
	"Pass records can be dropped: the trail drops pass decisions when its queue is full, so the replayed population under-counts passes and rates are biased toward blocked traffic.",
	"Labels are user-id ranges: block and false-block rates are only meaningful for synthetic attack traffic in known ranges. Real labels have to come from after-the-fact findings (refunds, complaints, manual review).",
	"Verify-waived requests: a request that carried a valid verify token passed at the time but replays as 'verify' if a verify rule hits, because the token is not replayed. See verify_waived.",
}

// UserRange 是一段闭区间的用户号。
type UserRange struct{ Lo, Hi int64 }

// ParseUserRanges 解析 "lo-hi[,lo-hi...]"。
func ParseUserRanges(s string) ([]UserRange, error) {
	if s == "" {
		return nil, nil
	}
	var out []UserRange
	for part := range strings.SplitSeq(s, ",") {
		lo, hi, ok := strings.Cut(strings.TrimSpace(part), "-")
		if !ok {
			return nil, fmt.Errorf("replay: user range %q must be lo-hi", part)
		}
		l, err := strconv.ParseInt(lo, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("replay: user range %q: %w", part, err)
		}
		h, err := strconv.ParseInt(hi, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("replay: user range %q: %w", part, err)
		}
		if l <= 0 || h < l {
			return nil, fmt.Errorf("replay: user range %q must have 0 < lo <= hi", part)
		}
		out = append(out, UserRange{Lo: l, Hi: h})
	}
	return out, nil
}

func formatRanges(rs []UserRange) string {
	parts := make([]string, len(rs))
	for i, r := range rs {
		parts[i] = strconv.FormatInt(r.Lo, 10) + "-" + strconv.FormatInt(r.Hi, 10)
	}
	return strings.Join(parts, ",")
}

func inRanges(rs []UserRange, user int64) bool {
	return slices.ContainsFunc(rs, func(r UserRange) bool { return user >= r.Lo && user <= r.Hi })
}

var sceneNames = [...]string{riskv1.Scene_SCENE_ORDER_SUBMIT: "order_submit", riskv1.Scene_SCENE_COUPON_CLAIM: "coupon_claim", riskv1.Scene_SCENE_PAY: "pay"}

// ParseScene 把规则集里的场景名转成枚举。空串是不限场景（0）。
func ParseScene(s string) (riskv1.Scene, error) {
	if s == "" {
		return 0, nil
	}
	for i, n := range sceneNames {
		if n != "" && n == s {
			return riskv1.Scene(i), nil
		}
	}
	return 0, fmt.Errorf("replay: scene %q must be order_submit, coupon_claim or pay", s)
}

func validScene(s riskv1.Scene) bool { return s >= 1 && int(s) < len(sceneNames) }

func validDecision(d riskv1.Decision) bool {
	return d >= riskv1.Decision_DECISION_PASS && d <= riskv1.Decision_DECISION_REJECT
}

func blocked(d riskv1.Decision) bool { return d != riskv1.Decision_DECISION_PASS }

func actionName(d riskv1.Decision) string {
	if d == riskv1.Decision_DECISION_REJECT {
		return "reject"
	}
	return "verify"
}

// Options 是一次回放的范围和参数。
type Options struct {
	// From、To 是 decide_time 的左闭右开区间。
	From, To time.Time
	// Scene 为 0 时不限场景。
	Scene riskv1.Scene
	// AttackUsers 不为空时按号段打标签，算拦截率和误杀率。
	AttackUsers []UserRange
	// Rules 是规则集源里的规则（engine.SetSource.Rules）：输出按它的次序列规则，并带上模式和灰度。
	// 不给时按场景、再按规则集里的次序列，不带模式和灰度。
	Rules []engine.RuleSource
	// Limit 是最多扫的条数，0 是 DefaultLimit。
	Limit int
	// PageSize 是一页的条数，0 是 DefaultPageSize。
	PageSize int
	// PageTimeout 是一页的时限，0 是 DefaultPageTimeout。
	PageTimeout time.Duration
}

// Result 是回放的结果，整个编成一个 JSON 输出。
type Result struct {
	From  time.Time `json:"from"`
	To    time.Time `json:"to"`
	Scene string    `json:"scene"`
	// Scanned 是读到的行数，Replayed 是其中解得开、拿去求值的。
	Scanned  int64 `json:"scanned"`
	Replayed int64 `json:"replayed"`
	// Undecodable 是 record 解不开，或者解开了但场景、决策不是合法值的行。它们不进下面任何统计。
	Undecodable int64 `json:"undecodable"`
	// Degraded 是求值的行里当时在降级下决定的：那时有的特征取不到，回放里读它们的规则会算 missing。
	Degraded int64 `json:"degraded"`
	// VerifyWaived 是求值的行里当时带了有效凭证、免了验证的。回放不重放凭证，这些行命中验证规则时会算成要求验证。
	VerifyWaived int64 `json:"verify_waived"`
	Limit        int   `json:"limit"`
	// Truncated 表示范围里还有没扫到的行（到了 Limit）。这时实际覆盖的是 From 到 LastDecideTime。
	Truncated      bool      `json:"truncated"`
	LastDecideTime time.Time `json:"last_decide_time,omitzero"`
	// Rules 按规则集里的次序。
	Rules []*RuleStats `json:"rules"`
	// OffRules 是规则集里关着的规则：它们不求值，“全部生效”也不算它们。
	OffRules []string `json:"off_rules,omitzero"`
	Changes  Changes  `json:"changes"`
	Labels   *Labels  `json:"labels,omitzero"`
	Caveats  []string `json:"caveats"`
}

// RuleStats 是一条规则在扫过的记录上的结果。只数和它同场景的记录。
type RuleStats struct {
	ID     string `json:"id"`
	Scene  string `json:"scene"`
	Action string `json:"action"`
	Mode   string `json:"mode,omitzero"`
	// Rollout 是灰度百分比，只对 enforce 有意义。
	Rollout int   `json:"rollout,omitzero"`
	Hit     int64 `json:"hit"`
	Miss    int64 `json:"miss"`
	// Missing 是读的特征记录上没有，求不了值的。
	Missing int64 `json:"missing"`
	Error   int64 `json:"error"`
	// HitAlreadyBlocked 是命中里原决策就不是通过的：这条规则在这些请求上不会带来新的拦截。
	HitAlreadyBlocked int64 `json:"hit_already_blocked"`
}

// Changes 是原决策到新决策的两份矩阵。
type Changes struct {
	// AsWritten 按规则集里写的模式和灰度：发布它之后会怎样。
	AsWritten Matrix `json:"as_written"`
	// AllEnforced 假设没关的规则全部生效：观察期结束、灰度放满之后会怎样。
	AllEnforced Matrix `json:"all_enforced"`
}

// Matrix 的外层是原决策，内层是新决策。
type Matrix struct {
	FromPass   Row `json:"from_pass"`
	FromVerify Row `json:"from_verify"`
	FromReject Row `json:"from_reject"`
	// Changed 是新旧决策不同的条数。
	Changed int64 `json:"changed"`
}

// Row 是矩阵的一行。
type Row struct {
	ToPass   int64 `json:"to_pass"`
	ToVerify int64 `json:"to_verify"`
	ToReject int64 `json:"to_reject"`
}

// Labels 是按攻击号段打标签之后的统计。
type Labels struct {
	AttackUsers string     `json:"attack_users"`
	Requests    LabelStats `json:"requests"`
	Users       LabelStats `json:"users"`
	Note        string     `json:"note"`
}

// LabelStats 是一种计数口径（按请求或按用户）下的结果。
type LabelStats struct {
	Attack      int64 `json:"attack"`
	Normal      int64 `json:"normal"`
	Original    Rates `json:"original"`
	AsWritten   Rates `json:"as_written"`
	AllEnforced Rates `json:"all_enforced"`
}

// Rates 是一种决策下被拦的条数和比例。分母为 0 时比例是 null。
type Rates struct {
	AttackBlocked  int64    `json:"attack_blocked"`
	NormalBlocked  int64    `json:"normal_blocked"`
	BlockRate      *float64 `json:"block_rate"`
	FalseBlockRate *float64 `json:"false_block_rate"`
}

const labelsNote = "A request is blocked when its decision is verify or reject. A user is blocked when at least one of its requests is. " +
	"block_rate = attack_blocked / attack, false_block_rate = normal_blocked / normal; a rate is null when its denominator is 0."

// 每个用户记一个字节：三种决策下是否被拦过。
const (
	userBlockedOriginal uint8 = 1 << iota
	userBlockedAsWritten
	userBlockedAllEnforced
)

// labelCounts 是按请求计数的中间结果，下标 0 正常、1 攻击。
type labelCounts struct {
	total                            [2]int64
	original, asWritten, allEnforced [2]int64
}

// Run 对着 db 的 decision 表回放 set。
func Run(ctx context.Context, db *sql.DB, set *engine.Set, opts Options) (*Result, error) {
	if set == nil {
		return nil, errors.New("replay: nil rule set")
	}
	if !opts.From.Before(opts.To) {
		return nil, fmt.Errorf("replay: from %s must be before to %s", opts.From.Format(time.RFC3339), opts.To.Format(time.RFC3339))
	}
	if opts.Scene != 0 && !validScene(opts.Scene) {
		return nil, fmt.Errorf("replay: invalid scene %d", opts.Scene)
	}
	if opts.Limit < 0 || opts.PageSize < 0 || opts.PageTimeout < 0 {
		return nil, errors.New("replay: limit, page size and page timeout must not be negative")
	}
	limit := cmp.Or(opts.Limit, DefaultLimit)
	pageSize := cmp.Or(opts.PageSize, DefaultPageSize)
	pageTimeout := cmp.Or(opts.PageTimeout, DefaultPageTimeout)

	res := &Result{
		From: opts.From.UTC(), To: opts.To.UTC(), Scene: "all", Limit: limit,
		Caveats: slices.Clone(Caveats),
	}
	if opts.Scene != 0 {
		res.Scene = sceneNames[opts.Scene]
	}

	sc := set.NewScratch()
	// byScene[scene][i] 对着 Set.Replay 返回的第 i 条规则：Replay 按规则集里的次序给出这个场景没关的规则。
	// 用一次空的回放把清单要出来，热路径上按下标累加，不查 map。
	var byScene [len(sceneNames)][]*RuleStats
	for s := range sceneNames {
		scene := riskv1.Scene(s)
		if !validScene(scene) || (opts.Scene != 0 && scene != opts.Scene) {
			continue
		}
		for _, r := range set.Replay(sc, scene, 0, nil).Rules {
			byScene[s] = append(byScene[s], &RuleStats{ID: r.ID, Scene: sceneNames[s], Action: actionName(r.Action)})
		}
	}
	res.Rules, res.OffRules = orderRules(byScene[:], opts)

	var matrix [2][4][4]int64 // [as_written/all_enforced][原决策][新决策]
	var lc labelCounts
	var users map[int64]uint8
	labelled := len(opts.AttackUsers) > 0
	if labelled {
		// 内存和用户数成正比，见 DefaultLimit。
		users = make(map[int64]uint8)
	}

	process := func(blob []byte) {
		rec, err := eventx.UnmarshalRiskDecision(blob)
		scene, orig := rec.GetRequest().GetScene(), rec.GetDecision()
		// 记录里的场景和列上的不一致（按场景筛的时候）也算坏行：这个场景的规则清单没有准备。
		if err != nil || !validScene(scene) || !validDecision(orig) || (opts.Scene != 0 && scene != opts.Scene) {
			res.Undecodable++
			return
		}
		res.Replayed++
		if rec.GetDegraded() {
			res.Degraded++
		}
		if rec.GetVerifyWaived() {
			res.VerifyWaived++
		}
		user := rec.GetRequest().GetUserId()
		rr := set.Replay(sc, scene, user, rec.GetFeatures())
		stats := byScene[scene]
		for i, r := range rr.Rules {
			st := stats[i]
			switch r.Outcome {
			case engine.OutcomeHit:
				st.Hit++
				if blocked(orig) {
					st.HitAlreadyBlocked++
				}
			case engine.OutcomeMiss:
				st.Miss++
			case engine.OutcomeMissing:
				st.Missing++
			case engine.OutcomeError:
				st.Error++
			}
		}
		matrix[0][orig][rr.AsWritten]++
		matrix[1][orig][rr.AllEnforced]++
		if !labelled {
			return
		}
		k := 0
		if inRanges(opts.AttackUsers, user) {
			k = 1
		}
		lc.total[k]++
		var bits uint8
		if blocked(orig) {
			lc.original[k]++
			bits |= userBlockedOriginal
		}
		if blocked(rr.AsWritten) {
			lc.asWritten[k]++
			bits |= userBlockedAsWritten
		}
		if blocked(rr.AllEnforced) {
			lc.allEnforced[k]++
			bits |= userBlockedAllEnforced
		}
		users[user] |= bits
	}

	// 键集分页：按 (decide_time, decision_id) 往后翻。decide_time 不唯一（同一毫秒可以有很多条），
	// 只按它翻会在页的边界上丢行或重复，带上主键才是全序。idx_time 是二级索引，里面隐含了主键，所以这个次序走索引。
	cursorTime, cursorID := res.From, int64(math.MinInt64)
	for {
		// 多要一条：拿到第 limit+1 条就知道范围没扫完。
		want := min(pageSize, limit-int(res.Scanned)+1)
		n, more, err := readPage(ctx, db, pageTimeout, res.To, opts.Scene, cursorTime, cursorID, want, func(id int64, t time.Time, blob []byte) bool {
			if int(res.Scanned) == limit {
				res.Truncated = true
				return false
			}
			res.Scanned++
			cursorTime, cursorID = t, id
			res.LastDecideTime = t
			process(blob)
			return true
		})
		if err != nil {
			return nil, err
		}
		if !more || res.Truncated || n < want {
			break
		}
	}

	res.Changes = Changes{AsWritten: toMatrix(&matrix[0]), AllEnforced: toMatrix(&matrix[1])}
	if labelled {
		res.Labels = labels(opts.AttackUsers, &lc, users)
	}
	return res, nil
}

// readPage 读一页，每行调一次 fn；fn 返回 false 时停下。返回读到的行数和 fn 是否一直要更多。
func readPage(ctx context.Context, db *sql.DB, timeout time.Duration, to time.Time, scene riskv1.Scene,
	afterTime time.Time, afterID int64, n int, fn func(id int64, t time.Time, blob []byte) bool,
) (int, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// 写成 OR 而不是行构造器 (decide_time, decision_id) > (?, ?)：后者在 MySQL 里不一定能用上范围扫描。
	q := `SELECT decision_id, decide_time, record FROM decision
		WHERE decide_time < ? AND (decide_time > ? OR (decide_time = ? AND decision_id > ?))`
	args := []any{to, afterTime, afterTime, afterID}
	if scene != 0 {
		q += ` AND scene = ?`
		args = append(args, int32(scene))
	}
	q += ` ORDER BY decide_time, decision_id LIMIT ?`
	args = append(args, n)
	rows, err := db.QueryContext(ctx, q, args...)
	if err != nil {
		return 0, false, fmt.Errorf("replay: read decisions: %w", err)
	}
	defer func() { _ = rows.Close() }()
	read, more := 0, true
	for rows.Next() {
		var (
			id   int64
			t    time.Time
			blob []byte
		)
		if err := rows.Scan(&id, &t, &blob); err != nil {
			return read, false, fmt.Errorf("replay: scan decision: %w", err)
		}
		read++
		if !fn(id, t, blob) {
			more = false
			break
		}
	}
	if err := rows.Err(); err != nil {
		return read, false, fmt.Errorf("replay: read decisions: %w", err)
	}
	return read, more, nil
}

// orderRules 按规则集源的次序排规则，带上模式和灰度；源里有、却没编进求值清单的是关着的。
func orderRules(byScene [][]*RuleStats, opts Options) ([]*RuleStats, []string) {
	var all []*RuleStats
	for _, s := range byScene {
		all = append(all, s...)
	}
	var off []string
	if len(opts.Rules) > 0 {
		pos := make(map[string]int, len(opts.Rules))
		for i, rs := range opts.Rules {
			pos[rs.ID] = i
		}
		for _, st := range all {
			if i, ok := pos[st.ID]; ok {
				rs := opts.Rules[i]
				st.Mode = rs.Mode
				st.Rollout = 100
				if rs.Rollout != nil {
					st.Rollout = *rs.Rollout
				}
				if st.Mode != "enforce" {
					st.Rollout = 0 // 灰度只对 enforce 有意义，不输出
				}
			}
		}
		slices.SortStableFunc(all, func(a, b *RuleStats) int { return pos[a.ID] - pos[b.ID] })
		for _, rs := range opts.Rules {
			if rs.Mode == "off" && (opts.Scene == 0 || rs.Scene == sceneNames[opts.Scene]) {
				off = append(off, rs.ID)
			}
		}
	}
	return all, off
}

func toMatrix(m *[4][4]int64) Matrix {
	row := func(from riskv1.Decision) Row {
		return Row{
			ToPass:   m[from][riskv1.Decision_DECISION_PASS],
			ToVerify: m[from][riskv1.Decision_DECISION_VERIFY],
			ToReject: m[from][riskv1.Decision_DECISION_REJECT],
		}
	}
	out := Matrix{
		FromPass:   row(riskv1.Decision_DECISION_PASS),
		FromVerify: row(riskv1.Decision_DECISION_VERIFY),
		FromReject: row(riskv1.Decision_DECISION_REJECT),
	}
	for from := range 4 {
		for to := range 4 {
			if from != to {
				out.Changed += m[from][to]
			}
		}
	}
	return out
}

// ratio 在分母为 0 时返回 nil（输出 null），不输出 NaN。
func ratio(num, den int64) *float64 {
	if den == 0 {
		return nil
	}
	r := float64(num) / float64(den)
	return &r
}

func rates(blocked [2]int64, total [2]int64) Rates {
	return Rates{
		AttackBlocked: blocked[1], NormalBlocked: blocked[0],
		BlockRate: ratio(blocked[1], total[1]), FalseBlockRate: ratio(blocked[0], total[0]),
	}
}

func labels(attack []UserRange, lc *labelCounts, users map[int64]uint8) *Labels {
	var u labelCounts
	for id, bits := range users {
		k := 0
		if inRanges(attack, id) {
			k = 1
		}
		u.total[k]++
		if bits&userBlockedOriginal != 0 {
			u.original[k]++
		}
		if bits&userBlockedAsWritten != 0 {
			u.asWritten[k]++
		}
		if bits&userBlockedAllEnforced != 0 {
			u.allEnforced[k]++
		}
	}
	stats := func(c *labelCounts) LabelStats {
		return LabelStats{
			Attack: c.total[1], Normal: c.total[0],
			Original:    rates(c.original, c.total),
			AsWritten:   rates(c.asWritten, c.total),
			AllEnforced: rates(c.allEnforced, c.total),
		}
	}
	return &Labels{AttackUsers: formatRanges(attack), Requests: stats(lc), Users: stats(&u), Note: labelsNote}
}
