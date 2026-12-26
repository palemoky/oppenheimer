// Package stream 管 gateway 上的长连接（SSE）背后的那张表：这个副本上谁在看哪一单，
// 以及怎么把从 location 问回来的状态分给他们（ADR-0087）。
//
// 它不认识 HTTP，也不认识 location 的 proto：连接由 httpapi 的 handler 拿着，问 location 的那一下由 Tracker 做。
// 这里只有三件事：
//
//   - 每隔 Interval 把所有在看的 (订单号, 用户号) 攒成批去问一次（round）。没有人在看时不问。
//   - 问回来的状态和这条连接上一次拿到的不一样才交给它。状态是整份的，所以每条连接只留最新的一份：
//     连接取得慢，新的覆盖旧的，不排队。hub 交的时候不等任何一条连接。
//   - 连接的个数有上限（整个副本、每个用户），在登记时拒绝。
//
// 多个副本之间不通信：连接在哪个副本上，那个副本自己去问。
package stream

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// 默认配置。
const (
	// DefaultInterval 是两轮之间的间隔。骑手 5 秒上报一次，位置用不着更勤；状态的变化最多晚这么久到。
	DefaultInterval = 2 * time.Second
	// DefaultBatchSize 是一次问多少个，和 location 的 TrackDispatches 收的上限一样。
	DefaultBatchSize = 200
	// DefaultCallTimeout 是问一批的时限。一轮里有一批失败，这一轮剩下的就不问了，所以一轮最多多等这么久。
	DefaultCallTimeout = 2 * time.Second
	// DefaultMaxConnections 是一个副本上最多多少条连接。
	DefaultMaxConnections = 2000
	// DefaultMaxPerUser 是一个用户最多多少条连接（几个页面、几台设备）。
	DefaultMaxPerUser = 4
	// DefaultFailedRounds 是连着几轮问不通之后告诉连接“状态暂时没有更新”。
	DefaultFailedRounds = 3
)

// 一条连接结束的原因，随 end 事件发给客户端。
const (
	// EndDone：这一单到了终态（送达、失败），不会再变。
	EndDone = "done"
	// EndGone：这一单查不到了，或者不再是这个人能看的。
	EndGone = "gone"
	// EndDisabled：推送被开关关掉了，客户端退回轮询。
	EndDisabled = "disabled"
)

// 登记被拒绝的原因。
var (
	// ErrFull：这个副本上的连接到了上限。
	ErrFull = errors.New("stream: too many connections on this instance")
	// ErrTooManyForUser：这个用户的连接到了上限。
	ErrTooManyForUser = errors.New("stream: too many connections for this user")
	// ErrStopped：hub 已经停了（进程在退出）。
	ErrStopped = errors.New("stream: hub stopped")
)

// Key 是“谁在看哪一单”。
type Key struct {
	OrderID, UserID int64
}

// State 是一单现在的样子。
type State struct {
	// Payload 是发给客户端的整份状态。同一个状态必须编码成同样的字节：hub 靠比较字节判断变没变。
	Payload []byte
	// Terminal 表示这一单不会再变了：把这一份交出去之后结束连接（EndDone）。
	Terminal bool
}

// Tracker 一次问一批。
type Tracker interface {
	// Track 返回 keys 里每一项现在的状态。答复里没有的项表示没有这一单、或者不是这个人的，
	// 两种情况这里不区分，连接都以 EndGone 结束。返回错误表示这一批没问成，所有项都保持原样。
	Track(ctx context.Context, keys []Key) (map[Key]State, error)
}

// Config 是 hub 的配置。零值字段取默认值。
type Config struct {
	Tracker Tracker
	Logger  *slog.Logger

	Interval       time.Duration
	BatchSize      int
	CallTimeout    time.Duration
	MaxConnections int
	MaxPerUser     int
	FailedRounds   int
}

// Hub 是一个副本上所有连接的登记表和轮询循环，实现 app.Component。
type Hub struct {
	cfg    Config
	logger *slog.Logger
	// enabled 为 nil 时一直开着。见 SetEnabled。
	enabled atomic.Pointer[func() bool]

	stop    chan struct{}
	done    chan struct{}
	started atomic.Bool

	mu sync.Mutex
	// watches 的键是在看的 (订单号, 用户号)，值是看它的连接（同一个人开了几个页面时不止一条）。
	watches map[Key]map[*Subscription]struct{}
	perUser map[int64]int
	total   int
	stopped bool
	// failures 是连着几轮没问成；degraded 是已经告诉连接“暂时没有更新”了。只在 round 里改。
	failures int
	degraded bool
}

// New 建一个 hub。
func New(cfg Config) (*Hub, error) {
	if cfg.Tracker == nil {
		return nil, errors.New("stream: hub needs a tracker")
	}
	cfg.Interval = cmp.Or(cfg.Interval, DefaultInterval)
	cfg.BatchSize = cmp.Or(cfg.BatchSize, DefaultBatchSize)
	cfg.CallTimeout = cmp.Or(cfg.CallTimeout, DefaultCallTimeout)
	cfg.MaxConnections = cmp.Or(cfg.MaxConnections, DefaultMaxConnections)
	cfg.MaxPerUser = cmp.Or(cfg.MaxPerUser, DefaultMaxPerUser)
	cfg.FailedRounds = cmp.Or(cfg.FailedRounds, DefaultFailedRounds)
	if cfg.Interval < 0 || cfg.BatchSize < 0 || cfg.CallTimeout < 0 || cfg.MaxConnections < 0 || cfg.MaxPerUser < 0 || cfg.FailedRounds < 0 {
		return nil, fmt.Errorf("stream: negative value in hub config %+v", cfg)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Hub{
		cfg:     cfg,
		logger:  logger.With("component", "stream-hub"),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
		watches: make(map[Key]map[*Subscription]struct{}),
		perUser: make(map[int64]int),
	}, nil
}

// SetEnabled 接上推送的开关：fn 返回 false 时，下一轮把所有连接以 EndDisabled 请走，并且不再问 Tracker。
// 新的连接由调用方自己挡（开关关着时不来登记）。不调用它就一直开着。
func (h *Hub) SetEnabled(fn func() bool) { h.enabled.Store(&fn) }

// Name 实现 app.Component。
func (h *Hub) Name() string { return "stream-hub" }

// Start 实现 app.Component：每隔 Interval 问一轮，直到 Stop。
func (h *Hub) Start(ctx context.Context) error {
	if !h.started.CompareAndSwap(false, true) {
		return errors.New("stream: hub already started")
	}
	defer close(h.done)
	t := time.NewTicker(h.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-h.stop:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
		// 定时器和 stop 同时就绪时先退出。
		select {
		case <-h.stop:
			return nil
		default:
		}
		h.round(ctx)
	}
}

// Stop 实现 app.Component：断开所有连接（不发 end，客户端会重连到别的副本），不再接受登记，等轮询循环退出。
//
// 它要排在 HTTP 服务之前停：http.Server.Shutdown 等在途的请求结束，而一条流不被断开就不会结束。
func (h *Hub) Stop(ctx context.Context) error {
	h.mu.Lock()
	if !h.stopped {
		h.stopped = true
		close(h.stop)
		for _, subs := range h.watches {
			for s := range subs {
				s.push(func(p *pending) { p.closed = true })
				s.attached = false
				closedTotal.Add(ctx, 1, closedShutdown)
			}
		}
		clear(h.watches)
		clear(h.perUser)
		h.total = 0
	}
	h.mu.Unlock()
	if !h.started.Load() {
		return nil
	}
	select {
	case <-h.done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("stream: hub did not stop in time: %w", context.Cause(ctx))
	}
}

// Connections 返回现在登记着的连接数。
func (h *Hub) Connections() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.total
}

// Subscribe 登记一条连接。initial 是调用方刚查到、已经（或者马上）发给客户端的那一份状态：
// 之后问回来的和它一样就不再发。用完必须 Close。
func (h *Hub) Subscribe(key Key, initial []byte) (*Subscription, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case h.stopped:
		return nil, ErrStopped
	case h.total >= h.cfg.MaxConnections:
		return nil, ErrFull
	case h.perUser[key.UserID] >= h.cfg.MaxPerUser:
		return nil, ErrTooManyForUser
	}
	s := &Subscription{hub: h, key: key, ready: make(chan struct{}, 1), last: initial, attached: true}
	// 正好在“问不通”的那一段连上来的：第一次 Take 就告诉它。
	s.p.degraded = h.degraded
	if h.degraded {
		s.signal()
	}
	subs := h.watches[key]
	if subs == nil {
		subs = make(map[*Subscription]struct{})
		h.watches[key] = subs
	}
	subs[s] = struct{}{}
	h.perUser[key.UserID]++
	h.total++
	return s, nil
}

// detachLocked 把 s 从表里摘掉。调用方持有 h.mu。重复调用无害。
func (h *Hub) detachLocked(s *Subscription) {
	if !s.attached {
		return
	}
	s.attached = false
	subs := h.watches[s.key]
	delete(subs, s)
	if len(subs) == 0 {
		delete(h.watches, s.key)
	}
	if h.perUser[s.key.UserID]--; h.perUser[s.key.UserID] <= 0 {
		delete(h.perUser, s.key.UserID)
	}
	h.total--
}

// round 是一轮：把在看的都问一遍，把变了的交出去。只由 Start 的循环调用（测试里也直接调）。
func (h *Hub) round(ctx context.Context) {
	if fn := h.enabled.Load(); fn != nil && !(*fn)() {
		h.endAll(ctx, EndDisabled)
		return
	}
	h.mu.Lock()
	keys := make([]Key, 0, len(h.watches))
	for k := range h.watches {
		keys = append(keys, k)
	}
	h.mu.Unlock()
	if len(keys) == 0 {
		// 没有人在看：不问。之前“问不通”的记录也清掉，没有连接要告诉。
		h.settle(ctx, true, nil)
		return
	}
	var failed error
	for batch := range slices.Chunk(keys, h.cfg.BatchSize) {
		cctx, cancel := context.WithTimeout(ctx, h.cfg.CallTimeout)
		states, err := h.cfg.Tracker.Track(cctx, batch)
		cancel()
		if err != nil {
			// 这一轮剩下的不问了：上游不通的时候每一批都要等满时限，几十批就是几十倍。下一轮再来。
			failed = err
			break
		}
		h.deliver(ctx, batch, states)
	}
	h.settle(ctx, failed == nil, failed)
}

// deliver 把一批的答复交给看它们的连接。
func (h *Hub) deliver(ctx context.Context, batch []Key, states map[Key]State) {
	h.mu.Lock()
	defer h.mu.Unlock()
	// 上游又答了：先告诉连接“恢复了”，再交状态。反过来的话客户端会先收到新的状态、后收到“恢复了”，
	// 页面上“暂时没有更新”的提示会盖在已经更新了的状态上多留一会儿。
	if h.degraded {
		h.degraded = false
		h.tellAllLocked(false)
	}
	for _, k := range batch {
		st, found := states[k]
		// 这一轮问的时候还在、现在已经走了的连接：表里没有它了，跳过。
		for s := range h.watches[k] {
			switch {
			case !found:
				s.push(func(p *pending) { p.end = EndGone })
				h.detachLocked(s)
				closedTotal.Add(ctx, 1, closedGone)
			case st.Terminal:
				s.offer(st.Payload)
				s.push(func(p *pending) { p.end = EndDone })
				h.detachLocked(s)
				closedTotal.Add(ctx, 1, closedDone)
			default:
				s.offer(st.Payload)
			}
		}
	}
}

// settle 记这一轮问成了没有，并在“问不通”的状态变化时告诉所有连接。
func (h *Hub) settle(ctx context.Context, ok bool, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if ok {
		pollRounds.Add(ctx, 1, roundOK)
		if h.failures > 0 {
			h.logger.InfoContext(ctx, "tracking upstream answers again", "failed_rounds", h.failures)
		}
		h.failures = 0
		if h.degraded {
			h.degraded = false
			h.tellAllLocked(false)
		}
		return
	}
	pollRounds.Add(ctx, 1, roundFailed)
	h.failures++
	// 一段不通只记一条：每 2 秒一条的话不通十分钟就是三百条。
	if h.failures == 1 {
		h.logger.WarnContext(ctx, "tracking upstream did not answer, connections keep their last state", "error", err, "connections", h.total)
	}
	if h.failures >= h.cfg.FailedRounds && !h.degraded {
		h.degraded = true
		h.tellAllLocked(true)
	}
}

func (h *Hub) tellAllLocked(degraded bool) {
	for _, subs := range h.watches {
		for s := range subs {
			s.push(func(p *pending) { p.degraded = degraded })
		}
	}
}

// endAll 让所有连接以 reason 结束。
func (h *Hub) endAll(ctx context.Context, reason string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, subs := range h.watches {
		for s := range subs {
			s.push(func(p *pending) { p.end = reason })
			s.attached = false
			closedTotal.Add(ctx, 1, closedDisabled)
		}
	}
	clear(h.watches)
	clear(h.perUser)
	h.total = 0
	h.failures, h.degraded = 0, false
}

// Update 是一条连接这一次要发的东西。按 Degraded、State、End 的次序发。
type Update struct {
	// Degraded 非 nil：上游“问不通”的状态变了（true 是开始问不通，false 是恢复了）。
	Degraded *bool
	// State 非 nil：这一单最新的状态。
	State []byte
	// End 非空：发完上面两样之后发 end 事件（带这个原因），然后结束。
	End string
	// Closed：hub 停了。不发 end，直接断开，让客户端重连到别的副本。
	Closed bool
}

// pending 是一条连接上还没被取走的东西。每样只有一个格子，新的覆盖旧的。
type pending struct {
	state []byte
	// degraded 是 hub 这会儿的状态，told 是这条连接已经知道的：两个不一样时 Take 才报。
	// 问不通又恢复而连接一直没来取，两个又一样了，什么都不用报。
	degraded, told bool
	end            string
	closed         bool
}

// Subscription 是一条登记着的连接。Ready 和 Take 由拿着连接的那一个协程用；Close 可以在任何协程里调。
type Subscription struct {
	hub   *Hub
	key   Key
	ready chan struct{}

	mu sync.Mutex
	// last 是这条连接已经拿到的最新状态（包括排着还没取走的那一份）。
	last []byte
	p    pending

	// attached 表示它还在 hub 的表里。只在 hub.mu 下读写。
	attached bool
}

// Ready 在有东西可取时收到一个信号。信号不计数：收到之后调 Take，一次取完。
func (s *Subscription) Ready() <-chan struct{} { return s.ready }

// Take 取走排着的东西。没有时返回零值。
func (s *Subscription) Take() Update {
	s.mu.Lock()
	defer s.mu.Unlock()
	u := Update{State: s.p.state, End: s.p.end, Closed: s.p.closed}
	if s.p.degraded != s.p.told {
		d := s.p.degraded
		u.Degraded = &d
		s.p.told = d
	}
	s.p.state, s.p.end, s.p.closed = nil, "", false
	return u
}

// Close 把这条连接从 hub 里摘掉。重复调用无害。
func (s *Subscription) Close() {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	s.hub.detachLocked(s)
}

// offer 交一份状态。和它已经拿到的一样时什么都不做。
func (s *Subscription) offer(payload []byte) {
	s.mu.Lock()
	if bytes.Equal(s.last, payload) {
		s.mu.Unlock()
		return
	}
	s.last, s.p.state = payload, payload
	s.mu.Unlock()
	s.signal()
}

// push 改排着的东西并发信号。
func (s *Subscription) push(fn func(p *pending)) {
	s.mu.Lock()
	fn(&s.p)
	s.mu.Unlock()
	s.signal()
}

func (s *Subscription) signal() {
	select {
	case s.ready <- struct{}{}:
	default:
	}
}
