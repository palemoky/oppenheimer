package testredis

import (
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Proxy 是测试和 Redis 之间的一个 TCP 转发，用来看连接上发生了什么、把一份回复扣住。
//
// 请求照常立刻送到 Redis。HoldNextReply 之后，下一份从 Redis 回来的数据晚 hold 才交给客户端（只晚一次）：
// 命令已经执行了，只是回复来得晚。这是“回复超时不代表没有执行”在测试里的样子。
type Proxy struct {
	addr     string
	hold     time.Duration
	holdNext atomic.Bool

	mu      sync.Mutex
	replied []*atomic.Bool // 每条接进来的连接一个：Redis 在这条连接上回过数据没有
}

// NewProxy 在本机起一个转发到测试用 Redis 的监听，测试结束时关掉。hold 是 HoldNextReply 扣住回复的时间。
func NewProxy(t testing.TB, hold time.Duration) *Proxy {
	t.Helper()
	backend := Addr(t)
	// 测试结束时 ctx 取消：之后再接进来的连接不会被转发，监听由 Cleanup 关掉。
	ctx := t.Context()
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	p := &Proxy{addr: ln.Addr().String(), hold: hold}
	go func() {
		for {
			cl, err := ln.Accept()
			if err != nil {
				return
			}
			be, err := (&net.Dialer{}).DialContext(ctx, "tcp", backend)
			if err != nil {
				_ = cl.Close()
				continue
			}
			replied := new(atomic.Bool)
			p.mu.Lock()
			p.replied = append(p.replied, replied)
			p.mu.Unlock()
			go func() {
				_, _ = io.Copy(be, cl)
				_ = be.Close()
			}()
			go p.forwardReplies(cl, be, replied)
		}
	}()
	return p
}

func (p *Proxy) forwardReplies(cl, be net.Conn, replied *atomic.Bool) {
	defer func() { _ = cl.Close() }()
	buf := make([]byte, 64<<10)
	for {
		n, err := be.Read(buf)
		if n > 0 {
			if p.holdNext.CompareAndSwap(true, false) {
				time.Sleep(p.hold)
			}
			replied.Store(true)
			if _, werr := cl.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// Addr 是转发监听的地址，当作 Redis 的地址交给客户端。
func (p *Proxy) Addr() string { return p.addr }

// HoldNextReply 让下一份从 Redis 回来的数据晚到。
func (p *Proxy) HoldNextReply() { p.holdNext.Store(true) }

// Conns 返回接进来过多少条连接，其中多少条上 Redis 回过数据（握过手的连接一定回过）。
func (p *Proxy) Conns() (total, replied int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, r := range p.replied {
		if r.Load() {
			replied++
		}
	}
	return len(p.replied), replied
}
