package tokenize

import (
	"slices"
	"strings"
	"testing"
)

func TestTokens(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want []string
	}{
		{"空", "", nil},
		{"只有空白和标点", " \t\n，。！？()[]-./", nil},
		{"中文两两切", "连接数顶满", []string{"连接", "接数", "数顶", "顶满"}},
		{"一个字的中文", "满", []string{"满"}},
		{"中文被标点隔开", "连接，顶满", []string{"连接", "顶满"}},
		{"驼峰", "MySQLConnectionsHigh", []string{"mysqlconnectionshigh", "mysql", "connections", "high"}},
		{"驼峰里的连续大写", "CDCLagging", []string{"cdclagging", "cdc", "lagging"}},
		{"下划线", "max_user_connections", []string{"max_user_connections", "max", "user", "connections"}},
		{"下划线和驼峰一起", "order_DeadLetter", []string{"order_deadletter", "order", "dead", "letter"}},
		{"首尾的下划线", "__init__", []string{"init"}},
		{"只有下划线", "___", nil},
		{"数字", "Error 1203", []string{"error", "1203"}},
		{"字母数字的交界", "p99", []string{"p99", "99"}},
		{"数字在中间", "IngressGateway5xxHigh", []string{"ingressgateway5xxhigh", "ingress", "gateway", "5", "xx", "high"}},
		{"中英混排", "订单库1203报错MySQL", []string{"订单", "单库", "1203", "报错", "mysql"}},
		{"连字符和点是分隔", "mysql-order-0.yaml", []string{"mysql", "order", "0", "yaml"}},
		{"引号冒号反斜杠是分隔", `it's a:b c\d`, []string{"it", "s", "a", "b", "c", "d"}},
		{"全角标点", "（critical）、`RedisDown`", []string{"critical", "redisdown", "redis", "down"}},
		{"gRPC 不拆", "gRPCServerDown", []string{"grpcserverdown", "grpc", "server", "down"}},
		{"小写的整词不拆", "mysql", []string{"mysql"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := Tokens(c.in); !slices.Equal(got, c.want) {
				t.Errorf("Tokens(%q) = %q, want %q", c.in, got, c.want)
			}
		})
	}
}

func TestTokensDropsOverlongWords(t *testing.T) {
	long := strings.Repeat("a", MaxTokenRunes+1)
	if got := Tokens("xy " + long + " 连接"); !slices.Equal(got, []string{"xy", "连接"}) {
		t.Errorf("got %q", got)
	}
	ok := strings.Repeat("b", MaxTokenRunes)
	if got := Tokens(ok); !slices.Equal(got, []string{ok}) {
		t.Errorf("got %q", got)
	}
}

func TestTokensKeepsRepeats(t *testing.T) {
	if got := Tokens("告警 告警"); !slices.Equal(got, []string{"告警", "告警"}) {
		t.Errorf("got %q", got)
	}
}

func TestUnique(t *testing.T) {
	got := Unique([]string{"b", "a", "b", "c", "a"})
	if !slices.Equal(got, []string{"b", "a", "c"}) {
		t.Errorf("got %q", got)
	}
	if got := Unique(nil); len(got) != 0 {
		t.Errorf("got %q", got)
	}
}

func BenchmarkTokens(b *testing.B) {
	s := strings.Repeat("应用撞到 MAX_USER_CONNECTIONS 时报 1203，MySQLConnectionsHigh 在顶满时也看得见。\n", 30)
	for b.Loop() {
		Tokens(s)
	}
}
