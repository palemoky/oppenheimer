package httpapi

import (
	"math"
	"strings"
	"testing"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/services/gateway/internal/httpapi/oas"
)

func TestAddressKey(t *testing.T) {
	for _, tc := range []struct {
		name     string
		lat, lng float64
		want     string
	}{
		{"round down and up", 31.23456789, 121.4737001, "31.2346,121.4737"},
		{"exact", 31.2345, 121.4737, "31.2345,121.4737"},
		{"negative", -33.86881, -151.20931, "-33.8688,-151.2093"},
		{"negative rounds away from zero", -0.00006, -0.00004, "-0.0001,-0.0000"},
		// 进位跨过整数位。
		{"carry across a digit", 9.99996, 179.99999, "10.0000,180.0000"},
		{"zero", 0, 0, "0.0000,0.0000"},
		{"NaN lat", math.NaN(), 1, ""},
		{"NaN lng", 1, math.NaN(), ""},
		{"+Inf", math.Inf(1), 1, ""},
		{"-Inf", 1, math.Inf(-1), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := addressKey(tc.lat, tc.lng); got != tc.want {
				t.Errorf("addressKey(%v, %v) = %q, want %q", tc.lat, tc.lng, got, tc.want)
			}
		})
	}
}

func TestDeviceID(t *testing.T) {
	long := oas.DeviceId(make([]byte, maxDeviceIDLen+1))
	limit := oas.DeviceId(make([]byte, maxDeviceIDLen))
	short := oas.DeviceId("dev-1")
	for _, tc := range []struct {
		name string
		in   *oas.DeviceId
		want string
	}{
		{"absent", nil, ""},
		{"normal", &short, "dev-1"},
		{"at the limit", &limit, limit},
		{"too long is dropped", &long, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := deviceID(tc.in); got != tc.want {
				t.Errorf("deviceID = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestParseRiskFailPolicy(t *testing.T) {
	const (
		order  = riskv1.Scene_SCENE_ORDER_SUBMIT
		coupon = riskv1.Scene_SCENE_COUPON_CLAIM
		pay    = riskv1.Scene_SCENE_PAY
	)
	// want 依次是 order_submit、coupon_claim、pay 是否放行。
	for _, tc := range []struct {
		name    string
		in      string
		want    [3]bool
		wantErr bool
	}{
		{"empty is the default", "", [3]bool{true, false, true}, false},
		{"full", "order_submit:closed,coupon_claim:open,pay:closed", [3]bool{false, true, false}, false},
		{"partial keeps the rest", "coupon_claim:open", [3]bool{true, true, true}, false},
		{"partial closes one", "pay:closed", [3]bool{true, false, false}, false},
		{"spaces", " order_submit : closed , coupon_claim:open ,", [3]bool{false, true, true}, false},
		{"unknown scene", "refund:open", [3]bool{}, true},
		{"missing colon", "order_submit", [3]bool{}, true},
		{"bad mode", "order_submit:maybe", [3]bool{}, true},
		{"empty mode", "order_submit:", [3]bool{}, true},
		{"one bad entry fails the whole string", "pay:closed,bogus:open", [3]bool{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := ParseRiskFailPolicy(tc.in)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			if got := [3]bool{p[order], p[coupon], p[pay]}; got != tc.want {
				t.Errorf("policy = %v, want %v", got, tc.want)
			}
		})
	}
	if d := DefaultRiskFailPolicy(); !d[order] || d[coupon] || !d[pay] {
		t.Errorf("default policy = %v, want order open, coupon closed, pay open", d)
	}
}

func TestRiskHopTimeouts(t *testing.T) {
	if RiskHopTimeout <= RiskHopBudget {
		t.Errorf("RiskHopTimeout %v must exceed RiskHopBudget %v", RiskHopTimeout, RiskHopBudget)
	}
	if RiskHopBudget >= DownstreamHopBudget {
		t.Errorf("RiskHopBudget %v must be below DownstreamHopBudget %v", RiskHopBudget, DownstreamHopBudget)
	}
}

func TestRiskToken(t *testing.T) {
	empty := oas.RiskToken("")
	short := oas.RiskToken("tok")
	limit := strings.Repeat("t", maxRiskTokenLen)
	long := strings.Repeat("t", maxRiskTokenLen+1)
	for _, tc := range []struct {
		name string
		in   *oas.RiskToken
		want string
	}{
		{"absent", nil, ""},
		{"empty", &empty, ""},
		{"normal", &short, "tok"},
		{"at the limit", &limit, limit},
		{"too long is dropped", &long, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := riskToken(tc.in); got != tc.want {
				t.Errorf("riskToken = %q, want %q", got, tc.want)
			}
		})
	}
}
