package verify

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/testredis"
)

const (
	pay   = riskv1.Scene_SCENE_PAY
	claim = riskv1.Scene_SCENE_COUPON_CLAIM
)

func key(b byte) []byte { return bytes.Repeat([]byte{b}, MinKeyLen) }

func mustSigner(t *testing.T, keys ...[]byte) *Signer {
	t.Helper()
	s, err := NewSigner(keys, 0)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestVerifyIssueAndCheck(t *testing.T) {
	s := mustSigner(t, key(1))
	now := time.Unix(1_800_000_000, 500_000_000)
	token, exp, err := s.Issue(42, pay, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(token) > MaxTokenLen {
		t.Fatalf("token is %d chars, over MaxTokenLen", len(token))
	}
	// 过期时间往上取整到秒：不会比 TTL 短，最多长一秒。
	if d := exp.Sub(now); d < DefaultTTL || d >= DefaultTTL+time.Second {
		t.Errorf("token lives %v, want [%v, %v)", d, DefaultTTL, DefaultTTL+time.Second)
	}
	c, err := s.Check(token, 42, pay, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Nonce) != 2*nonceLen || !c.ExpireAt.Equal(exp) {
		t.Errorf("claims %+v, want a %d-char nonce and expiry %v", c, 2*nonceLen, exp)
	}
	// 两次签发的随机数不同：一次性是按它去重的。
	token2, _, _ := s.Issue(42, pay, now)
	c2, err := s.Check(token2, 42, pay, now)
	if err != nil || c2.Nonce == c.Nonce {
		t.Errorf("second token: nonce %q (first %q), err %v", c2.Nonce, c.Nonce, err)
	}
}

func TestVerifyCheckRejects(t *testing.T) {
	s := mustSigner(t, key(1))
	now := time.Unix(1_800_000_000, 0)
	token, exp, err := s.Issue(42, pay, now)
	if err != nil {
		t.Fatal(err)
	}
	other, _, _ := mustSigner(t, key(9)).Issue(42, pay, now)
	parts := strings.Split(token, ".")

	// 改载荷里的一位（把用户号改掉），签名不动。
	raw, _ := base64.RawURLEncoding.DecodeString(parts[1])
	raw[7] ^= 1
	tampered := parts[0] + "." + base64.RawURLEncoding.EncodeToString(raw) + "." + parts[2]

	cases := []struct {
		name  string
		token string
		user  int64
		scene riskv1.Scene
		at    time.Time
		want  error
	}{
		{"another user", token, 43, pay, now, ErrMismatch},
		{"another scene", token, 42, claim, now, ErrMismatch},
		{"last valid instant", token, 42, pay, exp.Add(-time.Nanosecond), nil},
		{"at expiry", token, 42, pay, exp, ErrExpired},
		{"after expiry", token, 42, pay, exp.Add(time.Hour), ErrExpired},
		{"signed with an unknown key", other, 42, pay, now, ErrSignature},
		// 改过的载荷：报的是签名不对，不是“不是你的”，因为内容不可信。
		{"tampered payload", tampered, 43, pay, now, ErrSignature},
		{"empty", "", 42, pay, now, ErrMalformed},
		{"no dots", "abc", 42, pay, now, ErrMalformed},
		{"unknown version", "v2." + parts[1] + "." + parts[2], 42, pay, now, ErrMalformed},
		{"short payload", "v1.AAAA." + parts[2], 42, pay, now, ErrMalformed},
		{"short mac", "v1." + parts[1] + ".AAAA", 42, pay, now, ErrMalformed},
		{"not base64", "v1.!!!!." + parts[2], 42, pay, now, ErrMalformed},
		{"padded base64", "v1." + parts[1] + "=." + parts[2], 42, pay, now, ErrMalformed},
		{"extra segment", token + ".x", 42, pay, now, ErrMalformed},
		{"too long", token + strings.Repeat("A", MaxTokenLen), 42, pay, now, ErrMalformed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := s.Check(tc.token, tc.user, tc.scene, tc.at)
			if !errors.Is(err, tc.want) {
				t.Errorf("got %v, want %v", err, tc.want)
			}
		})
	}
}

// 过期的、别人的凭证如果签名也不对，只能说签名不对：伪造的凭证探不出别的信息。
func TestVerifySignatureCheckedFirst(t *testing.T) {
	s := mustSigner(t, key(1))
	now := time.Unix(1_800_000_000, 0)
	forged, _, _ := mustSigner(t, key(9)).Issue(7, claim, now.Add(-time.Hour))
	if _, err := s.Check(forged, 42, pay, now); !errors.Is(err, ErrSignature) {
		t.Errorf("got %v, want ErrSignature", err)
	}
}

func TestVerifyKeyRotation(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	oldOnly := mustSigner(t, key(1))
	token, _, _ := oldOnly.Issue(42, pay, now)

	// 第一步：新密钥加在后面。仍然用旧的签，新旧都认。
	both := mustSigner(t, key(1), key(2))
	if _, err := both.Check(token, 42, pay, now); err != nil {
		t.Errorf("old token with both keys: %v", err)
	}
	// 第二步：新密钥挪到前面，用它签。还没更新的副本（只有旧在前、新在后）也认。
	newFirst := mustSigner(t, key(2), key(1))
	token2, _, _ := newFirst.Issue(42, pay, now)
	if _, err := both.Check(token2, 42, pay, now); err != nil {
		t.Errorf("new token on a replica that still signs with the old key: %v", err)
	}
	if _, err := newFirst.Check(token, 42, pay, now); err != nil {
		t.Errorf("old token after the new key became first: %v", err)
	}
	// 第三步：去掉旧密钥，旧凭证不认了。
	if _, err := mustSigner(t, key(2)).Check(token, 42, pay, now); !errors.Is(err, ErrSignature) {
		t.Errorf("old token after its key was removed: %v", err)
	}
}

func TestVerifyIssueRejectsBadInput(t *testing.T) {
	s := mustSigner(t, key(1))
	now := time.Unix(1_800_000_000, 0)
	for _, tc := range []struct {
		user  int64
		scene riskv1.Scene
	}{{0, pay}, {-1, pay}, {42, 0}, {42, -1}, {42, 256}} {
		if tok, _, err := s.Issue(tc.user, tc.scene, now); err == nil {
			t.Errorf("Issue(%d, %d) = %q, want an error", tc.user, tc.scene, tok)
		}
	}
}

func TestVerifyParseKeys(t *testing.T) {
	good := hex.EncodeToString(key(1))
	good2 := hex.EncodeToString(key(2))
	if keys, err := ParseKeys(""); err != nil || keys != nil {
		t.Errorf("empty: %v, %v", keys, err)
	}
	if keys, err := ParseKeys("  "); err != nil || keys != nil {
		t.Errorf("blank: %v, %v", keys, err)
	}
	keys, err := ParseKeys(" " + good + " , " + good2 + " ")
	if err != nil || len(keys) != 2 || !bytes.Equal(keys[0], key(1)) || !bytes.Equal(keys[1], key(2)) {
		t.Errorf("two keys: %d keys, %v", len(keys), err)
	}
	for _, bad := range []string{"zz", good[:62], good + ",", good + ",abcd"} {
		_, err := ParseKeys(bad)
		if err == nil {
			t.Errorf("ParseKeys(%q) succeeded", bad)
			continue
		}
		// 错误里不能带密钥的内容。
		if strings.Contains(err.Error(), good[:16]) {
			t.Errorf("error leaks key material: %v", err)
		}
	}
	if _, err := NewSigner(nil, 0); err == nil {
		t.Error("NewSigner with no keys succeeded")
	}
	if _, err := NewSigner([][]byte{key(1)[:16]}, 0); err == nil {
		t.Error("NewSigner with a short key succeeded")
	}
}

func FuzzVerifyCheck(f *testing.F) {
	s, _ := NewSigner([][]byte{key(1)}, 0)
	now := time.Unix(1_800_000_000, 0)
	token, _, _ := s.Issue(42, pay, now)
	f.Add(token)
	f.Add("v1..")
	f.Add("")
	f.Fuzz(func(t *testing.T, in string) {
		// 不 panic；除了原样的那个凭证，别的都不该通过。
		if _, err := s.Check(in, 42, pay, now); err == nil && in != token {
			t.Fatalf("accepted %q", in)
		}
	})
}

func TestVerifyNonceUsedOnce(t *testing.T) {
	rdb, prefix := testredis.New(t)
	n := NewNonces(rdb, prefix)
	now := time.Now()
	exp := now.Add(time.Minute)

	fresh, err := n.Use(t.Context(), "aa", "decision-1", exp, now)
	if err != nil || !fresh {
		t.Fatalf("first use: %v, %v", fresh, err)
	}
	// 同一个决策再来一次（客户端库的重试）：仍然算占到。
	if fresh, err := n.Use(t.Context(), "aa", "decision-1", exp, now); err != nil || !fresh {
		t.Errorf("retry by the same decision: %v, %v", fresh, err)
	}
	// 另一个决策拿同一个凭证：用过了。
	if fresh, err := n.Use(t.Context(), "aa", "decision-2", exp, now); err != nil || fresh {
		t.Errorf("second decision: %v, %v", fresh, err)
	}
	// 键活到凭证过期之后一点，不会更早消失。
	ttl, err := rdb.PTTL(t.Context(), prefix+"vt:aa").Result()
	if err != nil || ttl < time.Minute || ttl > time.Minute+2*time.Second {
		t.Errorf("ttl %v, %v", ttl, err)
	}
	// 已经过期的不占。
	if fresh, err := n.Use(t.Context(), "bb", "decision-3", now.Add(-time.Second), now); err != nil || fresh {
		t.Errorf("expired: %v, %v", fresh, err)
	}
}

// 同一个凭证被很多请求同时拿来用，只有一个能占到。
func TestVerifyNonceConcurrent(t *testing.T) {
	rdb, prefix := testredis.New(t)
	n := NewNonces(rdb, prefix)
	now := time.Now()
	exp := now.Add(time.Minute)
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		wins int
	)
	for i := range 50 {
		wg.Go(func() {
			fresh, err := n.Use(t.Context(), "cc", "d-"+string(rune('A'+i)), exp, now)
			if err != nil {
				t.Error(err)
				return
			}
			if fresh {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if wins != 1 {
		t.Errorf("%d requests used the same token, want 1", wins)
	}
}
