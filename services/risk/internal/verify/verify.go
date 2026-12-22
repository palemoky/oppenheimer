// Package verify 签发和核对“验证过了”的凭证（设计文档 9b 第 4 节，ADR-0078）。
//
// 被风控要求验证的请求，客户端验证之后拿到一个凭证，带着它重发。凭证是自包含的：
//
//	v1.<载荷的 base64url>.<HMAC-SHA256 的 base64url>
//
// 载荷是定长的 33 字节：用户号（8）、场景（1）、过期时间的 Unix 秒（8）、随机数（16）。风控自己验签，不查库。
// 凭证绑定用户和场景：别人的、别的场景的不认。它只证明“几分钟内有人替这个用户过了一次验证”，
// 不绑定具体的订单（下单时还没有订单号）。
//
// 一次性由调用方用 Nonces 保证（Redis 里记下用过的随机数），不在这里：验签是纯计算，
// 一次性要一个会坏的依赖，两件事分开才能在 Redis 不可用时只放弃后一件。
package verify

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
)

const (
	// DefaultTTL 是凭证的寿命。够一个人验证完再点一次提交，不够攻击者攒着慢慢用。
	DefaultTTL = 5 * time.Minute
	// MinKeyLen 是密钥最短的字节数（HMAC-SHA256 的输出长度）。更短的密钥拒绝启动。
	MinKeyLen = 32
	// MaxTokenLen 是凭证文本的长度上限。真的凭证是 94 个字符；更长的不解析，直接算格式不对。
	MaxTokenLen = 128

	version    = "v1"
	payloadLen = 8 + 1 + 8 + 16
	nonceLen   = 16
)

// 核对失败的原因。调用方只需要知道“不认”，分开是为了指标和排查。
var (
	// ErrMalformed：不是这个格式（包括版本不认识）。
	ErrMalformed = errors.New("verify: malformed token")
	// ErrSignature：签名对不上任何一个密钥。伪造的，或者签它的密钥已经轮换掉了。
	ErrSignature = errors.New("verify: bad signature")
	// ErrExpired：过期了。
	ErrExpired = errors.New("verify: token expired")
	// ErrMismatch：签名是对的，但不是给这个用户、这个场景的。
	ErrMismatch = errors.New("verify: token is for another user or scene")
)

// Claims 是一个核对通过的凭证里的内容。
type Claims struct {
	// Nonce 是随机数的十六进制（32 个字符），用来做一次性的去重。
	Nonce string
	// ExpireAt 是过期时间。去重的键活到这个时候就够了。
	ExpireAt time.Time
}

// Signer 签发和核对凭证。并发安全（没有可变的状态）。
type Signer struct {
	// keys[0] 用来签；全部用来验。轮换：先把新密钥加在后面部署一遍（所有副本都认它），再把它挪到最前面
	// （开始用它签），等旧凭证都过期（一个 TTL）之后去掉旧的。
	keys [][]byte
	ttl  time.Duration
}

// ParseKeys 解析逗号分隔的十六进制密钥（环境变量 RISK_VERIFY_KEYS）。空字符串返回 nil：功能没开。
func ParseKeys(s string) ([][]byte, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, nil
	}
	var keys [][]byte
	for i, part := range strings.Split(s, ",") {
		k, err := hex.DecodeString(strings.TrimSpace(part))
		if err != nil {
			// 不把内容拼进错误：它是密钥。
			return nil, fmt.Errorf("verify: key %d is not hex", i)
		}
		if len(k) < MinKeyLen {
			return nil, fmt.Errorf("verify: key %d is %d bytes, need at least %d", i, len(k), MinKeyLen)
		}
		keys = append(keys, k)
	}
	return keys, nil
}

// NewSigner 创建 Signer。keys 不能为空；ttl 不填用 DefaultTTL。
func NewSigner(keys [][]byte, ttl time.Duration) (*Signer, error) {
	if len(keys) == 0 {
		return nil, errors.New("verify: no keys")
	}
	for i, k := range keys {
		if len(k) < MinKeyLen {
			return nil, fmt.Errorf("verify: key %d is %d bytes, need at least %d", i, len(k), MinKeyLen)
		}
	}
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	return &Signer{keys: keys, ttl: ttl}, nil
}

// TTL 是签出来的凭证的寿命。
func (s *Signer) TTL() time.Duration { return s.ttl }

// Issue 给 userID 在 scene 上签一个凭证，从 now 起 TTL 内有效。
func (s *Signer) Issue(userID int64, scene riskv1.Scene, now time.Time) (token string, expireAt time.Time, err error) {
	if userID <= 0 || scene <= 0 || scene > 255 {
		return "", time.Time{}, errors.New("verify: user and scene are required")
	}
	// 过期时间只有秒的精度：往上取，凭证不会比 TTL 短。
	expireAt = now.Add(s.ttl).Truncate(time.Second)
	if expireAt.Before(now.Add(s.ttl)) {
		expireAt = expireAt.Add(time.Second)
	}
	var p [payloadLen]byte
	binary.BigEndian.PutUint64(p[0:8], uint64(userID))           //nolint:gosec // G115: 上面查过是正数
	p[8] = byte(scene)                                           //nolint:gosec // G115: 上面查过不超过 255
	binary.BigEndian.PutUint64(p[9:17], uint64(expireAt.Unix())) //nolint:gosec // G115: 现在之后的时间
	if _, err := rand.Read(p[17:]); err != nil {
		return "", time.Time{}, fmt.Errorf("verify: read random: %w", err)
	}
	enc := base64.RawURLEncoding
	return version + "." + enc.EncodeToString(p[:]) + "." + enc.EncodeToString(sign(s.keys[0], p[:])), expireAt, nil
}

// Check 核对凭证：格式、签名、是不是给这个用户和场景的、过没过期。它不管一次性。
//
// 检查的次序是有意的：先验签，再看内容。签名不对的凭证，它的内容（用户、过期时间）是别人随便写的，
// 不能据此告诉调用方“过期了”还是“不是你的”。
func (s *Signer) Check(token string, userID int64, scene riskv1.Scene, now time.Time) (Claims, error) {
	if len(token) > MaxTokenLen {
		return Claims{}, ErrMalformed
	}
	ver, rest, ok := strings.Cut(token, ".")
	if !ok || ver != version {
		return Claims{}, ErrMalformed
	}
	payloadText, macText, ok := strings.Cut(rest, ".")
	if !ok {
		return Claims{}, ErrMalformed
	}
	enc := base64.RawURLEncoding
	payload, err := enc.DecodeString(payloadText)
	if err != nil || len(payload) != payloadLen {
		return Claims{}, ErrMalformed
	}
	mac, err := enc.DecodeString(macText)
	if err != nil || len(mac) != sha256.Size {
		return Claims{}, ErrMalformed
	}
	valid := false
	for _, k := range s.keys {
		// hmac.Equal 的用时不随内容变。每个密钥都比一遍，不在第一个对上的地方停：密钥只有一两个，
		// 省不了什么，而“是第几个密钥签的”不该从用时里看出来。
		if hmac.Equal(mac, sign(k, payload)) {
			valid = true
		}
	}
	if !valid {
		return Claims{}, ErrSignature
	}
	tokenUser := int64(binary.BigEndian.Uint64(payload[0:8])) //nolint:gosec // G115: 签的时候是正的 int64
	tokenScene := riskv1.Scene(payload[8])
	expireAt := time.Unix(int64(binary.BigEndian.Uint64(payload[9:17])), 0) //nolint:gosec // G115: 同上
	if tokenUser != userID || tokenScene != scene {
		return Claims{}, ErrMismatch
	}
	if !now.Before(expireAt) {
		return Claims{}, ErrExpired
	}
	return Claims{Nonce: hex.EncodeToString(payload[17:]), ExpireAt: expireAt}, nil
}

func sign(key, payload []byte) []byte {
	h := hmac.New(sha256.New, key)
	// 版本也在签名里：以后换载荷的格式时，旧版本的签名不能被搬到新版本上用。
	h.Write([]byte(version))
	h.Write([]byte{'.'})
	h.Write(payload)
	return h.Sum(nil)
}
