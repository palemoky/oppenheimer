package envx_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/pkg/envx"
)

func TestUnsetReturnsDefaultWithoutRangeCheck(t *testing.T) {
	var env envx.Reader
	// -1 在范围之外：默认值是调用方的常量，不过检查。
	if got := env.Int64("ENVX_UNSET", -1, envx.Between(0, 9)); got != -1 {
		t.Errorf("Int64 = %d, want the default -1", got)
	}
	if got := env.Int("ENVX_UNSET", 7, envx.Min(1)); got != 7 {
		t.Errorf("Int = %d, want 7", got)
	}
	if got := env.Duration("ENVX_UNSET", time.Second); got != time.Second {
		t.Errorf("Duration = %s, want 1s", got)
	}
	if got := env.DurationOrZero("ENVX_UNSET", 0); got != 0 {
		t.Errorf("DurationOrZero = %s, want 0", got)
	}
	if got := env.String("ENVX_UNSET", "x"); got != "x" {
		t.Errorf("String = %q, want x", got)
	}
	if got := env.List("ENVX_UNSET", ""); got != nil {
		t.Errorf("List = %v, want nil", got)
	}
	if env.OnOff("ENVX_UNSET") {
		t.Error("OnOff = true for an unset variable")
	}
	if err := env.Err(); err != nil {
		t.Errorf("Err = %v, want nil", err)
	}
}

func TestValidValues(t *testing.T) {
	t.Setenv("ENVX_INT", "5")
	t.Setenv("ENVX_DUR", "250ms")
	t.Setenv("ENVX_ZERO", "0")
	t.Setenv("ENVX_LIST", " a, b ,c")
	t.Setenv("ENVX_ON", "on")
	t.Setenv("ENVX_OFF", "off")

	var env envx.Reader
	if got := env.Int("ENVX_INT", 1, envx.Between(5, 5)); got != 5 {
		t.Errorf("Int = %d, want 5", got)
	}
	if got := env.Duration("ENVX_DUR", time.Second); got != 250*time.Millisecond {
		t.Errorf("Duration = %s, want 250ms", got)
	}
	if got := env.DurationOrZero("ENVX_ZERO", time.Second); got != 0 {
		t.Errorf("DurationOrZero = %s, want 0", got)
	}
	if got, want := env.List("ENVX_LIST", "x"), []string{"a", "b", "c"}; !slices.Equal(got, want) {
		t.Errorf("List = %q, want %q", got, want)
	}
	if got, want := env.List("ENVX_UNSET", "d0,d1"), []string{"d0", "d1"}; !slices.Equal(got, want) {
		t.Errorf("List of the default = %q, want %q", got, want)
	}
	if !env.OnOff("ENVX_ON") || env.OnOff("ENVX_OFF") {
		t.Error("OnOff: want on = true and off = false")
	}
	if err := env.Err(); err != nil {
		t.Errorf("Err = %v, want nil", err)
	}
}

func TestInvalidValues(t *testing.T) {
	cases := []struct {
		name, value string
		read        func(*envx.Reader) any
		def         any
		wantErr     string
	}{
		{"not an integer", "abc", func(e *envx.Reader) any { return e.Int("ENVX_V", 3, envx.Min(1)) }, 3, "is not an integer"},
		{"below the minimum", "0", func(e *envx.Reader) any { return e.Int("ENVX_V", 3, envx.Min(1)) }, 3, "must be at least 1, got 0"},
		{"above the range", "100", func(e *envx.Reader) any { return e.Int64("ENVX_V", 3, envx.Between(0, 99)) }, int64(3), "must be between 0 and 99, got 100"},
		{"below the range", "-1", func(e *envx.Reader) any { return e.Int64("ENVX_V", 3, envx.Between(0, 99)) }, int64(3), "must be between 0 and 99, got -1"},
		{"not a duration", "5", func(e *envx.Reader) any { return e.Duration("ENVX_V", time.Second) }, time.Second, "is not a duration"},
		{"zero duration", "0s", func(e *envx.Reader) any { return e.Duration("ENVX_V", time.Second) }, time.Second, "must be positive"},
		{"negative duration", "-1s", func(e *envx.Reader) any { return e.DurationOrZero("ENVX_V", time.Second) }, time.Second, "must not be negative"},
		{"empty list entry", "a,,b", func(e *envx.Reader) any { return len(e.List("ENVX_V", "x")) }, 0, "has an empty entry"},
		{"trailing comma", "a,", func(e *envx.Reader) any { return len(e.List("ENVX_V", "x")) }, 0, "has an empty entry"},
		{"bad switch", "true", func(e *envx.Reader) any { return e.OnOff("ENVX_V") }, false, "must be on or off"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("ENVX_V", tc.value)
			var env envx.Reader
			if got := tc.read(&env); got != tc.def {
				t.Errorf("got %v, want the default %v", got, tc.def)
			}
			err := env.Err()
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) || !strings.Contains(err.Error(), "ENVX_V") {
				t.Errorf("Err = %v, want one that names ENVX_V and says %q", err, tc.wantErr)
			}
		})
	}
}

// 列表里常常是带密码的 DSN，报错时不能把值带出来。
func TestListErrorDoesNotLeakValue(t *testing.T) {
	t.Setenv("ENVX_DSNS", "root:s3cret@tcp(db:3306)/a,,root:s3cret@tcp(db:3306)/b")
	var env envx.Reader
	env.List("ENVX_DSNS", "")
	err := env.Err()
	if err == nil || strings.Contains(err.Error(), "s3cret") || !strings.Contains(err.Error(), "item 2 of 3") {
		t.Errorf("Err = %v, want one that names item 2 of 3 and does not contain the value", err)
	}
}

func TestKeepsFirstError(t *testing.T) {
	t.Setenv("ENVX_A", "x")
	t.Setenv("ENVX_B", "y")
	var env envx.Reader
	env.Int("ENVX_A", 1, envx.Min(1))
	env.Duration("ENVX_B", time.Second)
	if err := env.Err(); err == nil || !strings.Contains(err.Error(), "ENVX_A") {
		t.Errorf("Err = %v, want the error about ENVX_A", err)
	}
}
