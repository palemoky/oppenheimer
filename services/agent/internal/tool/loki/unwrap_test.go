package loki

import "testing"

func TestCheckUnwrap(t *testing.T) {
	cases := []struct {
		logql  string
		reject bool
	}{
		{`{app="order"} |= "error"`, false},
		{`sum by (level) (count_over_time({app="order"} | json [5m]))`, false},
		{`quantile_over_time(0.99, {app="gateway"} | json | status=200 | unwrap duration [5m])`, true},
		{`sum by (route) (avg_over_time({app="gateway"} | json | unwrap duration [5m]))`, true},
		{`max_over_time({app="gateway"} | logfmt |unwrap bytes [1m])`, true},
		{`quantile_over_time(0.99, {app="gateway"} | json | unwrap duration [5m]) by (service_name)`, false},
		{`avg_over_time({app="gateway"} | json | unwrap duration [5m] offset 10m) without (trace_id)`, false},
		{`quantile_over_time(0.99, {app="gateway"} | json | keep service_name | unwrap duration [5m])`, false},
		{`{app="order"} |= "unwrap failed"`, false},
	}
	for _, c := range cases {
		if err := checkUnwrap(c.logql); (err != nil) != c.reject {
			t.Errorf("%s: reject=%v, got %v", c.logql, c.reject, err)
		}
	}
}
