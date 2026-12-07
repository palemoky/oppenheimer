package prom

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net/url"
	"time"
)

// 这个文件是给模型以外的调用方（开场的概况，internal/brief）用的：返回解析好的结果，不排版。
// 用的是和工具同一个 client、同一种隐藏（tool.Hidden），只是不裁剪、不写给模型看的文本。

// Sample 是即时查询结果里的一条序列。原生直方图的样本没有 Value，不放进结果。
type Sample struct {
	Labels map[string]string
	// Value 可能是 NaN（比如 0/0）。
	Value float64
}

// Vector 是一次即时查询的结果。
type Vector struct {
	// Samples 已经去掉了标签指向隐藏命名空间的序列，顺序是 Prometheus 给的顺序。
	Samples []Sample
	// Raw 是 Prometheus 返回的完整响应体（没有去掉隐藏的序列），供事后核对，不给模型看。
	Raw []byte
	// Notes 是 Prometheus 附带的 warnings 和 infos。
	Notes []string
}

// QueryVector 在时刻 at 做一次即时查询（/api/v1/query），结果必须是 vector。
// 和 prom_query 一样去掉标签指向隐藏命名空间的序列；聚合掉了命名空间标签的结果认不出来，照常给。
// 时限由 ctx 给；返回的错误不带内部地址。
func QueryVector(ctx context.Context, cfg Config, query string, at time.Time) (Vector, error) {
	c := newClient(cfg)
	resp, err := c.get(ctx, "/api/v1/query", url.Values{"query": {query}, "time": {unixParam(at)}})
	if err != nil {
		return Vector{}, err
	}
	var d queryData
	if err := json.Unmarshal(resp.data, &d); err != nil {
		return Vector{}, fmt.Errorf("cannot parse the Prometheus query result: %w", err)
	}
	if d.ResultType != "vector" {
		return Vector{}, fmt.Errorf("unexpected Prometheus result type %q, want vector", d.ResultType)
	}
	var ss []series
	if err := json.Unmarshal(d.Result, &ss); err != nil {
		return Vector{}, fmt.Errorf("cannot parse the Prometheus vector result: %w", err)
	}
	out := Vector{Raw: resp.raw, Notes: resp.notes, Samples: make([]Sample, 0, len(ss))}
	for _, s := range ss {
		if s.Value == nil || c.hidden.Labels(s.Metric) {
			continue
		}
		out.Samples = append(out.Samples, Sample{Labels: s.Metric, Value: s.Value.float()})
	}
	return out, nil
}

// AlertsWithRaw 和 Alerts 一样读当前的告警（去掉隐藏命名空间的），另外返回 Prometheus 的完整响应体，
// 给需要留存原始结果的调用方（概况把它存进运行记录）。
func AlertsWithRaw(ctx context.Context, cfg Config) ([]Alert, []byte, error) {
	c := newClient(cfg)
	resp, err := c.get(ctx, "/api/v1/alerts", nil)
	if err != nil {
		return nil, nil, err
	}
	var data struct {
		Alerts []alert `json:"alerts"`
	}
	if err := json.Unmarshal(resp.data, &data); err != nil {
		return nil, nil, fmt.Errorf("cannot parse the Prometheus alerts: %w", err)
	}
	out := make([]Alert, 0, len(data.Alerts))
	for _, al := range data.Alerts {
		if c.hidden.Labels(al.Labels) {
			continue
		}
		out = append(out, Alert{Labels: al.Labels, Annotations: al.Annotations, State: al.State, ActiveAt: al.activeAt()})
	}
	return out, resp.raw, nil
}
