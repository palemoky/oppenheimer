package engine

import "github.com/palemoky/oppenheimer/pkg/otelx"

var (
	meter = otelx.Meter("github.com/palemoky/oppenheimer/services/risk/internal/engine")

	// 发布工具会先编译，所以这个数平时是 0。不是 0 说明有人绕过工具改了库，或者求值器升级后旧版本编译不过了。
	ruleSetRejections = otelx.Counter(meter, "risk.rule_set.rejections",
		"生效指针指向的规则集编译不过、副本拒绝切换的次数（每个坏版本每个副本记一次）")
)
