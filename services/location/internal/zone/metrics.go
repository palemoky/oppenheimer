package zone

import (
	"time"

	"github.com/palemoky/oppenheimer/pkg/otelx"
)

var meter = otelx.Meter("github.com/palemoky/oppenheimer/services/location/internal/zone")

// RegisterMetrics 登记配送范围缓存的三个指标，都没有标签，都是导出时现读内存里的状态：
//
//   - location.zones.loaded：内存里的配送范围个数。各个副本应该相同；不同就是有副本没跟上。
//   - location.zones.refresh.age_ms：距离上一次成功的刷新过了多少毫秒。正常在刷新间隔（5 秒）上下；
//     一直涨说明刷新在失败，这个副本答的是越来越旧的范围。还没有成功过时不上报。
//   - location.zones.rejected：累计丢掉的不合法的多边形。不是 0 就说明有人绕过校验改了表。
//
// 返回的 unregister 在服务停止时调用。
func (c *Cache) RegisterMetrics() (unregister func(), err error) {
	var unregisters []func()
	undo := func() {
		for _, u := range unregisters {
			u()
		}
	}
	add := func(u func(), err error) error {
		if err != nil {
			undo()
			return err
		}
		unregisters = append(unregisters, u)
		return nil
	}
	if err := add(otelx.ObserveGauge(meter, "location.zones.loaded", "内存里的配送范围个数",
		func() int64 { return int64(c.Stats().Zones) })); err != nil {
		return nil, err
	}
	if err := add(otelx.ObserveGauge(meter, "location.zones.refresh.age_ms", "距离上一次成功刷新配送范围过了多少毫秒",
		func() int64 {
			at := c.Stats().RefreshedAt
			if at.IsZero() {
				return 0
			}
			return time.Since(at).Milliseconds()
		})); err != nil {
		return nil, err
	}
	if err := add(otelx.ObserveCounter(meter, "location.zones.rejected", "装载时因为不是合法的多边形而丢掉的配送范围（累计）",
		func() int64 { return c.Stats().Rejected })); err != nil {
		return nil, err
	}
	return undo, nil
}
