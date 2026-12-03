package recon

import (
	"database/sql"
	"strconv"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/pkg/sharding"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/location"
)

// seedDeliveries 给热库里 n 笔已支付的订单各写一行配送信息和一条对得上的派单，返回这些订单。
// fixture 的 reset 不认识这两处，所以先清掉上一个用例留下的。
func seedDeliveries(f *fixture, loc *sql.DB, n int) []*testOrder {
	f.t.Helper()
	for i := range 2 {
		for _, s := range f.orderR.SlotsOf(i) {
			f.exec(f.primaries[i], "DELETE FROM "+sharding.Table("order_delivery", s))
		}
	}
	f.exec(loc, "DELETE FROM dispatches")
	var out []*testOrder
	for i := range n {
		region := "dense"
		if i%3 == 0 {
			region = "sparse"
		}
		o := f.pick(i, where(region, false, statusPaid))
		out = append(out, o)
		f.exec(f.primaryOf(o), "INSERT INTO "+sharding.Table("order_delivery", f.slotOf(o))+
			" (order_id, store_id, lat, lng, checked, zone_version, store_merchant_id, created_at) VALUES (?, ?, 31.2, 121.4, 1, 1, ?, ?)",
			o.id, 7, o.merchant, o.created)
		addDispatch(f, loc, o.id, o.user, 7, o.created)
	}
	return out
}

func addDispatch(f *fixture, loc *sql.DB, orderID, userID, storeID int64, at time.Time) {
	f.t.Helper()
	f.exec(loc, `INSERT INTO dispatches (order_id, user_id, store_id, city_id, store_lat, store_lng, dest_lat, dest_lng,
		status, attempt, next_match_at, deadline_at, paid_at, created_at, updated_at)
		VALUES (?, ?, ?, 1, 31.2, 121.4, 31.2, 121.4, 1, 1, ?, ?, ?, ?, ?)`, orderID, userID, storeID, at, at, at, at, at)
}

func TestDispatch(t *testing.T) {
	t.Parallel()
	f := newFixture(t, false)
	loc := testdb.New(t, location.Migrations, location.MigrationsDir)
	f.topo.Location = &DB{Name: "location", Conn: loc}
	one := func(id string, c Class) map[string]want { return map[string]want{PairDispatch: {id: c}} }
	runMutations(t, f, PairDispatch, []mutation{
		{name: "every paid delivery order has a dispatch", do: func(f *fixture) map[string]want {
			seedDeliveries(f, loc, 12)
			return nil
		}},
		// paid 事件丢了或者进了死信：订单付了款，没有人管它的配送。这是这一对最要抓的。
		{name: "paid order without a dispatch", do: func(f *fixture) map[string]want {
			o := seedDeliveries(f, loc, 12)[4]
			f.exec(loc, "DELETE FROM dispatches WHERE order_id = ?", o.id)
			return one(orderKey(o), OnlyLeft)
		}},
		{name: "dispatch for an order that is not paid", do: func(f *fixture) map[string]want {
			o := seedDeliveries(f, loc, 12)[1]
			f.exec(f.primaryOf(o), "UPDATE "+ordersTable(f.slotOf(o))+" SET status = ? WHERE order_id = ?", statusClosed, o.id)
			return one(orderKey(o), OnlyRight)
		}},
		{name: "dispatch for no order", do: func(f *fixture) map[string]want {
			seedDeliveries(f, loc, 12)
			id := f.newOrderID(sparseStart.Add(200*time.Hour), 1500)
			addDispatch(f, loc, id, 1500, 7, sparseStart)
			return one(strconv.FormatInt(id, 10), OnlyRight)
		}},
		{name: "store differs", do: func(f *fixture) map[string]want {
			o := seedDeliveries(f, loc, 12)[7]
			f.exec(loc, "UPDATE dispatches SET store_id = 8 WHERE order_id = ?", o.id)
			return one(orderKey(o), Mismatch)
		}},
		{name: "user differs", do: func(f *fixture) map[string]want {
			o := seedDeliveries(f, loc, 12)[2]
			f.exec(loc, "UPDATE dispatches SET user_id = user_id + 1 WHERE order_id = ?", o.id)
			return one(orderKey(o), Mismatch)
		}},
		// 派单走到哪一步、收货坐标都不比。
		{name: "dispatch progress and coordinates are not compared", do: func(f *fixture) map[string]want {
			o := seedDeliveries(f, loc, 12)[3]
			f.exec(loc, "UPDATE dispatches SET status = 5, attempt = 4, fail_reason = 'NO_RIDER', dest_lat = 0 WHERE order_id = ?", o.id)
			return nil
		}},
		// 不带配送的已支付订单不在这一对里：没有派单是对的。
		{name: "paid orders without delivery are out of scope", do: func(f *fixture) map[string]want {
			o := seedDeliveries(f, loc, 12)[5]
			f.exec(f.primaryOf(o), "DELETE FROM "+sharding.Table("order_delivery", f.slotOf(o))+" WHERE order_id = ?", o.id)
			return one(orderKey(o), OnlyRight) // 派单还在，配送信息没了：对不上
		}},
	})
}

func TestDispatchNeedsLocation(t *testing.T) {
	t.Parallel()
	if _, err := Build(PairDispatch, Topology{OrderPrimaries: []*DB{{Name: "o0"}, {Name: "o1"}}}); err == nil {
		t.Error("pair dispatch built without the location database")
	}
}
