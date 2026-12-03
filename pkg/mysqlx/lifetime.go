package mysqlx

import (
	"context"
	"database/sql/driver"
	"math/rand/v2"
	"time"
)

// lifetimeJitter 是每条连接的寿命最多比 ConnMaxLifetime 短多少（比例）：寿命在 [0.75, 1] 倍之间均匀取。
//
// database/sql 的 SetConnMaxLifetime 对整个池是同一个数。流量一起来时一起建的那批连接，过一个寿命之后在同一秒
// 到期、一起重建：平时是一小簇建连（握手、认证）的毛刺，数据库那时正好不让建新连接的话就是一道悬崖
// （阶段 4 的 V5：max_connections 被调小 25 分钟下单没事，压测开始后整 30 分钟所有池同时换连接，下单掉一半）。
// 每条连接各取一个寿命，把“同时”摊成一段。
const lifetimeJitter = 0.25

// poolConn 是 go-sql-driver 的连接实现的全部可选接口。包一层必须原样转出去：database/sql 和 otelsql 都按
// 类型断言决定走哪条路，漏掉一个（比如 SessionResetter）不会报错，只是悄悄换了行为。
type poolConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
	driver.SessionResetter
	driver.Validator
	driver.NamedValueChecker
}

// jitterConnector 给它建出来的每条连接定一个各自的到期时刻。
type jitterConnector struct {
	driver.Connector
	lifetime time.Duration
}

// withLifetimeJitter 包住 c。lifetime 是池的 ConnMaxLifetime，仍然要照常设在池上：它是上限，
// 也管这里管不到的连接（见 agedConn.IsValid）。
func withLifetimeJitter(c driver.Connector, lifetime time.Duration) driver.Connector {
	if time.Duration(float64(lifetime)*lifetimeJitter) <= 0 {
		return c
	}
	return jitterConnector{Connector: c, lifetime: lifetime}
}

func (c jitterConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	pc, ok := conn.(poolConn)
	if !ok {
		// 驱动少实现了哪个接口时宁可不抖动，也不包一层把别的接口藏掉。有测试核对真实的驱动连接包得上。
		return conn, nil
	}
	short := rand.N(time.Duration(float64(c.lifetime) * lifetimeJitter)) //nolint:gosec // 抖动不需要密码学强度的随机数
	return &agedConn{poolConn: pc, expireAt: time.Now().Add(c.lifetime - short)}, nil
}

// agedConn 过了自己的到期时刻就说自己无效。
type agedConn struct {
	poolConn
	expireAt time.Time
}

// IsValid 实现 driver.Validator。database/sql 在连接用完放回池子时问它，答 false 的连接被关掉而不是放回去，
// 所以到期的连接是在一次使用结束之后换掉的，不会打断进行中的语句或事务，调用方看不到错误。
//
// 到期之后一直没被用过的连接这里管不到，它由池的 ConnMaxIdleTime 和 ConnMaxLifetime 回收。
// 这样关掉的连接不计入 sql.DBStats 的 MaxLifetimeClosed。
func (c *agedConn) IsValid() bool {
	return c.poolConn.IsValid() && time.Now().Before(c.expireAt)
}
