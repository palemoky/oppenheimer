package httpapi

import (
	"encoding/json"
	"strings"
	"testing"

	inventoryv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/inventory/v1"
)

// 旧数的标记原样传给客户端；平时的响应里没有这个字段，和加它之前一样（ADR-0059）。
func TestToStockPassesStaleFlag(t *testing.T) {
	t.Parallel()
	fresh, err := json.Marshal(toStock(&inventoryv1.GetStockResponse{SkuId: 7, Available: 3}))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(fresh), "stale") {
		t.Errorf("fresh stock carries a stale field: %s", fresh)
	}
	stale, err := json.Marshal(toStock(&inventoryv1.GetStockResponse{SkuId: 7, Available: 3, Stale: true}))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(stale), `"stale":true`) {
		t.Errorf("stale stock lacks stale=true: %s", stale)
	}
}
