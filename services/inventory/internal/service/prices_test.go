package service

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	inventoryv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/inventory/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/testdb"
)

func TestGetPrices(t *testing.T) {
	e := newEnv(t)
	e.seed(t, 1, 1500, 10)
	e.seed(t, 2, 990, 10)
	e.seed(t, 3, 0, 10)
	testdb.MustExec(t, e.db, `UPDATE sku_stock SET merchant_id = 9 WHERE sku_id = 2`)

	// 答复的次序跟请求走，不跟库里的次序走。
	resp, err := e.svc.GetPrices(t.Context(), &inventoryv1.GetPricesRequest{SkuIds: []int64{3, 1, 2}})
	if err != nil {
		t.Fatal(err)
	}
	want := []struct{ sku, price, merchant int64 }{{3, 0, 1}, {1, 1500, 1}, {2, 990, 9}}
	if len(resp.GetPrices()) != len(want) || resp.GetStale() {
		t.Fatalf("resp = %v", resp)
	}
	for i, w := range want {
		p := resp.GetPrices()[i]
		if p.GetSkuId() != w.sku || p.GetUnitPrice().GetAmount() != w.price || p.GetUnitPrice().GetCurrency() != "CNY" || p.GetMerchantId() != w.merchant {
			t.Errorf("prices[%d] = %v, want %+v", i, p, w)
		}
	}

	many := make([]int64, maxPriceSKUs+1)
	for i := range many {
		many[i] = int64(i + 1)
	}
	for name, tt := range map[string]struct {
		ids    []int64
		code   codes.Code
		reason string
	}{
		"none":          {nil, codes.InvalidArgument, errx.ReasonInvalidArgument},
		"too many":      {many, codes.InvalidArgument, errx.ReasonInvalidArgument},
		"duplicate":     {[]int64{1, 2, 1}, codes.InvalidArgument, errx.ReasonInvalidArgument},
		"non-positive":  {[]int64{1, 0}, codes.InvalidArgument, errx.ReasonInvalidArgument},
		"one not found": {[]int64{1, 404}, codes.NotFound, errx.ReasonSKUNotFound},
	} {
		_, err := e.svc.GetPrices(t.Context(), &inventoryv1.GetPricesRequest{SkuIds: tt.ids})
		if status.Code(err) != tt.code || errx.Reason(err) != tt.reason {
			t.Errorf("%s: err = %v, want %v %s", name, err, tt.code, tt.reason)
		}
	}
}
