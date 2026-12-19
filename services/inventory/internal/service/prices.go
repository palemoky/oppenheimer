package service

import (
	"context"
	"slices"

	"google.golang.org/grpc/codes"

	inventoryv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/inventory/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/services/inventory/internal/store"
)

// maxPriceSKUs 是一次 GetPrices 最多查的 SKU 数，和一笔订单最多的行数一样。
const maxPriceSKUs = 100

// GetPrices 实现 InventoryServiceServer：一组 SKU 的单价和商家，给下单之前的试算用。
//
// 一条按主键的查询直接读库，不经过库存查询的缓存：那个缓存按 SKU 存的是 GetStock 的答复，里面没有商家，
// 试算又是一次要一组。读到的只供展示，下单时的价格以 Reserve 在事务里读到的为准。
// 库不通时答降级（toStatus），不答旧数：目前 stale 恒为 false。
func (s *Service) GetPrices(ctx context.Context, req *inventoryv1.GetPricesRequest) (*inventoryv1.GetPricesResponse, error) {
	ids := req.GetSkuIds()
	if len(ids) == 0 || len(ids) > maxPriceSKUs {
		return nil, invalidArgument("sku_ids must have 1 to %d entries", maxPriceSKUs)
	}
	sorted := slices.Sorted(slices.Values(ids))
	for i, id := range sorted {
		if id <= 0 {
			return nil, invalidArgument("sku ids must be positive")
		}
		if i > 0 && sorted[i-1] == id {
			return nil, invalidArgument("sku %d is given twice", id)
		}
	}
	var prices map[int64]store.SKUPrice
	err := s.dbCall(ctx, dbTimeout, func(ctx context.Context) (err error) {
		prices, err = s.store.GetPrices(ctx, ids)
		return err
	})
	if err != nil {
		return nil, s.toStatus(ctx, "get prices", err, "skus", len(ids))
	}
	resp := &inventoryv1.GetPricesResponse{Prices: make([]*inventoryv1.SKUPrice, len(ids))}
	for i, id := range ids {
		p, ok := prices[id]
		if !ok {
			return nil, errx.New(codes.NotFound, errx.ReasonSKUNotFound, "sku %d not found", id)
		}
		resp.Prices[i] = &inventoryv1.SKUPrice{SkuId: id, UnitPrice: toProtoMoney(p.UnitPrice), MerchantId: p.MerchantID}
	}
	return resp, nil
}
