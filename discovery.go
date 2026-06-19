package registry

import (
	"context"
	"math/rand"
	"time"
)

// Discovery 服务发现接口。
type Discovery interface {
	// GetEndpoints 返回指定服务和版本的所有可用节点。
	// 当 version 为空时，返回该服务下所有不区分版本的节点。
	GetEndpoints(ctx context.Context, service, version string) ([]Endpoint, error)

	// Get 根据指定的策略，返回一个可用节点
	// returns an available service instance based on the specified service selection strategy.
	// default selection strategy is RoundRobinHandler
	Get(ctx context.Context, service, version string, strategyHandler ...StrategyHandler) (Endpoint, error)

	// String 返回发现中心名称。
	String() string
}

// StrategyHandler service selection strategy
type StrategyHandler func(endpoints []Endpoint) Endpoint

// RoundRobinHandler returns a random service instance.
func RoundRobinHandler(endpoints []Endpoint) Endpoint {
	r := rand.New(rand.NewSource(time.Now().UnixNano()))

	// 生成一个随机索引
	randomIndex := r.Intn(len(endpoints))
	// 通过随机索引获取元素
	service := endpoints[randomIndex]
	return service
}
