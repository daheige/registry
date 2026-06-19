package registry

import "context"

// Discovery 服务发现接口。
type Discovery interface {
	// Get 返回指定服务和版本的所有可用节点。
	Get(ctx context.Context, service, version string) ([]Endpoint, error)

	// GetEndpoints 返回指定服务的所有可用节点（不区分版本）。
	GetEndpoints(ctx context.Context, service string) ([]Endpoint, error)

	// String 返回发现中心名称。
	String() string
}
