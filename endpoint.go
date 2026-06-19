package registry

// ProtocolType 下游微服务协议类型。
type ProtocolType string

const (
	// ProtocolGRPC 下游是 gRPC 服务。
	ProtocolGRPC ProtocolType = "GRPC"
	// ProtocolHTTP 下游是 HTTP/REST 服务。
	ProtocolHTTP ProtocolType = "HTTP"
)

// Endpoint 服务节点信息。
// 注册到 etcd 的数据结构，Bridge 据此进行路由和协议选择。
type Endpoint struct {
	Address  string            `json:"address"`  // 服务地址，如 "10.0.1.5:50051"
	Weight   uint32            `json:"weight"`   // 权重，用于负载均衡（默认 100）
	Protocol ProtocolType      `json:"protocol"` // 协议类型：GRPC / HTTP或者其他类型
	Region   string            `json:"region"`   // 区域，如 "cn-north-1"
	Version  string            `json:"version"`  // 版本，如 "v1"；为空表示无版本
	Tags     map[string]string `json:"tags"`     // 扩展标签，如 {"env": "prod"}
	Healthy  bool              `json:"healthy"`  // 健康状态
}
