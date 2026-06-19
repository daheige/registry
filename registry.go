package registry

// Registry 服务注册器接口。
type Registry interface {
	// Register 注册服务到注册中心。
	Register() error
	// Deregister 从注册中心注销服务。
	Deregister() error
	// String 返回注册中心名称。
	String() string
}
