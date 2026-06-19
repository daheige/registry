# registry

`registry` 是一个轻量级的 Go 语言服务注册与发现库，提供统一的 `Registry`/`Discovery` 抽象接口，并内置基于 etcd 的实现以及 gRPC resolver，帮助HTTP服务/微服务快速完成服务注册、发现与调用。

## 核心特性

- **统一抽象接口**：`Registry` 负责服务注册与注销，`Discovery` 负责服务发现，业务代码与具体注册中心解耦。
- **etcd 实现**：内置基于 etcd 的服务注册、发现与 gRPC resolver，支持租约自动续期、异常自动重注册。
- **多协议支持**：服务节点支持 gRPC、HTTP 等协议标识，方便网关或客户端按协议路由。
- **版本管理**：支持按 `service + version` 注册与发现，也支持不区分版本聚合全部实例。
- **gRPC 原生集成**：提供自定义命名解析方案（scheme），客户端可直接通过 `etcd:///service/version` 调用下游服务。
- **轻量易用**：API 简洁，示例丰富，支持服务地址自动解析、权重、区域、标签等扩展字段。

## 架构设计

```
┌─────────────────┐      ┌─────────────────┐      ┌─────────────────┐
│   gRPC Client   │      │  Service Server │      │  Service Server │
│  (etcd resolver)│      │  (Registry)     │      │  (Registry)     │
└────────┬────────┘      └────────┬────────┘      └────────┬────────┘
         │                        │                        │
         │   Discover / Watch     │   Register / KeepAlive │   Register / KeepAlive
         │                        │                        │
         └────────────────────────┴────────────────────────┘
                                    │
                                    ▼
                           ┌─────────────────┐
                           │      etcd       │
                           │  /services/...  │
                           └─────────────────┘
```

### 包结构

| 包路径 | 职责 |
| --- | --- |
| `github.com/daheige/registry` | 抽象接口与类型：`Registry`、`Discovery`、`Endpoint`、地址解析工具 |
| `github.com/daheige/registry/etcd` | 基于 etcd 的具体实现与 gRPC resolver |

### 数据模型

每个服务实例注册到独立的 etcd key：

```
/{prefix}/{service}/{version}/{instance-id}
```

当 `version` 为空时，key 中省略版本段：

```
/{prefix}/{service}/{instance-id}
```

例如（prefix 为 `/services`）：

```
/services/Hello.Greeter/v1/127.0.0.1-50051
/services/Hello.Greeter/v1/127.0.0.1-50052
/services/Hello.Greeter/127.0.0.1-50051
```

- `instance-id` 默认使用 `Endpoint.Address` 的 sanitized 值，也可通过 `etcd.WithInstanceID("id")` 显式指定。
- prefix 首尾斜杠会被规范化，例如 `services/`、`/services` 最终都会变成 `/services`。
- service 首尾的多余斜杠会被去除，避免 etcd key 格式错误。

### 接口定义

```go
package registry

// Registry 服务注册器接口。
type Registry interface {
    Register() error
    Deregister() error
    String() string
}

// Discovery 服务发现接口。
type Discovery interface {
    // 返回指定服务和版本的所有可用节点；version 为空时聚合该服务下所有版本节点。
    GetEndpoints(ctx context.Context, service, version string) ([]Endpoint, error)

    // 根据指定策略返回一个可用节点；未指定策略时默认使用 RoundRobinHandler。
    Get(ctx context.Context, service, version string, strategyHandler ...StrategyHandler) (Endpoint, error)

    String() string
}

// StrategyHandler 服务实例选择策略。
type StrategyHandler func(endpoints []Endpoint) Endpoint

// Endpoint 服务节点信息。
type Endpoint struct {
    Address  string            `json:"address"`  // 服务地址，如 "10.0.1.5:50051"
    Weight   uint32            `json:"weight"`   // 权重，用于负载均衡（默认 100）
    Protocol ProtocolType      `json:"protocol"` // 协议类型：GRPC / HTTP
    Region   string            `json:"region"`   // 区域，如 "cn-north-1"
    Version  string            `json:"version"`  // 版本，如 "v1"；为空表示无版本
    Tags     map[string]string `json:"tags"`     // 扩展标签，如 {"env": "prod"}
    Healthy  bool              `json:"healthy"`  // 健康状态
}
```

## 快速开始

### 安装

```bash
go get github.com/daheige/registry
```

依赖要求：

- Go 1.25.9+
- etcd 3.x

### 启动 etcd

本地测试可以使用 Docker 快速启动：

```bash
docker run -d \
  --name etcd_test \
  --restart=always \
  -p 12379:2379 \
  -p 12380:2380 \
  quay.io/coreos/etcd:v3.5.1 \
  /usr/local/bin/etcd \
  --name etcd_test \
  --data-dir /etcd-data \
  --advertise-client-urls http://0.0.0.0:2379 \
  --listen-client-urls http://0.0.0.0:2379
```

## 服务端服务注册

### gRPC 服务注册

```go
package main

import (
    "log"
    "net"
    "time"

    "github.com/daheige/registry"
    "github.com/daheige/registry/etcd"
    "google.golang.org/grpc"
)

func main() {
    lis, err := net.Listen("tcp", ":50051")
    if err != nil {
        log.Fatal(err)
    }

    gs := grpc.NewServer()
    // 在这里注册你的 gRPC service...

    reg, err := etcd.NewServiceRegistry(
        []string{"127.0.0.1:12379"},
        "/services/",
        "order_service",
        registry.Endpoint{
            Address:  "10.0.1.5:50051",
            Weight:   100,
            Protocol: registry.ProtocolGRPC,
            Region:   "cn-north-1",
            Version:  "v1",
            Tags:     map[string]string{"env": "prod"},
            Healthy:  true,
        },
        etcd.WithTTL(10),
        etcd.WithEtcdTimeout(5*time.Second),
    )
    if err != nil {
        log.Fatal(err)
    }

    if err := reg.Register(); err != nil {
        log.Fatal(err)
    }
    defer reg.Deregister()

    log.Println("Order service starting on :50051")
    if err := gs.Serve(lis); err != nil {
        log.Fatal(err)
    }
}
```

### HTTP 服务注册

```go
package main

import (
    "log"
    "net/http"

    "github.com/daheige/registry"
    "github.com/daheige/registry/etcd"
)

func main() {
    mux := http.NewServeMux()
    // 在这里注册你的 handlers...

    reg, err := etcd.NewServiceRegistry(
        []string{"127.0.0.1:12379"},
        "/services/",
        "user_service",
        registry.Endpoint{
            Address:  ":8080",
            Weight:   100,
            Protocol: registry.ProtocolHTTP,
            Region:   "cn-north-1",
            Version:  "v1",
            Tags:     map[string]string{"env": "prod"},
            Healthy:  true,
        },
        etcd.WithTTL(10),
    )
    if err != nil {
        log.Fatal(err)
    }

    if err := reg.Register(); err != nil {
        log.Fatal(err)
    }
    defer reg.Deregister()

    log.Println("User service starting on :8080")
    if err := http.ListenAndServe(":8080", mux); err != nil {
        log.Fatal(err)
    }
}
```

### 注册器配置选项

`etcd.NewServiceRegistry` 支持以下选项：

| 选项 | 说明 |
| --- | --- |
| `etcd.WithTTL(ttl int64)` | etcd 租约 TTL，单位秒，默认 10 |
| `etcd.WithEtcdTimeout(timeout time.Duration)` | etcd 操作超时，默认 5 秒 |
| `etcd.WithInstanceID(id string)` | 自定义实例标识，用于构造唯一注册 key |
| `etcd.WithAuth(username, password string)` | 设置 etcd 认证用户名/密码 |
| `etcd.WithClient(client *clientv3.Client)` | 传入自定义 etcd client，代替内部自动创建 |

### 认证与自定义 client 示例

```go
// 使用用户名/密码连接 etcd
reg, err := etcd.NewServiceRegistry(
    []string{"127.0.0.1:12379"},
    "/services/",
    "order_service",
    registry.Endpoint{Address: "10.0.1.5:50051", Protocol: registry.ProtocolGRPC},
    etcd.WithAuth("root", "secret"),
    etcd.WithTTL(10),
)

// 或者传入已有的 etcd client（便于复用连接、统一配置）
cli, err := clientv3.New(clientv3.Config{Endpoints: []string{"127.0.0.1:12379"}})
if err != nil {
    log.Fatal(err)
}
reg, err = etcd.NewServiceRegistry(
    []string{"127.0.0.1:12379"},
    "/services/",
    "order_service",
    registry.Endpoint{Address: "10.0.1.5:50051", Protocol: registry.ProtocolGRPC},
    etcd.WithClient(cli),
)
```

## 客户端服务发现和调用

### 基础发现

```go
discovery, err := etcd.NewEtcdDiscovery(
    []string{"127.0.0.1:12379"},
    "/services",
    5*time.Second,
)
if err != nil {
    log.Fatal(err)
}

// 按 service + version 获取全部节点
endpoints, err := discovery.GetEndpoints(context.Background(), "order_service", "v1")
if err != nil {
    log.Fatal(err)
}

// 不区分版本获取全部节点
endpoints, err = discovery.GetEndpoints(context.Background(), "order_service", "")
if err != nil {
    log.Fatal(err)
}

// 使用默认策略（RoundRobinHandler）获取单个节点
endpoint, err := discovery.Get(context.Background(), "order_service", "v1")
if err != nil {
    log.Fatal(err)
}

// 使用自定义策略获取单个节点
endpoint, err = discovery.Get(context.Background(), "order_service", "v1", func(eps []registry.Endpoint) registry.Endpoint {
    return eps[0]
})
if err != nil {
    log.Fatal(err)
}
```

### 地址解析工具

```go
// 将 ":8080" 或 "[::]:8080" 解析为本机 IPv4 地址
addr, err := registry.Resolve(":8080") // "192.168.1.10:8080"
localIP, err := registry.LocalAddr()     // "192.168.1.10"
```

### gRPC Resolver 调用

客户端可以通过自定义 scheme 直接访问 etcd 发现的服务。

```go
discovery, err := etcd.NewEtcdDiscovery(
    []string{"127.0.0.1:12379"},
    "/services",
    5*time.Second,
)
if err != nil {
    log.Fatal(err)
}

// scheme 固定为 "etcd"
etcd.RegisterEtcdResolver(discovery)

conn, err := grpc.NewClient(
    "etcd:///order_service/v1",
    grpc.WithDefaultServiceConfig(`{"loadBalancingConfig": [{"round_robin":{}}]}`),
    grpc.WithTransportCredentials(insecure.NewCredentials()),
)
if err != nil {
    log.Fatal(err)
}
defer conn.Close()

// 使用 conn 创建 gRPC client 并发起调用...
```

也可以直接创建 `resolver.Builder`，便于在自定义 gRPC 客户端中显式注入：

```go
builder := etcd.NewEtcdResolverBuilder(discovery)
resolver.Register(builder)
```

## 注意事项

- `Endpoint.Address` 应为 `host:port` 格式，gRPC 场景不要带 `http://` 前缀。
- `Endpoint.Version` 为空时，etcd key 中省略版本段；发现端按 `service` 查询（version 传空）时会聚合所有版本。
- 发现端 `Discovery.GetEndpoints` 会按 `Address` 去重，不校验 `Healthy` 字段，请确保注册时按需设置健康状态并在业务侧过滤。
- `Discovery.Get` 用于按策略选择单个节点，未指定策略时默认使用 `RoundRobinHandler`。
- gRPC resolver 内部使用 etcd watch 监听服务变化，`Discovery` 公共接口不暴露 watch 方法。
- 多个实例只需使用不同 `Address`（或显式指定 `WithInstanceID`），即可同时注册而不互相覆盖。
- `Deregister()` 幂等且安全，程序优雅退出时建议通过 `defer` 调用。

## 许可证

[MIT License](LICENSE)
