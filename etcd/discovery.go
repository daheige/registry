package etcd

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/daheige/registry"
)

// etcdDiscovery 基于 etcd 的服务发现实现。
type etcdDiscovery struct {
	client  *clientv3.Client
	prefix  string
	timeout time.Duration
}

// NewEtcdDiscovery 创建 etcd 服务发现器。
// prefix 与注册端保持一致，如 "/services"。
func NewEtcdDiscovery(etcdEndpoints []string, prefix string, timeout time.Duration) (registry.Discovery, error) {
	if timeout <= 0 {
		timeout = DefaultEtcdTimeout
	}

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   etcdEndpoints,
		DialTimeout: timeout,
	})
	if err != nil {
		return nil, err
	}

	if prefix == "" {
		prefix = "/services"
	}
	prefix = strings.TrimPrefix(prefix, "/")
	prefix = strings.TrimSuffix(prefix, "/")
	prefix = fmt.Sprintf("/%s", prefix)

	return &etcdDiscovery{
		client:  cli,
		prefix:  prefix,
		timeout: timeout,
	}, nil
}

// GetEndpoints 返回指定服务和版本的所有可用节点。
// 当 version 为空时，返回该服务下所有不区分版本的节点。
func (d *etcdDiscovery) GetEndpoints(ctx context.Context, service, version string) ([]registry.Endpoint, error) {
	prefix := d.servicePrefix(service, version)

	ctx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()

	resp, err := d.client.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("etcd get failed: %w", err)
	}

	kvs := resp.Kvs
	if version == "" {
		// version 为空时只取 service 下的直接子节点，避免把 /service/v1/xxx 也包含进来。
		kvs = filterDirectChildKvs(kvs, prefix)
	}

	return parseEndpoints(kvs), nil
}

// Get 基于指定的服务选择策略返回一个可用节点。
// 未指定策略时，默认使用 RoundRobinHandler。
func (d *etcdDiscovery) Get(ctx context.Context, service, version string, strategyHandler ...registry.StrategyHandler) (registry.Endpoint, error) {
	endpoints, err := d.GetEndpoints(ctx, service, version)
	if err != nil {
		return registry.Endpoint{}, err
	}
	if len(endpoints) == 0 {
		return registry.Endpoint{}, fmt.Errorf("no available endpoint for service %s version %s", service, version)
	}

	handler := registry.RoundRobinHandler
	if len(strategyHandler) > 0 && strategyHandler[0] != nil {
		handler = strategyHandler[0]
	}

	return handler(endpoints), nil
}

// String 返回发现中心名称。
func (d *etcdDiscovery) String() string {
	return "etcd"
}

// watch 是 etcd 内部监听实现，不暴露在 Discovery 公共接口中。
// 监听指定 service+version 的 Put/Delete 事件，触发后重新拉取全量 endpoints。
func (d *etcdDiscovery) watch(ctx context.Context, service, version string) (*etcdWatcher, error) {
	prefix := d.servicePrefix(service, version)

	// 先获取一次全量作为初始值。
	endpoints, err := d.GetEndpoints(ctx, service, version)
	if err != nil {
		return nil, err
	}

	watchCtx, cancel := context.WithCancel(ctx)
	w := &etcdWatcher{
		discovery: d,
		stopCh:    make(chan struct{}),
		updated:   make(chan struct{}, 1),
		cancel:    cancel,
		endpoints: endpoints,
	}

	go func() {
		defer close(w.updated)
		watchCh := d.client.Watch(watchCtx, prefix, clientv3.WithPrefix())
		for {
			select {
			case <-w.stopCh:
				return
			case resp, ok := <-watchCh:
				if !ok {
					return
				}
				if resp.Err() != nil {
					// 出错时忽略本次事件，等待下一次 watch 事件或重新初始化。
					continue
				}

				// 只在有 Put/Delete 变更时才重新加载全量数据。
				changed := false
				for _, event := range resp.Events {
					if event.Type == clientv3.EventTypePut || event.Type == clientv3.EventTypeDelete {
						changed = true
						break
					}
				}
				if !changed {
					continue
				}

				endpoints, err := d.GetEndpoints(watchCtx, service, version)
				if err != nil {
					continue
				}
				w.mu.Lock()
				w.endpoints = endpoints
				w.mu.Unlock()

				// 发送变更信号；如果上游未消费，覆盖旧信号避免阻塞。
				select {
				case w.updated <- struct{}{}:
				case <-w.stopCh:
					return
				}
			}
		}
	}()

	return w, nil
}

func (d *etcdDiscovery) servicePrefix(service, version string) string {
	service = sanitizeService(service)
	if version == "" {
		return fmt.Sprintf("%s/%s/", d.prefix, service)
	}

	return fmt.Sprintf("%s/%s/%s/", d.prefix, service, version)
}

// etcdWatcher etcd 监听器实现。
type etcdWatcher struct {
	discovery *etcdDiscovery
	stopCh    chan struct{}
	updated   chan struct{}
	cancel    context.CancelFunc
	once      sync.Once

	mu        sync.Mutex
	endpoints []registry.Endpoint
}

func (w *etcdWatcher) Next() ([]registry.Endpoint, error) {
	_, ok := <-w.updated
	if !ok {
		return nil, fmt.Errorf("watcher closed")
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	return w.endpoints, nil
}

func (w *etcdWatcher) Stop() {
	w.once.Do(func() {
		close(w.stopCh)
		if w.cancel != nil {
			w.cancel()
		}
	})
}

func parseEndpoints(kvs []*mvccpb.KeyValue) []registry.Endpoint {
	seen := make(map[string]struct{}, len(kvs)+1)
	var endpoints []registry.Endpoint
	for _, kv := range kvs {
		var ep registry.Endpoint
		if err := json.Unmarshal(kv.Value, &ep); err != nil {
			continue
		}
		if ep.Address == "" {
			continue
		}
		if _, ok := seen[ep.Address]; ok {
			continue
		}

		seen[ep.Address] = struct{}{}
		endpoints = append(endpoints, ep)
	}

	return endpoints
}

// sanitizeService 去除 service 首尾的多余斜杠，避免 etcd key 格式错误。
func sanitizeService(s string) string {
	return strings.Trim(s, "/")
}

// filterDirectChildKvs 过滤出 prefix 下的直接子节点，排除更深层的版本子目录。
// prefix 形如 /services/Hello.Greeter/，只保留 /services/Hello.Greeter/instanceID 这类 key。
func filterDirectChildKvs(kvs []*mvccpb.KeyValue, prefix string) []*mvccpb.KeyValue {
	var result []*mvccpb.KeyValue
	for _, kv := range kvs {
		suffix := strings.TrimPrefix(string(kv.Key), prefix)
		if suffix == "" || strings.Contains(suffix, "/") {
			continue
		}
		result = append(result, kv)
	}

	return result
}
