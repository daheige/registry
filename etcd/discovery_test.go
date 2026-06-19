package etcd

import (
	"testing"

	"go.etcd.io/etcd/api/v3/mvccpb"
)

func TestEtcdDiscoveryString(t *testing.T) {
	d := &etcdDiscovery{}
	if got, want := d.String(), "etcd"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
}

func TestEtcdDiscoveryServicePrefix(t *testing.T) {
	d := &etcdDiscovery{prefix: "/services"}
	if got, want := d.servicePrefix("Hello.Greeter", "v1"), "/services/Hello.Greeter/v1/"; got != want {
		t.Errorf("servicePrefix() = %q, want %q", got, want)
	}

	// version 为空时 prefix 应省略版本段。
	if got, want := d.servicePrefix("Hello.Greeter", ""), "/services/Hello.Greeter/"; got != want {
		t.Errorf("servicePrefix() with empty version = %q, want %q", got, want)
	}

	// service 首尾斜杠应被去除
	if got, want := d.servicePrefix("/Hello.Greeter/", "v1"), "/services/Hello.Greeter/v1/"; got != want {
		t.Errorf("servicePrefix() with slashes = %q, want %q", got, want)
	}
}

func TestFilterDirectChildKvs(t *testing.T) {
	prefix := "/services/Hello.Greeter/"
	kvs := []*mvccpb.KeyValue{
		{Key: []byte("/services/Hello.Greeter/127.0.0.1-50051")},
		{Key: []byte("/services/Hello.Greeter/127.0.0.1-50052")},
		{Key: []byte("/services/Hello.Greeter/v1/127.0.0.1-50051")},
		{Key: []byte("/services/Hello.Greeter/v2/127.0.0.1-50051")},
	}

	filtered := filterDirectChildKvs(kvs, prefix)
	if len(filtered) != 2 {
		t.Fatalf("filterDirectChildKvs returned %d kvs, want 2", len(filtered))
	}

	want := map[string]bool{
		"/services/Hello.Greeter/127.0.0.1-50051": true,
		"/services/Hello.Greeter/127.0.0.1-50052": true,
	}
	for _, kv := range filtered {
		if !want[string(kv.Key)] {
			t.Errorf("unexpected key: %s", string(kv.Key))
		}
	}
}
