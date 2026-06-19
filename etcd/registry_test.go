package etcd

import (
	"testing"

	"github.com/daheige/registry"
)

func TestServiceRegistryRegistryKey(t *testing.T) {
	r := &ServiceRegistry{
		prefix:     "/services",
		service:    "Hello.Greeter",
		version:    "v1",
		instanceID: "127.0.0.1-50051",
	}
	if got, want := r.registryKey(), "/services/Hello.Greeter/v1/127.0.0.1-50051"; got != want {
		t.Errorf("registryKey() = %q, want %q", got, want)
	}

	// version 为空时 key 应省略版本段。
	r.version = ""
	if got, want := r.registryKey(), "/services/Hello.Greeter/127.0.0.1-50051"; got != want {
		t.Errorf("registryKey() with empty version = %q, want %q", got, want)
	}

	// service 首尾斜杠应被去除
	r.service = "/Hello.Greeter/"
	r.version = "v1"
	if got, want := r.registryKey(), "/services/Hello.Greeter/v1/127.0.0.1-50051"; got != want {
		t.Errorf("registryKey() with slashes = %q, want %q", got, want)
	}
}

func TestEndpointVersionEmpty(t *testing.T) {
	// endpoint.Version 为空时，etcd key 中也保持为空。
	ep := registry.Endpoint{
		Address:  "127.0.0.1:50051",
		Protocol: registry.ProtocolGRPC,
		Healthy:  true,
	}
	if ep.Version != "" {
		t.Errorf("Endpoint.Version = %q, want empty", ep.Version)
	}

	r := &ServiceRegistry{
		prefix:     "/services",
		service:    "Hello.Greeter",
		version:    "",
		instanceID: "127.0.0.1-50051",
	}
	if got, want := r.registryKey(), "/services/Hello.Greeter/127.0.0.1-50051"; got != want {
		t.Errorf("registryKey() = %q, want %q", got, want)
	}
}

func TestServiceRegistryString(t *testing.T) {
	r := &ServiceRegistry{}
	if got, want := r.String(), "etcd"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
}
