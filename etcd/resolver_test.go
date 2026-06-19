package etcd

import (
	"net/url"
	"testing"

	"google.golang.org/grpc/resolver"
)

func TestParseTarget(t *testing.T) {
	cases := []struct {
		name    string
		target  resolver.Target
		service string
		version string
	}{
		{
			name:    "service with version",
			target:  resolver.Target{URL: url.URL{Path: "/Hello.Greeter/v1"}},
			service: "Hello.Greeter",
			version: "v1",
		},
		{
			name:    "service without version",
			target:  resolver.Target{URL: url.URL{Path: "/Hello.Greeter"}},
			service: "Hello.Greeter",
			version: "",
		},
		{
			name:    "empty path",
			target:  resolver.Target{URL: url.URL{Path: ""}},
			service: "",
			version: "",
		},
		{
			name:    "trailing slash",
			target:  resolver.Target{URL: url.URL{Path: "/Hello.Greeter/v1/"}},
			service: "Hello.Greeter",
			version: "v1",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			service, version := parseTarget(c.target)
			if service != c.service || version != c.version {
				t.Errorf("parseTarget(%+v) = (%q, %q), want (%q, %q)",
					c.target.URL.Path, service, version, c.service, c.version)
			}
		})
	}
}

func TestEtcdResolverBuilderEmptyService(t *testing.T) {
	b := NewEtcdResolverBuilder(nil, "")
	_, err := b.Build(resolver.Target{URL: url.URL{Path: "/"}}, nil, resolver.BuildOptions{})
	if err == nil {
		t.Fatal("Build with empty service expected error, got nil")
	}
}
