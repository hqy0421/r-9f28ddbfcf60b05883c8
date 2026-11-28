package config

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	configv1 "github.com/go-kratos/gateway/api/gateway/config/v1"
	corsv1 "github.com/go-kratos/gateway/api/gateway/middleware/cors/v1"
	tracingv1 "github.com/go-kratos/gateway/api/gateway/middleware/tracing/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
)

func equalTo() *configv1.Gateway {
	return &configv1.Gateway{
		Name: "helloworld",
		Hosts: []string{
			"localhost",
			"127.0.0.1",
		},
		Endpoints: []*configv1.Endpoint{
			{
				Path:     "/helloworld/*",
				Protocol: configv1.Protocol_HTTP,
				Timeout:  &durationpb.Duration{Seconds: 1},
				Backends: []*configv1.Backend{
					{
						Target: "127.0.0.1:8000",
					},
				},
			},
			{
				Path:     "/helloworld.Greeter/*",
				Method:   "POST",
				Protocol: configv1.Protocol_GRPC,
				Timeout:  &durationpb.Duration{Seconds: 1},
				Backends: []*configv1.Backend{
					{
						Target: "127.0.0.1:9000",
					},
				},
				Retry: &configv1.Retry{
					Attempts:      3,
					PerTryTimeout: &durationpb.Duration{Nanos: 500000000},
					Conditions: []*configv1.Condition{
						{Condition: &configv1.Condition_ByStatusCode{ByStatusCode: "502-504"}},
						{Condition: &configv1.Condition_ByHeader{ByHeader: &configv1.ConditionHeader{
							Name:  "Grpc-Status",
							Value: "14",
						}}},
					},
				},
			},
		},
		Middlewares: []*configv1.Middleware{
			{
				Name: "cors",
				Options: asAny(&corsv1.Cors{
					AllowCredentials: true,
					AllowOrigins:     []string{".google.com"},
					AllowMethods:     []string{"GET", "POST", "OPTIONS"},
				}),
			},
			{
				Name: "tracing",
				Options: asAny(&tracingv1.Tracing{
					Endpoint: &tracingv1.Tracing_HttpEndpoint{
						HttpEndpoint: "localhost:4318",
					},
				}),
			},
		},
	}
}

func asAny(in proto.Message) *anypb.Any {
	out, err := anypb.New(in)
	if err != nil {
		panic(err)
	}
	return out
}

func TestFileLoader(t *testing.T) {
	fl := &FileLoader{
		confPath: "./fixtures/config.yaml",
	}
	cfg, err := fl.Load(context.TODO())
	if err != nil {
		t.Error(err)
	}

	left, err := protojson.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	right, err := protojson.Marshal(equalTo())
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("gateway config:\nloaded: %s\nshould equal to: %s\n", left, right)

	if !proto.Equal(cfg, equalTo()) {
		t.Errorf("inconsistent gateway config")
	}
}

func TestFileLoaderStreamIdleTimeout(t *testing.T) {
	const yamlConfig = `
name: stream-idle
endpoints:
  - path: /ws
    method: GET
    protocol: HTTP
    stream: true
    timeout: 1s
    idleTimeout: 30s
    backends:
      - target: '127.0.0.1:8000'
  - path: /plain
    method: GET
    protocol: HTTP
    stream: true
    timeout: 1s
    backends:
      - target: '127.0.0.1:8001'
`
	confPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(confPath, []byte(yamlConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := (&FileLoader{confPath: confPath}).Load(context.TODO())
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Endpoints) != 2 {
		t.Fatalf("expected 2 endpoints, got %d", len(cfg.Endpoints))
	}
	idle := cfg.Endpoints[0].GetIdleTimeout()
	if idle == nil || idle.AsDuration() != 30*time.Second {
		t.Fatalf("expected 30s idle timeout, got %v", idle)
	}
	if !cfg.Endpoints[0].GetStream() {
		t.Fatal("expected first endpoint to be a stream endpoint")
	}
	if cfg.Endpoints[1].GetIdleTimeout() != nil {
		t.Fatalf("endpoint without idleTimeout must stay unset, got %v", cfg.Endpoints[1].GetIdleTimeout())
	}
}
