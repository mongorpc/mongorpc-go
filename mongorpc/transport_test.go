package mongorpc

import (
	"context"
	"crypto/tls"
	"net"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	pb "github.com/mongorpc/mongorpc-go/v2/gen/mongorpc/v1"
)

// testdata holds a test-only CA and a server certificate for localhost,
// 127.0.0.1 and mongorpc.test, valid until 2126.

func TestIsLoopbackAddress(t *testing.T) {
	loopback := []string{
		"localhost:50051", "LOCALHOST:1", "localhost", "api.localhost:443",
		"127.0.0.1:50051", "127.9.9.9:1", "[::1]:50051", "::1",
		"dns:///localhost:50051", "passthrough:///127.0.0.1:1", "dns://8.8.8.8/localhost:1",
		"unix:///tmp/mongorpc.sock", "unix:relative.sock",
	}
	for _, a := range loopback {
		if !isLoopbackAddress(a) {
			t.Errorf("%q should be loopback", a)
		}
	}
	remote := []string{
		"api.example.com:443", "localhost.example.com:1", "10.0.0.1:50051",
		"0.0.0.0:50051", "[::]:1", "dns:///api.example.com:443", "127.0.0.1.nip.io:1",
	}
	for _, a := range remote {
		if isLoopbackAddress(a) {
			t.Errorf("%q should not be loopback", a)
		}
	}
}

func protocolFor(t *testing.T, address string, opts ...ClientOption) string {
	t.Helper()
	o := &ClientOptions{}
	for _, opt := range opts {
		opt(o)
	}
	creds, err := o.credentials(address)
	if err != nil {
		t.Fatalf("credentials(%q): %v", address, err)
	}
	return creds.Info().SecurityProtocol
}

func TestTransportSelection(t *testing.T) {
	tests := []struct {
		name    string
		address string
		opts    []ClientOption
		want    string
	}{
		{"remote defaults to TLS", "api.example.com:443", nil, "tls"},
		{"loopback defaults to plaintext", "localhost:50051", nil, "insecure"},
		{"explicit insecure remote", "api.example.com:443", []ClientOption{WithInsecure()}, "insecure"},
		{"WithTLS on loopback", "localhost:50051", []ClientOption{WithTLS()}, "tls"},
		{"CA implies TLS on loopback", "localhost:50051", []ClientOption{WithCACertFile("testdata/ca.pem")}, "tls"},
		{"server name implies TLS", "127.0.0.1:1", []ClientOption{WithServerName("mongorpc.test")}, "tls"},
		{"TLS config implies TLS", "localhost:1", []ClientOption{WithTLSConfig(&tls.Config{})}, "tls"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := protocolFor(t, tt.address, tt.opts...); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestTransportErrors(t *testing.T) {
	cases := map[string][]ClientOption{
		"insecure with CA":  {WithInsecure(), WithCACert([]byte("x"))},
		"insecure with TLS": {WithInsecure(), WithTLS()},
		"bad PEM":           {WithCACert([]byte("not a certificate"))},
		"missing CA file":   {WithCACertFile("testdata/missing.pem")},
	}
	for name, opts := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := NewClient("api.example.com:443", opts...); err == nil {
				t.Fatal("want an error")
			}
		})
	}
}

// startTLSServer serves gRPC over TLS with the test certificate and no
// services, so a call that completes the handshake returns Unimplemented.
func startTLSServer(t *testing.T) string {
	t.Helper()
	cert, err := tls.LoadX509KeyPair("testdata/server.pem", "testdata/server.key")
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.Creds(credentials.NewServerTLSFromCert(&cert)))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

func callCode(t *testing.T, rpc pb.MongoRPCClient) codes.Code {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := rpc.ListCollections(ctx, &pb.ListCollectionsRequest{})
	return status.Code(err)
}

func TestTLSHandshake(t *testing.T) {
	addr := startTLSServer(t)
	_, port, _ := net.SplitHostPort(addr)
	ca, err := os.ReadFile("testdata/ca.pem")
	if err != nil {
		t.Fatal(err)
	}

	t.Run("trusted CA", func(t *testing.T) {
		c, err := NewClient("localhost:"+port, WithCACert(ca), WithToken("secret"))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if got := callCode(t, c.rpc); got != codes.Unimplemented {
			t.Fatalf("got %v, want Unimplemented (handshake ok)", got)
		}
	})

	t.Run("server name override", func(t *testing.T) {
		c, err := NewClient(addr, WithCACertFile("testdata/ca.pem"), WithServerName("mongorpc.test"))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if got := callCode(t, c.rpc); got != codes.Unimplemented {
			t.Fatalf("got %v, want Unimplemented (handshake ok)", got)
		}
	})

	t.Run("untrusted server", func(t *testing.T) {
		c, err := NewClient("localhost:"+port, WithTLS())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if got := callCode(t, c.rpc); got != codes.Unavailable {
			t.Fatalf("got %v, want Unavailable (handshake must fail)", got)
		}
	})

	t.Run("admin client", func(t *testing.T) {
		a, err := NewAdminClient("localhost:"+port, "k", "s", WithCACertFile("testdata/ca.pem"))
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		if got := callCode(t, a.rpc); got != codes.Unimplemented {
			t.Fatalf("got %v, want Unimplemented (handshake ok)", got)
		}
	})
}
