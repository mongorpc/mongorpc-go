package mongorpc

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// WithTLS forces TLS, even for a loopback address. TLS is already the
// default for every other host.
func WithTLS() ClientOption {
	return func(o *ClientOptions) {
		o.Secure = true
	}
}

// WithInsecure sends traffic, including API keys and tokens, in plaintext.
// Use it only for a local or otherwise trusted network: loopback addresses
// are plaintext by default, every other host uses TLS unless this is set.
func WithInsecure() ClientOption {
	return func(o *ClientOptions) {
		o.Insecure = true
	}
}

// WithTLSConfig uses cfg for TLS, for full control over certificates. It
// implies TLS.
func WithTLSConfig(cfg *tls.Config) ClientOption {
	return func(o *ClientOptions) {
		o.TLSConfig = cfg
	}
}

// WithCACert trusts the PEM-encoded CA certificates in pem instead of the
// system pool, for a server with a private or self-signed CA. It implies TLS.
func WithCACert(pem []byte) ClientOption {
	return func(o *ClientOptions) {
		o.caPEM = append([]byte(nil), pem...)
	}
}

// WithCACertFile is WithCACert with the certificates read from path.
func WithCACertFile(path string) ClientOption {
	return func(o *ClientOptions) {
		o.caFile = path
	}
}

// WithServerName checks the server certificate against name instead of the
// dialled host, for example when connecting by IP address. It implies TLS.
func WithServerName(name string) ClientOption {
	return func(o *ClientOptions) {
		o.ServerName = name
	}
}

// wantsTLS reports whether any TLS-only setting was given.
func (o *ClientOptions) wantsTLS() bool {
	return o.Secure || o.TLSConfig != nil || o.caPEM != nil || o.caFile != "" || o.ServerName != ""
}

// transportCredentials picks TLS or plaintext for address: TLS unless the
// caller opted out with WithInsecure, or the address is loopback and no TLS
// setting was given.
func (o *ClientOptions) transportCredentials(address string) (grpc.DialOption, error) {
	creds, err := o.credentials(address)
	if err != nil {
		return nil, err
	}
	return grpc.WithTransportCredentials(creds), nil
}

func (o *ClientOptions) credentials(address string) (credentials.TransportCredentials, error) {
	if o.Insecure {
		if o.wantsTLS() {
			return nil, errors.New("mongorpc: WithInsecure cannot be combined with TLS options")
		}
		return insecure.NewCredentials(), nil
	}
	if !o.wantsTLS() && isLoopbackAddress(address) {
		return insecure.NewCredentials(), nil
	}
	cfg, err := o.tlsConfig()
	if err != nil {
		return nil, err
	}
	return credentials.NewTLS(cfg), nil
}

func (o *ClientOptions) tlsConfig() (*tls.Config, error) {
	var cfg *tls.Config
	if o.TLSConfig != nil {
		cfg = o.TLSConfig.Clone()
	} else {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	pem := o.caPEM
	if o.caFile != "" {
		b, err := os.ReadFile(o.caFile)
		if err != nil {
			return nil, fmt.Errorf("mongorpc: read CA file: %w", err)
		}
		pem = append(pem, b...)
	}
	if pem != nil {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("mongorpc: no valid PEM certificate in CA")
		}
		cfg.RootCAs = pool
	}
	if o.ServerName != "" {
		cfg.ServerName = o.ServerName
	}
	return cfg, nil
}

// isLoopbackAddress reports whether a gRPC target names this machine:
// localhost, *.localhost, 127.0.0.0/8, ::1 or a unix socket.
func isLoopbackAddress(target string) bool {
	if strings.HasPrefix(target, "unix:") || strings.HasPrefix(target, "unix-abstract:") {
		return true
	}
	// Strip a resolver scheme such as dns:/// or passthrough:///.
	if i := strings.Index(target, ":///"); i >= 0 {
		target = target[i+4:]
	} else if strings.HasPrefix(target, "dns://") {
		// dns://authority/host:port
		rest := strings.TrimPrefix(target, "dns://")
		if j := strings.Index(rest, "/"); j >= 0 {
			target = rest[j+1:]
		}
	}
	host := target
	if h, _, err := net.SplitHostPort(target); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.Trim(strings.ToLower(host), "[]"), ".")
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.IsLoopback()
	}
	return false
}
