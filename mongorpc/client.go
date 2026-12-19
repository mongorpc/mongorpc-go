package mongorpc

import (
	"context"
	"crypto/tls"
	"time"

	pb "github.com/mongorpc/mongorpc-go/v2/gen/mongorpc/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// Client is a MongoRPC client.
type Client struct {
	conn    *grpc.ClientConn
	address string
	options *ClientOptions
	rpc     pb.MongoRPCClient
}

// ClientOptions configures the client.
type ClientOptions struct {
	// API key for authentication
	APIKey string
	// JWT token for authentication
	Token string
	// Connection timeout
	Timeout time.Duration
	// Secure forces TLS, even for a loopback address. TLS is the default
	// for every other host; see WithTLS.
	Secure bool
	// Insecure sends traffic in plaintext to any host; see WithInsecure.
	Insecure bool
	// TLSConfig, if set, is used for TLS; see WithTLSConfig.
	TLSConfig *tls.Config
	// ServerName overrides the name checked against the server
	// certificate; see WithServerName.
	ServerName string

	caPEM  []byte
	caFile string
}

// NewClient creates a new MongoRPC client.
//
// The connection uses TLS with the system root CAs unless address is a
// loopback address (localhost, 127.0.0.0/8, ::1) or a unix socket, so
// credentials never cross the network in plaintext. Use WithCACertFile for
// a private CA, WithTLS to force TLS locally, or WithInsecure to opt out.
func NewClient(address string, opts ...ClientOption) (*Client, error) {
	options := &ClientOptions{
		Timeout: 10 * time.Second,
	}
	for _, opt := range opts {
		opt(options)
	}

	creds, err := options.transportCredentials(address)
	if err != nil {
		return nil, err
	}
	dialOpts := []grpc.DialOption{creds}

	ctx, cancel := context.WithTimeout(context.Background(), options.Timeout)
	defer cancel()

	conn, err := grpc.DialContext(ctx, address, dialOpts...)
	if err != nil {
		return nil, err
	}

	return &Client{
		conn:    conn,
		address: address,
		options: options,
		rpc:     pb.NewMongoRPCClient(conn),
	}, nil
}

// ClientOption configures the client.
type ClientOption func(*ClientOptions)

// WithAPIKey sets the API key for authentication.
func WithAPIKey(key string) ClientOption {
	return func(o *ClientOptions) {
		o.APIKey = key
	}
}

// WithToken sets the JWT token for authentication.
func WithToken(token string) ClientOption {
	return func(o *ClientOptions) {
		o.Token = token
	}
}

// WithTimeout sets the connection timeout.
func WithTimeout(d time.Duration) ClientOption {
	return func(o *ClientOptions) {
		o.Timeout = d
	}
}

// Database returns a database handle.
func (c *Client) Database(name string) *Database {
	return &Database{
		client: c,
		name:   name,
	}
}

// Close closes the client connection.
func (c *Client) Close() error {
	return c.conn.Close()
}

// authContext adds authentication metadata to context.
func (c *Client) authContext(ctx context.Context) context.Context {
	if c.options.APIKey != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "x-api-key", c.options.APIKey)
	}
	if c.options.Token != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+c.options.Token)
	}
	return ctx
}
