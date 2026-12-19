package mongorpc

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	pb "github.com/mongorpc/mongorpc-go/v2/gen/mongorpc/v1"
)

// AdminClient provides elevated access to MongoRPC with rule bypass.
type AdminClient struct {
	conn        *grpc.ClientConn
	rpc         pb.MongoRPCClient
	adminKey    string
	adminSecret string
}

// NewAdminClient creates an admin client with API key authentication.
// Admin clients bypass all security rules on the server.
//
// Transport security works as in NewClient: TLS unless address is loopback,
// configurable with WithTLS, WithCACert, WithCACertFile, WithTLSConfig,
// WithServerName and WithInsecure. Other options are ignored.
func NewAdminClient(address, adminKey, adminSecret string, opts ...ClientOption) (*AdminClient, error) {
	options := &ClientOptions{}
	for _, opt := range opts {
		opt(options)
	}
	creds, err := options.transportCredentials(address)
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(address, creds)
	if err != nil {
		return nil, err
	}

	return &AdminClient{
		conn:        conn,
		rpc:         pb.NewMongoRPCClient(conn),
		adminKey:    adminKey,
		adminSecret: adminSecret,
	}, nil
}

// Close closes the admin client connection.
func (a *AdminClient) Close() error {
	return a.conn.Close()
}

// adminContext adds admin credentials to the context.
func (a *AdminClient) adminContext(ctx context.Context) context.Context {
	md := metadata.Pairs(
		"x-admin-key", a.adminKey,
		"x-admin-secret", a.adminSecret,
	)
	return metadata.NewOutgoingContext(ctx, md)
}

// Database returns an AdminDatabase handle for the specified database.
func (a *AdminClient) Database(name string) *AdminDatabase {
	return &AdminDatabase{
		client: a,
		name:   name,
	}
}

// AdminDatabase provides admin operations on a database.
type AdminDatabase struct {
	client *AdminClient
	name   string
}

// Collection returns an AdminCollection handle for the specified collection.
func (d *AdminDatabase) Collection(name string) *AdminCollection {
	return &AdminCollection{
		database: d,
		name:     name,
	}
}

// AdminCollection provides admin operations on a collection.
// All operations bypass security rules.
type AdminCollection struct {
	database *AdminDatabase
	name     string
}

// ctx returns the admin context.
func (c *AdminCollection) ctx(ctx context.Context) context.Context {
	return c.database.client.adminContext(ctx)
}

// rpc returns the gRPC client.
func (c *AdminCollection) rpc() pb.MongoRPCClient {
	return c.database.client.rpc
}

// InsertOne inserts a single document (bypasses rules).
func (c *AdminCollection) InsertOne(ctx context.Context, doc Document) (*InsertResult, error) {
	resp, err := c.rpc().CreateDocument(c.ctx(ctx), &pb.CreateDocumentRequest{
		Database:   c.database.name,
		Collection: c.name,
		Document:   toProtoDocument(doc),
	})
	if err != nil {
		return nil, err
	}

	result := fromProtoDocument(resp.Document)
	id, _ := result["_id"].(string)
	return &InsertResult{InsertedID: id}, nil
}

// FindByID finds a single document by ID (bypasses rules).
func (c *AdminCollection) FindByID(ctx context.Context, id string) (Document, error) {
	resp, err := c.rpc().GetDocument(c.ctx(ctx), &pb.GetDocumentRequest{
		Database:   c.database.name,
		Collection: c.name,
		Id:         &pb.ObjectId{Hex: id},
	})
	if err != nil {
		return nil, err
	}

	return fromProtoDocument(resp.Document), nil
}

// Find finds documents matching the filter (bypasses rules).
func (c *AdminCollection) Find(ctx context.Context, filter Filter, opts ...FindOptions) ([]Document, error) {
	req := &pb.ListDocumentsRequest{
		Database:   c.database.name,
		Collection: c.name,
		Filter:     toProtoFilter(filter),
	}

	for _, opt := range opts {
		if opt.Limit > 0 {
			req.PageSize = int32(opt.Limit)
		}
	}

	resp, err := c.rpc().ListDocuments(c.ctx(ctx), req)
	if err != nil {
		return nil, err
	}

	docs := make([]Document, len(resp.Documents))
	for i, d := range resp.Documents {
		docs[i] = fromProtoDocument(d)
	}

	return docs, nil
}

// UpdateByID updates a document by ID (bypasses rules).
func (c *AdminCollection) UpdateByID(ctx context.Context, id string, update Update) (*UpdateResult, error) {
	resp, err := c.rpc().UpdateDocument(c.ctx(ctx), &pb.UpdateDocumentRequest{
		Database:   c.database.name,
		Collection: c.name,
		Id:         &pb.ObjectId{Hex: id},
		Update:     toProtoUpdate(update),
	})
	if err != nil {
		return nil, err
	}

	return &UpdateResult{
		MatchedCount:  resp.WriteResult.GetMatchedCount(),
		ModifiedCount: resp.WriteResult.GetModifiedCount(),
	}, nil
}

// UpdateMany updates multiple documents (bypasses rules).
func (c *AdminCollection) UpdateMany(ctx context.Context, filter Filter, update Update) (*UpdateResult, error) {
	resp, err := c.rpc().UpdateMany(c.ctx(ctx), &pb.UpdateManyRequest{
		Database:   c.database.name,
		Collection: c.name,
		Filter:     toProtoFilter(filter),
		Update:     toProtoUpdate(update),
	})
	if err != nil {
		return nil, err
	}

	return &UpdateResult{
		MatchedCount:  resp.WriteResult.GetMatchedCount(),
		ModifiedCount: resp.WriteResult.GetModifiedCount(),
	}, nil
}

// DeleteByID deletes a document by ID (bypasses rules).
func (c *AdminCollection) DeleteByID(ctx context.Context, id string) (*DeleteResult, error) {
	resp, err := c.rpc().DeleteDocument(c.ctx(ctx), &pb.DeleteDocumentRequest{
		Database:   c.database.name,
		Collection: c.name,
		Id:         &pb.ObjectId{Hex: id},
	})
	if err != nil {
		return nil, err
	}

	return &DeleteResult{
		DeletedCount: resp.WriteResult.GetDeletedCount(),
	}, nil
}

// DeleteMany deletes multiple documents (bypasses rules).
func (c *AdminCollection) DeleteMany(ctx context.Context, filter Filter) (*DeleteResult, error) {
	resp, err := c.rpc().DeleteMany(c.ctx(ctx), &pb.DeleteManyRequest{
		Database:   c.database.name,
		Collection: c.name,
		Filter:     toProtoFilter(filter),
	})
	if err != nil {
		return nil, err
	}

	return &DeleteResult{
		DeletedCount: resp.WriteResult.GetDeletedCount(),
	}, nil
}

// CountDocuments counts documents matching the filter (bypasses rules).
func (c *AdminCollection) CountDocuments(ctx context.Context, filter Filter) (int64, error) {
	resp, err := c.rpc().CountDocuments(c.ctx(ctx), &pb.CountDocumentsRequest{
		Database:   c.database.name,
		Collection: c.name,
		Filter:     toProtoFilter(filter),
	})
	if err != nil {
		return 0, err
	}

	return resp.Count, nil
}

// IndexInfo contains information about an index.
type IndexInfo struct {
	Name               string
	Keys               []IndexKey
	Unique             bool
	Sparse             bool
	ExpireAfterSeconds int64
}

// IndexKey represents an index key specification.
type IndexKey struct {
	Field     string
	Direction int    // 1 = ascending, -1 = descending
	Type      string // "text", "2dsphere", "hashed", etc.
}

// IndexOptions configures index creation.
type IndexOptions struct {
	Name               string
	Unique             bool
	Sparse             bool
	ExpireAfterSeconds int64
	Hidden             bool
}

// ListIndexes lists all indexes on the collection.
func (c *AdminCollection) ListIndexes(ctx context.Context) ([]IndexInfo, error) {
	resp, err := c.rpc().ListIndexes(c.ctx(ctx), &pb.ListIndexesRequest{
		Database:   c.database.name,
		Collection: c.name,
	})
	if err != nil {
		return nil, err
	}

	indexes := make([]IndexInfo, len(resp.Indexes))
	for i, idx := range resp.Indexes {
		info := IndexInfo{
			Name:               idx.Name,
			Unique:             idx.Unique,
			Sparse:             idx.Sparse,
			ExpireAfterSeconds: idx.ExpireAfterSeconds,
		}

		for _, k := range idx.Keys {
			key := IndexKey{Field: k.Field}
			switch kt := k.KeyType.(type) {
			case *pb.IndexKey_Direction:
				if kt.Direction == pb.SortDirection_ASCENDING {
					key.Direction = 1
				} else {
					key.Direction = -1
				}
			case *pb.IndexKey_Type:
				key.Type = kt.Type
			}
			info.Keys = append(info.Keys, key)
		}

		indexes[i] = info
	}

	return indexes, nil
}

// CreateIndex creates an index on the collection.
func (c *AdminCollection) CreateIndex(ctx context.Context, keys Document, opts *IndexOptions) (string, error) {
	// Build proto keys
	var protoKeys []*pb.IndexKey
	for field, direction := range keys {
		key := &pb.IndexKey{Field: field}
		switch v := direction.(type) {
		case int:
			if v == 1 {
				key.KeyType = &pb.IndexKey_Direction{Direction: pb.SortDirection_ASCENDING}
			} else {
				key.KeyType = &pb.IndexKey_Direction{Direction: pb.SortDirection_DESCENDING}
			}
		case string:
			key.KeyType = &pb.IndexKey_Type{Type: v}
		}
		protoKeys = append(protoKeys, key)
	}

	// Build proto options
	var protoOpts *pb.IndexOptions
	if opts != nil {
		protoOpts = &pb.IndexOptions{
			Name:               opts.Name,
			Unique:             opts.Unique,
			Sparse:             opts.Sparse,
			ExpireAfterSeconds: opts.ExpireAfterSeconds,
			Hidden:             opts.Hidden,
		}
	}

	resp, err := c.rpc().CreateIndex(c.ctx(ctx), &pb.CreateIndexRequest{
		Database:   c.database.name,
		Collection: c.name,
		Keys:       protoKeys,
		Options:    protoOpts,
	})
	if err != nil {
		return "", err
	}

	return resp.IndexName, nil
}

// DropIndex removes an index from the collection.
func (c *AdminCollection) DropIndex(ctx context.Context, indexName string) error {
	_, err := c.rpc().DropIndex(c.ctx(ctx), &pb.DropIndexRequest{
		Database:   c.database.name,
		Collection: c.name,
		IndexName:  indexName,
	})
	return err
}

// CollectionInfo contains information about a collection.
type CollectionInfo struct {
	Name string
	Type string
}

// CollectionOptions configures collection creation.
type CollectionOptions struct {
	Capped           bool
	Size             int64  // Max size in bytes for capped collections
	Max              int64  // Max document count for capped collections
	ValidationLevel  string // "off", "strict", "moderate"
	ValidationAction string // "error", "warn"
}

// ListCollections lists all collections in the database.
func (d *AdminDatabase) ListCollections(ctx context.Context) ([]CollectionInfo, error) {
	resp, err := d.client.rpc.ListCollections(d.client.adminContext(ctx), &pb.ListCollectionsRequest{
		Database:      d.name,
		IncludeSystem: false,
	})
	if err != nil {
		return nil, err
	}

	collections := make([]CollectionInfo, len(resp.Collections))
	for i, c := range resp.Collections {
		collections[i] = CollectionInfo{
			Name: c.Name,
			Type: c.Type,
		}
	}

	return collections, nil
}

// CreateCollection creates a new collection.
func (d *AdminDatabase) CreateCollection(ctx context.Context, name string, opts *CollectionOptions) error {
	req := &pb.CreateCollectionRequest{
		Database:   d.name,
		Collection: name,
	}

	if opts != nil {
		req.Options = &pb.CollectionOptions{
			Capped:           opts.Capped,
			Size:             opts.Size,
			Max:              opts.Max,
			ValidationLevel:  opts.ValidationLevel,
			ValidationAction: opts.ValidationAction,
		}
	}

	_, err := d.client.rpc.CreateCollection(d.client.adminContext(ctx), req)
	return err
}

// DropCollection drops a collection.
func (d *AdminDatabase) DropCollection(ctx context.Context, name string) error {
	_, err := d.client.rpc.DropCollection(d.client.adminContext(ctx), &pb.DropCollectionRequest{
		Database:   d.name,
		Collection: name,
	})
	return err
}

// RenameCollection renames a collection.
func (d *AdminDatabase) RenameCollection(ctx context.Context, oldName, newName string, dropTarget bool) error {
	_, err := d.client.rpc.RenameCollection(d.client.adminContext(ctx), &pb.RenameCollectionRequest{
		Database:   d.name,
		Collection: oldName,
		NewName:    newName,
		DropTarget: dropTarget,
	})
	return err
}
