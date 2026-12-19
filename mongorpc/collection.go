package mongorpc

import (
	"context"
	"errors"
	"io"
	"slices"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"

	pb "github.com/mongorpc/mongorpc-go/v2/gen/mongorpc/v1"
)

// Collection provides CRUD operations for a MongoDB collection.
type Collection struct {
	database *Database
	name     string
}

// Name returns the collection name.
func (c *Collection) Name() string {
	return c.name
}

// DatabaseName returns the database name.
func (c *Collection) DatabaseName() string {
	return c.database.name
}

// FindByID finds a document by its ID.
func (c *Collection) FindByID(ctx context.Context, id string) (Document, error) {
	resp, err := c.database.client.rpc.GetDocument(c.database.client.authContext(ctx), &pb.GetDocumentRequest{
		Database:   c.database.name,
		Collection: c.name,
		Id:         &pb.ObjectId{Hex: id},
	})
	if err != nil {
		return nil, err
	}
	return fromProtoDocument(resp.Document), nil
}

// FindOne finds a single document matching the filter.
func (c *Collection) FindOne(ctx context.Context, filter Filter) (Document, error) {
	docs, err := c.Find(ctx, filter, FindOptions{Limit: 1})
	if err != nil {
		return nil, err
	}
	if len(docs) == 0 {
		return nil, ErrNotFound
	}
	return docs[0], nil
}

// Find finds documents matching the filter.
func (c *Collection) Find(ctx context.Context, filter Filter, opts ...FindOptions) ([]Document, error) {
	// RunQuery applies sort, skip and limit on every server version
	// (ListDocuments has no skip and ignored sort before server 2.0.1).
	q := &pb.Query{
		Database:   c.database.name,
		Collection: c.name,
		Filter:     toProtoFilter(filter),
	}
	for _, opt := range opts {
		if opt.Limit > 0 {
			q.Limit = wrapperspb.Int64(opt.Limit)
		}
		if opt.Skip > 0 {
			q.Skip = opt.Skip
		}
		if len(opt.Sort) > 0 {
			q.Sort = toSortOrders(opt.Sort)
		}
	}

	stream, err := c.database.client.rpc.RunQuery(c.database.client.authContext(ctx), &pb.RunQueryRequest{Query: q})
	if err != nil {
		return nil, err
	}
	docs := []Document{}
	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return docs, nil
		}
		if err != nil {
			return nil, err
		}
		if d := resp.GetDocument(); d != nil {
			docs = append(docs, fromProtoDocument(d))
		}
	}
}

// toSortOrders converts a sort map to sort orders. A Go map has no order,
// so with several fields they are applied in alphabetical order of name.
func toSortOrders(sort map[string]int) []*pb.SortOrder {
	fields := make([]string, 0, len(sort))
	for f := range sort {
		fields = append(fields, f)
	}
	slices.Sort(fields)
	orders := make([]*pb.SortOrder, 0, len(fields))
	for _, f := range fields {
		dir := pb.SortDirection_ASCENDING
		if sort[f] < 0 {
			dir = pb.SortDirection_DESCENDING
		}
		orders = append(orders, &pb.SortOrder{Field: f, Direction: dir})
	}
	return orders
}

// InsertOne inserts a single document.
func (c *Collection) InsertOne(ctx context.Context, doc Document, opts ...WriteOption) (*InsertResult, error) {
	resp, err := c.database.client.rpc.CreateDocument(c.database.client.authContext(ctx), &pb.CreateDocumentRequest{
		Database:   c.database.name,
		Collection: c.name,
		Document:   toProtoDocument(doc),

		IdempotencyKey: writeOpts(opts).idempotencyKey,
	})
	if err != nil {
		return nil, err
	}

	var insertedID string
	if resp.Document != nil && resp.Document.Id != nil {
		insertedID = resp.Document.Id.Hex
	}

	return &InsertResult{
		InsertedID: insertedID,
	}, nil
}

// InsertMany inserts multiple documents.
func (c *Collection) InsertMany(ctx context.Context, docs []Document, opts ...WriteOption) (*InsertManyResult, error) {
	pbDocs := make([]*pb.Document, len(docs))
	for i, d := range docs {
		pbDocs[i] = toProtoDocument(d)
	}

	resp, err := c.database.client.rpc.InsertMany(c.database.client.authContext(ctx), &pb.InsertManyRequest{
		Database:   c.database.name,
		Collection: c.name,
		Documents:  pbDocs,

		IdempotencyKey: writeOpts(opts).idempotencyKey,
	})
	if err != nil {
		return nil, err
	}

	insertedIDs := make([]string, len(resp.InsertedIds))
	for i, id := range resp.InsertedIds {
		insertedIDs[i] = id.Hex
	}

	return &InsertManyResult{
		InsertedIDs: insertedIDs,
	}, nil
}

// UpdateByID updates a document by its ID.
func (c *Collection) UpdateByID(ctx context.Context, id string, update Update, opts ...WriteOption) (*UpdateResult, error) {
	resp, err := c.database.client.rpc.UpdateDocument(c.database.client.authContext(ctx), &pb.UpdateDocumentRequest{
		Database:   c.database.name,
		Collection: c.name,
		Id:         &pb.ObjectId{Hex: id},
		Update:     toProtoUpdate(update),

		IdempotencyKey: writeOpts(opts).idempotencyKey,
	})
	if err != nil {
		return nil, err
	}

	var upsertedID string
	if resp.WriteResult.UpsertedId != nil {
		upsertedID = resp.WriteResult.UpsertedId.Hex
	}

	return &UpdateResult{
		MatchedCount:  resp.WriteResult.MatchedCount,
		ModifiedCount: resp.WriteResult.ModifiedCount,
		UpsertedID:    upsertedID,
	}, nil
}

// UpdateOne updates a single document.
func (c *Collection) UpdateOne(ctx context.Context, filter Filter, update Update, opts ...WriteOption) (*UpdateResult, error) {
	if id, ok := filter["_id"].(string); ok && len(filter) == 1 {
		return c.UpdateByID(ctx, id, update, opts...)
	}

	doc, err := c.FindOne(ctx, filter)
	if err != nil {
		return nil, err
	}
	id, _ := doc["_id"].(string)

	return c.UpdateByID(ctx, id, update, opts...)
}

// UpdateMany updates multiple documents.
func (c *Collection) UpdateMany(ctx context.Context, filter Filter, update Update, opts ...WriteOption) (*UpdateResult, error) {
	resp, err := c.database.client.rpc.UpdateMany(c.database.client.authContext(ctx), &pb.UpdateManyRequest{
		Database:   c.database.name,
		Collection: c.name,
		Filter:     toProtoFilter(filter),
		Update:     toProtoUpdate(update),

		IdempotencyKey: writeOpts(opts).idempotencyKey,
	})
	if err != nil {
		return nil, err
	}

	var upsertedID string
	if resp.WriteResult.UpsertedId != nil {
		upsertedID = resp.WriteResult.UpsertedId.Hex
	}

	return &UpdateResult{
		MatchedCount:  resp.WriteResult.MatchedCount,
		ModifiedCount: resp.WriteResult.ModifiedCount,
		UpsertedID:    upsertedID,
	}, nil
}

// DeleteByID deletes a document by its ID.
func (c *Collection) DeleteByID(ctx context.Context, id string, opts ...WriteOption) (*DeleteResult, error) {
	resp, err := c.database.client.rpc.DeleteDocument(c.database.client.authContext(ctx), &pb.DeleteDocumentRequest{
		Database:   c.database.name,
		Collection: c.name,
		Id:         &pb.ObjectId{Hex: id},

		IdempotencyKey: writeOpts(opts).idempotencyKey,
	})
	if err != nil {
		return nil, err
	}

	return &DeleteResult{
		DeletedCount: resp.WriteResult.DeletedCount,
	}, nil
}

// DeleteOne deletes a single document.
func (c *Collection) DeleteOne(ctx context.Context, filter Filter, opts ...WriteOption) (*DeleteResult, error) {
	if id, ok := filter["_id"].(string); ok && len(filter) == 1 {
		return c.DeleteByID(ctx, id, opts...)
	}

	// Similarly, separate DeleteDocument vs DeleteMany.
	// Use FindOneAndDelete or find ID then delete.
	doc, err := c.FindOne(ctx, filter)
	if err != nil {
		return nil, err
	}
	id, _ := doc["_id"].(string)
	return c.DeleteByID(ctx, id, opts...)
}

// DeleteMany deletes multiple documents.
func (c *Collection) DeleteMany(ctx context.Context, filter Filter, opts ...WriteOption) (*DeleteResult, error) {
	resp, err := c.database.client.rpc.DeleteMany(c.database.client.authContext(ctx), &pb.DeleteManyRequest{
		Database:   c.database.name,
		Collection: c.name,
		Filter:     toProtoFilter(filter),

		IdempotencyKey: writeOpts(opts).idempotencyKey,
	})
	if err != nil {
		return nil, err
	}

	return &DeleteResult{
		DeletedCount: resp.WriteResult.DeletedCount,
	}, nil
}

// CountDocuments counts documents matching the filter.
func (c *Collection) CountDocuments(ctx context.Context, filter Filter) (int64, error) {
	resp, err := c.database.client.rpc.CountDocuments(c.database.client.authContext(ctx), &pb.CountDocumentsRequest{
		Database:   c.database.name,
		Collection: c.name,
		Filter:     toProtoFilter(filter),
	})
	if err != nil {
		return 0, err
	}
	return resp.Count, nil
}

// Distinct returns distinct values for a field.
func (c *Collection) Distinct(ctx context.Context, field string, filter Filter) ([]any, error) {
	resp, err := c.database.client.rpc.Distinct(c.database.client.authContext(ctx), &pb.DistinctRequest{
		Database:   c.database.name,
		Collection: c.name,
		Field:      field,
		Filter:     toProtoFilter(filter),
	})
	if err != nil {
		return nil, err
	}

	values := make([]any, len(resp.Values))
	for i, v := range resp.Values {
		values[i] = fromProtoValue(v)
	}
	return values, nil
}

// Aggregate runs an aggregation pipeline.
func (c *Collection) Aggregate(ctx context.Context, pipeline []Document) ([]Document, error) {
	stages := make([]*pb.PipelineStage, len(pipeline))
	for i, stage := range pipeline {
		stages[i] = &pb.PipelineStage{
			StageType: &pb.PipelineStage_Raw{
				Raw: toProtoMapValue(stage),
			},
		}
	}

	req := &pb.AggregateRequest{
		Pipeline: &pb.AggregationPipeline{
			Database:   c.database.name,
			Collection: c.name,
			Stages:     stages,
		},
	}

	stream, err := c.database.client.rpc.Aggregate(c.database.client.authContext(ctx), req)
	if err != nil {
		return nil, err
	}

	var documents []Document
	for {
		resp, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}
		if resp.Document != nil {
			documents = append(documents, fromProtoDocument(resp.Document))
		}
	}

	return documents, nil
}

// Watch watches the collection for changes.
func (c *Collection) Watch(ctx context.Context, pipeline []Document, options ...ChangeStreamOptions) (<-chan *ChangeEvent, error) {
	pbPipeline := make([]*pb.PipelineStage, len(pipeline))
	for i, stage := range pipeline {
		pbPipeline[i] = &pb.PipelineStage{
			StageType: &pb.PipelineStage_Raw{
				Raw: toProtoMapValue(stage),
			},
		}
	}

	req := &pb.WatchRequest{
		Database:   c.database.name,
		Collection: c.name,
		Pipeline:   pbPipeline,
	}

	var opts ChangeStreamOptions
	if len(options) > 0 {
		opts = options[0]
		req.Options = &pb.ChangeStreamOptions{
			BatchSize:  opts.BatchSize,
			StartAfter: opts.StartAfter,
		}
		switch opts.FullDocument {
		case "updateLookup":
			req.Options.FullDocument = pb.FullDocument_UPDATE_LOOKUP
		case "whenAvailable":
			req.Options.FullDocument = pb.FullDocument_WHEN_AVAILABLE
		case "required":
			req.Options.FullDocument = pb.FullDocument_REQUIRED
		}
		switch t := opts.ResumeAfter.(type) {
		case nil:
		case []byte:
			req.Options.ResumeAfter = t
		default:
			return nil, errors.New("mongorpc: ResumeAfter must be a []byte resume token")
		}
	}

	open := func(ctx context.Context, r *pb.WatchRequest) (grpc.ServerStreamingClient[pb.WatchResponse], error) {
		return c.database.client.rpc.Watch(c.database.client.authContext(ctx), r)
	}
	// Own the streams' context so they are released when the watch ends,
	// even when it ends before the server closes them (after invalidate).
	streamCtx, cancel := context.WithCancel(ctx)
	stream, err := open(streamCtx, req)
	if err != nil {
		cancel()
		return nil, err
	}

	ch := make(chan *ChangeEvent)
	go func() {
		defer cancel()
		runResumableWatch(streamCtx, open, req, stream, opts, ch)
	}()
	return ch, nil
}

// Query returns a fluent query builder.
func (c *Collection) Query() *QueryBuilder {
	return newQueryBuilder(c)
}
