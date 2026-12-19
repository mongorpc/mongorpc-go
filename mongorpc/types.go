package mongorpc

import (
	"errors"
	"time"
)

// Document represents a MongoDB document.
type Document map[string]any

// Filter represents a query filter.
type Filter map[string]any

// Update represents an update operation.
type Update map[string]any

// FindOptions configures find operations.
type FindOptions struct {
	// Projection specifies fields to return
	Projection map[string]int
	// Sort specifies the sort order
	Sort map[string]int
	// Limit limits the number of results
	Limit int64
	// Skip skips a number of results
	Skip int64
}

// InsertResult is returned by InsertOne.
type InsertResult struct {
	InsertedID string
}

// InsertManyResult is returned by InsertMany.
type InsertManyResult struct {
	InsertedIDs   []string
	InsertedCount int64
}

// UpdateResult is returned by update operations.
type UpdateResult struct {
	MatchedCount  int64
	ModifiedCount int64
	UpsertedID    string
}

// DeleteResult is returned by delete operations.
type DeleteResult struct {
	DeletedCount int64
}

// Common errors
var (
	ErrNotFound     = errors.New("mongorpc: document not found")
	ErrInvalidID    = errors.New("mongorpc: invalid document ID")
	ErrConnection   = errors.New("mongorpc: connection error")
	ErrUnauthorized = errors.New("mongorpc: unauthorized")
)

// ChangeEvent represents a change stream event.
//
// OperationType "resync" is not a database change: the server could no longer
// resume the stream (the client was away longer than the oplog window), so
// changes may have been missed. Re-read your data when you see it.
type ChangeEvent struct {
	ID            any      `json:"_id"`
	OperationType string   `json:"operationType"`
	FullDocument  Document `json:"fullDocument,omitempty"`
	Namespace     Document `json:"ns,omitempty"`
	DocumentKey   Document `json:"documentKey,omitempty"`
	// ClusterTime is the oplog time of the change, to the second. The
	// nanoseconds field carries the oplog increment, which orders changes
	// within that second.
	ClusterTime time.Time `json:"clusterTime,omitempty"`
	// ResumeToken can be passed as ChangeStreamOptions.ResumeAfter to
	// continue watching after this change.
	ResumeToken []byte `json:"-"`
}

// ChangeStreamOptions configures the change stream.
//
// Watch streams are resumable: after a network failure they reconnect with
// exponential backoff (0.5s doubling to 30s, with jitter) and continue from
// the last resume token, so no change is missed. A resumed stream can repeat
// the last change, so apply changes idempotently by DocumentKey.
type ChangeStreamOptions struct {
	FullDocument string // "default", "required", "updateLookup", "whenAvailable"
	// ResumeAfter continues a stream after this token ([]byte from
	// ChangeEvent.ResumeToken or OnResumeToken).
	ResumeAfter any
	// StartAfter is like ResumeAfter but also works after an invalidate.
	StartAfter []byte
	BatchSize  int32
	// DisableReconnect closes the channel on the first error instead of
	// reconnecting.
	DisableReconnect bool
	// OnResumeToken is called with resume tokens that are safe to persist:
	// a token (from an event or a heartbeat) is reported only once you have
	// received the next item from the channel, which means you finished the
	// event before it. Handle each event fully before receiving the next.
	// The token of the latest event is reported when the next item arrives,
	// so after a restart that event may be delivered again. Persist the
	// latest token to resume after a restart.
	OnResumeToken func(token []byte)
	// OnError is called with the error that ended the stream, if any.
	OnError func(err error)
}

// WriteOption configures a single write.
type WriteOption func(*writeOptions)

type writeOptions struct {
	idempotencyKey string
}

// WithIdempotencyKey makes a write safe to retry: a v2.0 server applies a
// write with a given key at most once per caller (for 24 hours by default)
// and returns the first result to repeats. Use a new random key per logical
// write and send the same key on every retry of it. Reusing a key for a
// different request fails with FailedPrecondition. Older servers ignore it.
func WithIdempotencyKey(key string) WriteOption {
	return func(o *writeOptions) { o.idempotencyKey = key }
}

func writeOpts(opts []WriteOption) writeOptions {
	var o writeOptions
	for _, opt := range opts {
		opt(&o)
	}
	return o
}
