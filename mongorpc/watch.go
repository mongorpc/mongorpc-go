package mongorpc

import (
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/mongorpc/mongorpc-go/gen/mongorpc/v1"
)

// fatalWatchCodes are errors a reconnect cannot fix.
var fatalWatchCodes = map[codes.Code]bool{
	codes.Unauthenticated:    true,
	codes.PermissionDenied:   true,
	codes.InvalidArgument:    true,
	codes.Unimplemented:      true,
	codes.NotFound:           true,
	codes.FailedPrecondition: true,
}

const (
	watchInitialBackoff = 500 * time.Millisecond
	watchMaxBackoff     = 30 * time.Second
)

// watchOpener opens one server stream; tests replace it.
type watchOpener func(ctx context.Context, req *pb.WatchRequest) (grpc.ServerStreamingClient[pb.WatchResponse], error)

// runResumableWatch delivers change events from successive streams on ch,
// following the server's resume protocol. It closes ch when it returns.
func runResumableWatch(ctx context.Context, open watchOpener, req *pb.WatchRequest, first grpc.ServerStreamingClient[pb.WatchResponse], opts ChangeStreamOptions, ch chan<- *ChangeEvent) {
	defer close(ch)

	var token []byte
	if req.Options != nil {
		token = req.Options.ResumeAfter
	}
	attempt := 0
	stream := first
	// After OutOfRange, "resync" is sent once the new stream has answered,
	// so that a re-read started on "resync" cannot miss a change made while
	// the new stream was being set up.
	pendingResync := false
	sendResync := func() bool {
		pendingResync = false
		select {
		case ch <- &ChangeEvent{OperationType: "resync"}:
			return true
		case <-ctx.Done():
			return false
		}
	}

	fail := func(err error) {
		if opts.OnError != nil && err != nil {
			opts.OnError(err)
		}
	}

	for {
		var err error
		if stream == nil {
			if req.Options == nil {
				req.Options = &pb.ChangeStreamOptions{}
			}
			req.Options.ResumeAfter = token
			if token != nil {
				req.Options.StartAfter = nil
			}
			stream, err = open(ctx, req)
		}

		for err == nil {
			var resp *pb.WatchResponse
			resp, err = stream.Recv()
			if err != nil {
				break
			}
			attempt = 0
			if len(resp.ResumeToken) > 0 {
				token = resp.ResumeToken
			}
			if pendingResync && !sendResync() {
				return
			}
			if resp.Event != nil {
				ev := fromProtoChangeEvent(resp.Event)
				ev.ResumeToken = token
				select {
				case ch <- ev:
				case <-ctx.Done():
					return
				}
				if len(resp.ResumeToken) > 0 && opts.OnResumeToken != nil {
					opts.OnResumeToken(token)
				}
				if resp.Event.OperationType == pb.ChangeEventType_INVALIDATE {
					return
				}
			} else if len(resp.ResumeToken) > 0 && opts.OnResumeToken != nil {
				opts.OnResumeToken(token)
			}
		}
		stream = nil

		if ctx.Err() != nil {
			return
		}
		code := status.Code(err)
		switch {
		case code == codes.OutOfRange && !opts.DisableReconnect:
			// The resume point left the oplog: start fresh, and tell the
			// caller once the new stream is up.
			token = nil
			if req.Options != nil {
				req.Options.StartAfter = nil
			}
			attempt = 0
			pendingResync = true
			continue
		case fatalWatchCodes[code]:
			fail(err)
			return
		case opts.DisableReconnect:
			if !errors.Is(err, io.EOF) {
				fail(err)
			}
			return
		}

		attempt++
		delay := watchInitialBackoff << min(attempt-1, 10)
		if delay > watchMaxBackoff {
			delay = watchMaxBackoff
		}
		delay = delay/2 + time.Duration(rand.Int64N(int64(delay/2)+1))
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return
		}
	}
}
