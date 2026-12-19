package mongorpc

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/mongorpc/mongorpc-go/v2/gen/mongorpc/v1"
)

// fakeStream replays responses, then returns err.
type fakeStream struct {
	grpc.ServerStreamingClient[pb.WatchResponse]
	resps []*pb.WatchResponse
	err   error
	ctx   context.Context
}

func (f *fakeStream) Recv() (*pb.WatchResponse, error) {
	if len(f.resps) > 0 {
		r := f.resps[0]
		f.resps = f.resps[1:]
		return r, nil
	}
	if f.err != nil {
		return nil, f.err
	}
	<-f.ctx.Done()
	return nil, status.Error(codes.Canceled, "canceled")
}

func insertResp(tok byte) *pb.WatchResponse {
	return &pb.WatchResponse{ResumeToken: []byte{tok}, Event: &pb.ChangeEvent{OperationType: pb.ChangeEventType_INSERT, DocumentKey: &pb.ObjectId{Hex: "x"}}}
}

func heartbeat(tok byte) *pb.WatchResponse { return &pb.WatchResponse{ResumeToken: []byte{tok}} }

// script returns an opener that hands out the given streams in order and
// records the resume token each one was opened with.
func script(ctx context.Context, streams ...*fakeStream) (watchOpener, *[][]byte) {
	var starts [][]byte
	return func(_ context.Context, req *pb.WatchRequest) (grpc.ServerStreamingClient[pb.WatchResponse], error) {
		starts = append(starts, append([]byte(nil), req.GetOptions().GetResumeAfter()...))
		if len(streams) == 0 {
			return &fakeStream{ctx: ctx}, nil
		}
		s := streams[0]
		streams = streams[1:]
		s.ctx = ctx
		return s, nil
	}, &starts
}

func collect(t *testing.T, ch <-chan *ChangeEvent, n int) []*ChangeEvent {
	t.Helper()
	var out []*ChangeEvent
	for len(out) < n {
		select {
		case ev, ok := <-ch:
			if !ok {
				return out
			}
			out = append(out, ev)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out after %d events", len(out))
		}
	}
	return out
}

func TestResumableWatch_ResumesFromLastToken(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := &fakeStream{ctx: ctx, resps: []*pb.WatchResponse{heartbeat(1), insertResp(2), heartbeat(3)}, err: status.Error(codes.Unavailable, "down")}
	open, starts := script(ctx, &fakeStream{resps: []*pb.WatchResponse{insertResp(4)}})

	var mu sync.Mutex
	var tokens []byte
	ch := make(chan *ChangeEvent)
	go runResumableWatch(ctx, open, &pb.WatchRequest{}, first, ChangeStreamOptions{OnResumeToken: func(b []byte) {
		mu.Lock()
		tokens = append(tokens, b[0])
		mu.Unlock()
	}}, ch)

	evs := collect(t, ch, 2)
	if string(evs[0].ResumeToken) != "\x02" || string(evs[1].ResumeToken) != "\x04" {
		t.Fatalf("tokens on events: %v %v", evs[0].ResumeToken, evs[1].ResumeToken)
	}
	if len(*starts) != 1 || string((*starts)[0]) != "\x03" {
		t.Fatalf("reconnected with %v, want token 3", *starts)
	}
	time.Sleep(50 * time.Millisecond) // let OnResumeToken for event 4 run
	mu.Lock()
	defer mu.Unlock()
	// 1 before any event; 2 and 3 only once the consumer took event 4.
	// Token 4 waits for the next item.
	if string(tokens) != "\x01\x03" {
		t.Fatalf("OnResumeToken saw %v", tokens)
	}
}

func TestResumableWatch_TokenWaitsUntilConsumerIsDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := &fakeStream{ctx: ctx, resps: []*pb.WatchResponse{insertResp(1), heartbeat(2), heartbeat(3), insertResp(4)}}
	open, _ := script(ctx)

	var mu sync.Mutex
	var tokens []byte
	seen := func() string { mu.Lock(); defer mu.Unlock(); return string(tokens) }
	ch := make(chan *ChangeEvent)
	go runResumableWatch(ctx, open, &pb.WatchRequest{}, first, ChangeStreamOptions{OnResumeToken: func(b []byte) {
		mu.Lock()
		tokens = append(tokens, b[0])
		mu.Unlock()
	}}, ch)

	collect(t, ch, 1) // consumer is now working on event 1
	time.Sleep(50 * time.Millisecond)
	if got := seen(); got != "" {
		t.Fatalf("reported %v while event 1 was still being handled", []byte(got))
	}
	collect(t, ch, 1) // took event 4: event 1 is done
	time.Sleep(50 * time.Millisecond)
	if got := seen(); got != "\x03" {
		t.Fatalf("OnResumeToken saw %v, want [3]", []byte(got))
	}
}

func TestResumableWatch_OutOfRangeSendsResync(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := &fakeStream{ctx: ctx, resps: []*pb.WatchResponse{insertResp(1)}, err: status.Error(codes.OutOfRange, "gone")}
	open, starts := script(ctx, &fakeStream{resps: []*pb.WatchResponse{insertResp(9)}})
	ch := make(chan *ChangeEvent)
	go runResumableWatch(ctx, open, &pb.WatchRequest{}, first, ChangeStreamOptions{}, ch)

	evs := collect(t, ch, 3)
	// resync comes once the new stream has answered, just before its first event.
	if evs[0].OperationType != "insert" || evs[1].OperationType != "resync" || evs[2].OperationType != "insert" {
		t.Fatalf("got %s, %s, %s", evs[0].OperationType, evs[1].OperationType, evs[2].OperationType)
	}
	if len((*starts)[0]) != 0 {
		t.Fatalf("resync should start fresh, got token %v", (*starts)[0])
	}
}

func TestResumableWatch_FatalErrorClosesAndReports(t *testing.T) {
	ctx := context.Background()
	first := &fakeStream{ctx: ctx, err: status.Error(codes.PermissionDenied, "no")}
	open, starts := script(ctx)
	gotCh := make(chan error, 1)
	ch := make(chan *ChangeEvent)
	go runResumableWatch(ctx, open, &pb.WatchRequest{}, first, ChangeStreamOptions{OnError: func(err error) { gotCh <- err }}, ch)
	if evs := collect(t, ch, 1); len(evs) != 0 {
		t.Fatalf("unexpected events %v", evs)
	}
	got := <-gotCh
	if status.Code(got) != codes.PermissionDenied || len(*starts) != 0 {
		t.Fatalf("got %v after %d reconnects", got, len(*starts))
	}
}

func TestResumableWatch_DisableReconnect(t *testing.T) {
	ctx := context.Background()
	first := &fakeStream{ctx: ctx, err: io.EOF}
	open, starts := script(ctx)
	ch := make(chan *ChangeEvent)
	go runResumableWatch(ctx, open, &pb.WatchRequest{}, first, ChangeStreamOptions{DisableReconnect: true}, ch)
	collect(t, ch, 1)
	if len(*starts) != 0 {
		t.Fatalf("reconnected %d times", len(*starts))
	}
}

func TestApplyChangeEventFiltersByDocument(t *testing.T) {
	ev := &ChangeEvent{OperationType: "update", DocumentKey: Document{"_id": "other"}, FullDocument: Document{"_id": "other"}}
	if applyChangeEvent("mine", ev) != nil {
		t.Fatal("event for another document should be ignored")
	}
	ev.DocumentKey["_id"] = "mine"
	if s := applyChangeEvent("mine", ev); s == nil || !s.Exists {
		t.Fatalf("got %+v", s)
	}
}

func TestResumableWatch_DisableReconnectReportsOutOfRange(t *testing.T) {
	ctx := context.Background()
	first := &fakeStream{ctx: ctx, err: status.Error(codes.OutOfRange, "gone")}
	open, starts := script(ctx)
	gotCh := make(chan error, 1)
	ch := make(chan *ChangeEvent)
	go runResumableWatch(ctx, open, &pb.WatchRequest{}, first, ChangeStreamOptions{DisableReconnect: true, OnError: func(err error) { gotCh <- err }}, ch)
	if evs := collect(t, ch, 1); len(evs) != 0 {
		t.Fatalf("unexpected events %v", evs)
	}
	if err := <-gotCh; status.Code(err) != codes.OutOfRange || len(*starts) != 0 {
		t.Fatalf("got %v after %d reconnects", err, len(*starts))
	}
}

func TestApplyChangeEventIgnoresIDCase(t *testing.T) {
	ev := &ChangeEvent{OperationType: "update", DocumentKey: Document{"_id": "abcdef"}, FullDocument: Document{}}
	if applyChangeEvent("ABCDEF", ev) == nil {
		t.Fatal("ids differing only in case should match")
	}
}
