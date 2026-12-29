package mongodb

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// csStep is one TryNext result for csFakeStream: an event (doc != nil) or an
// empty batch that advances the post-batch resume token.
type csStep struct {
	doc   bson.D
	token string
}

// csFakeStream replays steps through TryNext. Once the steps run out it
// reports a closed cursor (ID 0, no error), like the driver after invalidate.
type csFakeStream struct {
	steps []csStep
	idx   int
	token bson.Raw
}

func (s *csFakeStream) Next(ctx context.Context) bool { return s.TryNext(ctx) }

func (s *csFakeStream) TryNext(_ context.Context) bool {
	s.idx++
	if s.idx >= len(s.steps) {
		return false
	}
	step := s.steps[s.idx]
	s.token = csToken(step.token)
	return step.doc != nil
}

func (s *csFakeStream) Decode(val any) error {
	data, err := bson.Marshal(s.steps[s.idx].doc)
	if err != nil {
		return err
	}
	return bson.Unmarshal(data, val)
}

func (s *csFakeStream) ResumeToken() bson.Raw { return s.token }

func (s *csFakeStream) ID() int64 {
	if s.idx >= len(s.steps) {
		return 0
	}
	return 1
}

func (s *csFakeStream) Err() error                    { return nil }
func (s *csFakeStream) Close(_ context.Context) error { return nil }

func newCsFakeStream(steps ...csStep) *csFakeStream {
	return &csFakeStream{steps: steps, idx: -1}
}

func csToken(data string) bson.Raw {
	raw, err := bson.Marshal(bson.D{{Key: "_data", Value: data}})
	if err != nil {
		panic(err)
	}
	return raw
}

func csInsert(id string) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: id}}},
		{Key: "operationType", Value: "insert"},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "mydb"}, {Key: "coll", Value: "orders"}}},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "doc-" + id}}},
		{Key: "fullDocument", Value: bson.D{{Key: "name", Value: "v"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1705300200, I: 1}},
	}
}

// csResumeStore records every saved token.
type csResumeStore struct {
	mu    sync.Mutex
	saved []string
}

func (s *csResumeStore) Load(context.Context, string) (bson.Raw, error) { return nil, nil }

func (s *csResumeStore) Save(_ context.Context, _ string, token bson.Raw) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.saved = append(s.saved, token.Lookup("_data").StringValue())
	return nil
}

func (s *csResumeStore) savedTokens() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.saved...)
}

func runConsume(t *testing.T, tr *Transport, cs changeStream, idleSaveInterval time.Duration) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- tr.consumeChanges(context.Background(), cs, "key", func() {}, idleSaveInterval)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("consumeChanges error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("consumeChanges did not return after the cursor closed")
	}
}

func TestConsumeChanges_IdleSavesPostBatchToken(t *testing.T) {
	t.Parallel()
	store := &csResumeStore{}
	tr := buMustNewChannelTransport(t, transportOptions{resumeTokenStore: store})

	runConsume(t, tr, newCsFakeStream(csStep{token: "pbrt-1"}, csStep{token: "pbrt-2"}), 0)

	got := store.savedTokens()
	if len(got) != 2 || got[0] != "pbrt-1" || got[1] != "pbrt-2" {
		t.Fatalf("saved tokens = %v, want [pbrt-1 pbrt-2]", got)
	}
}

func TestConsumeChanges_IdleSaveRespectsInterval(t *testing.T) {
	t.Parallel()
	store := &csResumeStore{}
	tr := buMustNewChannelTransport(t, transportOptions{resumeTokenStore: store})

	runConsume(t, tr, newCsFakeStream(csStep{token: "pbrt-1"}, csStep{token: "pbrt-2"}), time.Hour)

	if got := store.savedTokens(); len(got) != 0 {
		t.Fatalf("saved tokens = %v, want none within the idle interval", got)
	}
}

func TestConsumeChanges_BufferedEventTokenFlushedOnExit(t *testing.T) {
	t.Parallel()
	store := &csResumeStore{}
	tr := buMustNewChannelTransport(t, transportOptions{resumeTokenStore: store})
	buRegisterCapture(t, tr, "orders.changes")

	// The event token is buffered because the 5s save throttle has not
	// elapsed, so the idle batch saves nothing and the token is flushed on exit.
	runConsume(t, tr, newCsFakeStream(
		csStep{doc: csInsert("evt-1"), token: "evt-1"},
		csStep{token: "pbrt-1"},
	), time.Hour)

	got := store.savedTokens()
	if len(got) != 1 || got[0] != "evt-1" {
		t.Fatalf("saved tokens = %v, want [evt-1]", got)
	}
}

func TestConsumeChanges_FailedEventBlocksIdleSave(t *testing.T) {
	t.Parallel()
	store := &csResumeStore{}
	var errs []error
	tr := buMustNewChannelTransport(t, transportOptions{
		resumeTokenStore: store,
		onError:          func(err error) { errs = append(errs, err) },
	})

	// A non-string operationType fails to decode; the following empty batch
	// must not move the token past the failed event.
	bad := bson.D{{Key: "_id", Value: bson.D{{Key: "_data", Value: "bad"}}}, {Key: "operationType", Value: 7}}
	runConsume(t, tr, newCsFakeStream(
		csStep{doc: bad, token: "bad"},
		csStep{token: "pbrt-1"},
	), 0)

	if len(errs) == 0 {
		t.Fatal("expected processChange to fail for the malformed event")
	}
	if got := store.savedTokens(); len(got) != 0 {
		t.Fatalf("saved tokens = %v, want none after a failed event", got)
	}
}

func TestConsumeChanges_ExitsWhenCursorClosed(t *testing.T) {
	t.Parallel()
	tr := buMustNewChannelTransport(t, transportOptions{})
	runConsume(t, tr, newCsFakeStream(), 0)
}

