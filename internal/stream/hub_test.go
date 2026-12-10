package stream

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"qits.wohlben.eu/qits-events-goservice/internal/events"
)

type stubSink struct {
	id        string
	transport string
	backlog   atomic.Int64
	progress  atomic.Int64
	open      atomic.Bool
	shed      atomic.Bool
	received  atomic.Int64
}

func newStubSink(id, transport string, backlog int64, progress int64) *stubSink {
	s := &stubSink{id: id, transport: transport}
	s.backlog.Store(backlog)
	s.progress.Store(progress)
	s.open.Store(true)
	return s
}

func (s *stubSink) ID() string              { return s.id }
func (s *stubSink) Transport() string       { return s.transport }
func (s *stubSink) IsOpen() bool            { return s.open.Load() && !s.shed.Load() }
func (s *stubSink) Send(_, _ string, _ int64) { s.received.Add(1) }
func (s *stubSink) PendingBytes() int64     { return s.backlog.Load() }
func (s *stubSink) BacklogBytes() int64     { return s.backlog.Load() }
func (s *stubSink) LastProgressNanos() int64 { return s.progress.Load() }
func (s *stubSink) Shed(_ string)           { s.shed.Store(true); s.open.Store(false) }

func TestHoldBudgetShedsLargestStalledOnly(t *testing.T) {
	hub := NewHub(Options{
		MaxTotalPendingBytes: 1000,
		StalledAfter:         time.Second,
	})
	defer hub.Close()

	stale := time.Now().Add(-5 * time.Second).UnixNano()
	fresh := time.Now().UnixNano()

	biggest := newStubSink("biggest", TransportWebSocket, 800, stale)
	medium := newStubSink("medium", TransportSSE, 600, stale)
	active := newStubSink("active", TransportWebSocket, 900, fresh) // not stalled!

	hub.opened(biggest, map[string]struct{}{Everything: {}})
	hub.opened(medium, map[string]struct{}{Everything: {}})
	hub.opened(active, map[string]struct{}{Everything: {}})

	// Total = 2300 > 1000. Both biggest (800) and medium (600) are stalled:
	// shedding biggest -> 1500 (>1000), shedding medium -> 900 (<=1000); active stays!
	hub.HoldBudget()

	if !biggest.shed.Load() {
		t.Fatal("expected biggest stalled sink to be shed")
	}
	if !medium.shed.Load() {
		t.Fatal("expected medium stalled sink to be shed")
	}
	if active.shed.Load() {
		t.Fatal("active (non-stalled) sink must NOT be shed")
	}
	if hub.SubscriberCount(TransportWebSocket) != 1 || hub.SubscriberCount(TransportSSE) != 0 {
		t.Fatalf("unexpected remaining counts: ws=%d sse=%d", hub.SubscriberCount(TransportWebSocket), hub.SubscriberCount(TransportSSE))
	}
}

func TestOverloadedShedsAllAndDropsClosedSinkOnFanOut(t *testing.T) {
	hub := NewHub(Options{})
	defer hub.Close()

	closedSink := newStubSink("closed", TransportWebSocket, 0, time.Now().UnixNano())
	closedSink.open.Store(false)
	liveSink := newStubSink("live", TransportSSE, 0, time.Now().UnixNano())

	hub.opened(closedSink, map[string]struct{}{"Alpha": {}})
	hub.opened(liveSink, map[string]struct{}{"Alpha": {}})

	hub.fanOut(events.Created{ID: "1", Name: "Alpha", OccurredAt: "2026-12-10T00:00:00Z"})
	if liveSink.received.Load() != 1 {
		t.Fatalf("expected live sink to receive 1 event, got %d", liveSink.received.Load())
	}
	if hub.SubscriberCount(TransportWebSocket) != 0 {
		t.Fatal("expected closed sink to be unregistered during fanOut")
	}

	// Simulate fan-out queue full: overloaded() sheds all remaining subscribers.
	hub.overloaded()
	if !liveSink.shed.Load() || hub.SubscriberCount(TransportSSE) != 0 {
		t.Fatal("expected overloaded() to shed all remaining sinks")
	}
}

func TestBoundedBookkeepingAndSinkOverflow(t *testing.T) {
	var pending atomic.Int64
	var aborted atomic.Bool
	var b boundedBookkeeping
	initBoundedBookkeeping(&b, "c1", TransportSSE, 100, &pending, nil, func() { aborted.Store(true) })
	// Provide a logger so Shed doesn't panic on nil log.
	hub := NewHub(Options{MaxPendingBytes: 100})
	defer hub.Close()
	b.log = hub.log

	// Single oversized frame (150 > 100) is allowed when queued == 1.
	if !b.accountAndCheck(150) {
		t.Fatal("first frame must be admitted even if larger than maxPending")
	}
	if b.PendingBytes() != 150 || b.BacklogBytes() != 0 {
		t.Fatalf("pending=%d backlog=%d", b.PendingBytes(), b.BacklogBytes())
	}
	// Second frame pushes queued==2 and owed==200 > 100 -> shed!
	if b.accountAndCheck(50) {
		t.Fatal("second frame past maxPending must shed")
	}
	if !aborted.Load() || !b.isShed() {
		t.Fatal("expected shed callback")
	}
	// Further sends after shed return false immediately; second Shed is idempotent.
	if b.accountAndCheck(10) {
		t.Fatal("already shed sink must reject further frames")
	}
	b.Shed("again")
	b.releasedAll()
	if b.PendingBytes() != 0 || pending.Load() != 0 {
		t.Fatalf("expected zero pending after releasedAll, got %d / %d", b.PendingBytes(), pending.Load())
	}

	// SSE sink 256-frame buffer overflow sheds cleanly.
	var sseAborted atomic.Bool
	ss := &sseSink{out: make(chan sseFrame, 2), closed: make(chan struct{})}
	initBoundedBookkeeping(&ss.boundedBookkeeping, "sse-1", TransportSSE, 1<<20, &pending, hub.log, func() { sseAborted.Store(true) })
	ss.Send("1", "a", 1)
	ss.Send("2", "b", 1)
	if ss.BacklogBytes() != 2 || ss.LastProgressNanos() == 0 {
		t.Fatalf("expected backlog 2 and progress timestamp, got %d / %d", ss.BacklogBytes(), ss.LastProgressNanos())
	}
	ss.Send("3", "c", 1) // overflows chan cap=2
	if !sseAborted.Load() || ss.IsOpen() {
		t.Fatal("expected sseSink overflow to shed")
	}
	ss.markClosed()
	ss.Send("4", "d", 1) // already closed/shed

	// WS sink buffer overflow sheds cleanly.
	var wsAborted atomic.Bool
	ws := &wsSink{out: make(chan wsFrame, 1), closed: make(chan struct{})}
	initBoundedBookkeeping(&ws.boundedBookkeeping, "ws-1", TransportWebSocket, 1<<20, &pending, hub.log, func() { wsAborted.Store(true) })
	ws.Send("1", "a", 1)
	ws.Send("2", "b", 1) // overflows chan cap=1
	if !wsAborted.Load() || ws.IsOpen() {
		t.Fatal("expected wsSink overflow to shed")
	}
	ws.markClosed()
	ws.Send("3", "c", 1)
}

func TestWebSocketSlowReaderShedWith1013(t *testing.T) {
	hub := NewHub(Options{MaxPendingBytes: 128, MaxTotalPendingBytes: 1 << 20})
	defer hub.Close()

	srv := httptest.NewServer(http.HandlerFunc(hub.ServeWebSocket))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	slow, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.CloseNow()
	if err := slow.Write(ctx, websocket.MessageText, []byte(`{"subscribe":["Burst"]}`)); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && hub.SubscriberCountFor("Burst") < 1 {
		time.Sleep(10 * time.Millisecond)
	}
	for i := 0; i < 20; i++ {
		hub.Publish(events.Created{ID: "id", Name: "Burst", OccurredAt: "2026-12-10T00:00:00Z"})
	}
	// Reading should quickly receive StatusTryAgainLater (1013).
	var gotClose error
	for i := 0; i < 25; i++ {
		_, _, err := slow.Read(ctx)
		if err != nil {
			gotClose = err
			break
		}
	}
	if websocket.CloseStatus(gotClose) != websocket.StatusTryAgainLater {
		t.Fatalf("expected close 1013 StatusTryAgainLater, got %v (%v)", websocket.CloseStatus(gotClose), gotClose)
	}
}

func TestWebSocketConcurrentFanOutAndDisjointInterests(t *testing.T) {
	hub := NewHub(Options{MaxPendingBytes: 1 << 20, MaxTotalPendingBytes: 4 << 20})
	defer hub.Close()

	srv := httptest.NewServer(http.HandlerFunc(hub.ServeWebSocket))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	fast, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer fast.CloseNow()
	if err := fast.Write(ctx, websocket.MessageText, []byte(`{"subscribe":["Burst"]}`)); err != nil {
		t.Fatal(err)
	}

	// Disjoint reader subscribes only to Other and must receive nothing from Burst.
	disjoint, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer disjoint.CloseNow()
	if err := disjoint.Write(ctx, websocket.MessageText, []byte(`{"subscribe":["Other"]}`)); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hub.SubscriberCountFor("Burst") == 1 && hub.SubscriberCountFor("Other") == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Concurrent publishing under -race.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				hub.Publish(events.Created{ID: "id", Name: "Burst", OccurredAt: "2026-12-10T00:00:00Z"})
			}
		}()
	}

	received := 0
	for received < 20 {
		_, data, err := fast.Read(ctx)
		if err != nil {
			t.Fatalf("fast reader failed after %d events: %v", received, err)
		}
		if !bytes.Contains(data, []byte(`"Burst"`)) {
			t.Fatalf("unexpected frame: %s", data)
		}
		received++
	}
	wg.Wait()

	// Verify disjoint received nothing for Burst by sending one Other event and checking it arrives first.
	hub.Publish(events.Created{ID: "other-1", Name: "Other", OccurredAt: "2026-12-10T00:00:01Z"})
	_, data, err := disjoint.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var got events.Created
	if err := json.Unmarshal(data, &got); err != nil || got.ID != "other-1" {
		t.Fatalf("disjoint reader expected other-1, got %s", data)
	}

	// Publish after hub.Close() is a no-op (never panics or blocks).
	hub.Close()
	hub.Publish(events.Created{ID: "after-close", Name: "Other", OccurredAt: "2026-12-10T00:00:02Z"})
}

func TestParseSubscribeInvalidTypes(t *testing.T) {
	if _, err := ParseSubscribe(`{"subscribe":"not-an-array"}`); err == nil {
		t.Fatal("expected error when subscribe is not an array")
	}
	if _, err := ParseSubscribe(`{bad json`); err == nil {
		t.Fatal("expected error for malformed json")
	}
}

func TestSSEKeepaliveComment(t *testing.T) {
	hub := NewHub(Options{Keepalive: 30 * time.Millisecond})
	defer hub.Close()

	srv := httptest.NewServer(http.HandlerFunc(hub.ServeSSE))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"?names=Quiet", nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()

	buf := make([]byte, 256)
	var seen strings.Builder
	for !strings.Contains(seen.String(), ": keepalive") {
		n, err := res.Body.Read(buf)
		if n > 0 {
			seen.Write(buf[:n])
		}
		if err != nil {
			t.Fatalf("did not receive ': keepalive' before EOF/err (%v); got %q", err, seen.String())
		}
	}
}
