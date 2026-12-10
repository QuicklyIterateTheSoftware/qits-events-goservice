package stream_test

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"qits.wohlben.eu/qits-events-goservice/internal/events"
	"qits.wohlben.eu/qits-events-goservice/internal/stream"
)

func waitUntil(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}

func TestWebSocketSubscribeReplaceAndFanOut(t *testing.T) {
	hub := stream.NewHub(stream.Options{})
	defer hub.Close()

	srv := httptest.NewServer(http.HandlerFunc(hub.ServeWebSocket))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()

	// Bad frame is ignored without closing the socket.
	if err := conn.Write(ctx, websocket.MessageText, []byte(`not json`)); err != nil {
		t.Fatal(err)
	}
	// Subscribe to Alpha only.
	if err := conn.Write(ctx, websocket.MessageText, []byte(`{"subscribe":["Alpha"]}`)); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 2*time.Second, func() bool { return hub.SubscriberCountFor("Alpha") == 1 })

	hub.Publish(events.Created{ID: "1", Name: "Beta", OccurredAt: "2026-12-10T00:00:00Z"})
	hub.Publish(events.Created{ID: "2", Name: "Alpha", OccurredAt: "2026-12-10T00:00:01Z"})

	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var got events.Created
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got.ID != "2" || got.Name != "Alpha" {
		t.Fatalf("expected Alpha id=2, got %+v", got)
	}

	// Replace with wildcard *.
	if err := conn.Write(ctx, websocket.MessageText, []byte(`{"subscribe":["*"]}`)); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 2*time.Second, func() bool { return hub.SubscriberCountFor("Anything") == 1 })
}

func TestSSEOpenKeepaliveAndEvents(t *testing.T) {
	hub := stream.NewHub(stream.Options{Keepalive: 50 * time.Millisecond})
	defer hub.Close()

	srv := httptest.NewServer(http.HandlerFunc(hub.ServeSSE))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"?names=DeploymentActive", nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()

	if ct := res.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("unexpected content-type: %q", ct)
	}

	sc := bufio.NewScanner(res.Body)
	if !sc.Scan() || sc.Text() != ": open" {
		t.Fatalf("expected ': open', got %q", sc.Text())
	}

	waitUntil(t, 2*time.Second, func() bool { return hub.SubscriberCountFor("DeploymentActive") == 1 })
	hub.Publish(events.Created{ID: "ev-1", Name: "DeploymentActive", OccurredAt: "2026-12-10T00:00:00Z"})

	var gotID, gotData string
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "id: ") {
			gotID = strings.TrimPrefix(line, "id: ")
		} else if strings.HasPrefix(line, "data: ") {
			gotData = strings.TrimPrefix(line, "data: ")
			break
		}
	}
	if gotID != "ev-1" || !strings.Contains(gotData, `"id":"ev-1"`) {
		t.Fatalf("unexpected SSE event: id=%q data=%q", gotID, gotData)
	}
}

func TestStreamGauges(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer mp.Shutdown(context.Background())

	hub := stream.NewHub(stream.Options{})
	defer hub.Close()
	if err := hub.RegisterGauges(mp.Meter("qits-events")); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(hub.ServeSSE))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"?names=*", nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()

	waitUntil(t, 2*time.Second, func() bool { return hub.SubscriberCount(stream.TransportSSE) == 1 })

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	foundPending, foundSubs := false, false
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == stream.MetricPending {
				foundPending = true
			}
			if m.Name == stream.MetricSubscribers {
				foundSubs = true
			}
		}
	}
	if !foundPending || !foundSubs {
		t.Fatalf("missing stream gauges: pending=%v subscribers=%v", foundPending, foundSubs)
	}
}

// TestGlobalBudgetShedsLargestStalledReader verifies qits-3652 global budget behavior.
type fakeSink struct {
	id        string
	transport string
	backlog   int64
	progress  int64
	shed      atomic.Bool
}

func (f *fakeSink) ID() string                               { return f.id }
func (f *fakeSink) Transport() string                        { return f.transport }
func (f *fakeSink) IsOpen() bool                             { return !f.shed.Load() }
func (f *fakeSink) Send(_, _ string, _ int64)                {}
func (f *fakeSink) PendingBytes() int64                      { return f.backlog }
func (f *fakeSink) BacklogBytes() int64                      { return f.backlog }
func (f *fakeSink) LastProgressNanos() int64                 { return f.progress }
func (f *fakeSink) Shed(_ string)                            { f.shed.Store(true) }

func TestParseNamesAndSubscribe(t *testing.T) {
	if len(stream.ParseNames("")) != 0 || len(stream.ParseNames(" , ")) != 0 {
		t.Fatal("blank names must produce empty set")
	}
	got := stream.ParseNames("A, B ,*")
	if len(got) != 3 {
		t.Fatalf("got %v", got)
	}
	sigs, err := stream.ParseSubscribe(`{"subscribe":["One","",123,"Two"]}`)
	if err != nil || len(sigs) != 2 {
		t.Fatalf("ParseSubscribe: %v %v", sigs, err)
	}
	if _, err := stream.ParseSubscribe(`{"other":[]}`); err == nil {
		t.Fatal("expected error for missing subscribe array")
	}
}
