// Package stream implements the live event fan-out over both transports —
// WebSocket (/events/stream) and Server-Sent Events (/events/api/stream) —
// sharing one subscription table, one serialization per event, per-reader and
// global pending-byte budgets (qits-3599, qits-3652), and OTel stream gauges.
package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"qits.wohlben.eu/qits-events-goservice/internal/events"
)

const (
	TransportWebSocket = "websocket"
	TransportSSE       = "sse"

	Everything     = "*"
	FanOutQueueCap = 1024
	SSEFrameCap    = 256
	KeepaliveEvery = 20 * time.Second

	MetricPending     = "qits.events.stream.pending"
	MetricSubscribers = "qits.events.stream.subscribers"
)

// Sink is one open stream reader (WebSocket or SSE).
type Sink interface {
	ID() string
	Transport() string
	IsOpen() bool
	Send(eventID, frame string, bytes int64)
	PendingBytes() int64
	BacklogBytes() int64
	LastProgressNanos() int64
	Shed(why string)
}

// Options configures Hub.
type Options struct {
	MaxPendingBytes      int64
	MaxTotalPendingBytes int64
	StalledAfter         time.Duration
	Keepalive            time.Duration
	Log                  *slog.Logger
}

type subscriber struct {
	sink       Sink
	signatures map[string]struct{}
}

// Hub owns the unified subscription table, ordered fan-out worker, and global
// backlog budget across WebSocket and SSE transports.
type Hub struct {
	maxPending      int64
	maxTotalPending int64
	stalledAfter    time.Duration
	keepalive       time.Duration
	log             *slog.Logger

	pendingWS  atomic.Int64
	pendingSSE atomic.Int64

	mu          sync.RWMutex
	subscribers map[string]*subscriber

	queue chan func()
	stop  chan struct{}
	once  sync.Once
}

// NewHub constructs and starts a Hub. Call Close when shutting down.
func NewHub(o Options) *Hub {
	if o.MaxPendingBytes <= 0 {
		o.MaxPendingBytes = 1 << 20
	}
	if o.MaxTotalPendingBytes <= 0 {
		o.MaxTotalPendingBytes = 32 << 20
	}
	if o.StalledAfter <= 0 {
		o.StalledAfter = time.Second
	}
	if o.Keepalive <= 0 {
		o.Keepalive = KeepaliveEvery
	}
	log := o.Log
	if log == nil {
		log = slog.Default()
	}
	h := &Hub{
		maxPending:      o.MaxPendingBytes,
		maxTotalPending: o.MaxTotalPendingBytes,
		stalledAfter:    o.StalledAfter,
		keepalive:       o.Keepalive,
		log:             log,
		subscribers:     make(map[string]*subscriber),
		queue:           make(chan func(), FanOutQueueCap),
		stop:            make(chan struct{}),
	}
	go h.fanOutLoop()
	go h.budgetLoop()
	return h
}

// Close stops background goroutines and sheds open readers.
func (h *Hub) Close() {
	h.once.Do(func() {
		close(h.stop)
		h.mu.Lock()
		all := make([]Sink, 0, len(h.subscribers))
		for _, sub := range h.subscribers {
			all = append(all, sub.sink)
		}
		clear(h.subscribers)
		h.mu.Unlock()
		for _, s := range all {
			s.Shed("server shutting down")
		}
	})
}

func (h *Hub) fanOutLoop() {
	for {
		select {
		case <-h.stop:
			return
		case fn := <-h.queue:
			fn()
		}
	}
}

func (h *Hub) budgetLoop() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-h.stop:
			return
		case <-t.C:
			if h.backlogBytes() > h.maxTotalPending {
				select {
				case h.queue <- h.HoldBudget:
				default:
				}
			}
		}
	}
}

func (h *Hub) pendingCounter(transport string) *atomic.Int64 {
	if transport == TransportSSE {
		return &h.pendingSSE
	}
	return &h.pendingWS
}

// PendingBytes returns UTF-8 bytes currently owed on transport (for OTel gauge).
func (h *Hub) PendingBytes(transport string) int64 {
	return h.pendingCounter(transport).Load()
}

// SubscriberCount returns active readers on transport (for OTel gauge).
func (h *Hub) SubscriberCount(transport string) int64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	var n int64
	for _, s := range h.subscribers {
		if s.sink.Transport() == transport {
			n++
		}
	}
	return n
}

// SubscriberCountFor returns active readers matching event name (for tests).
func (h *Hub) SubscriberCountFor(name string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	n := 0
	for _, s := range h.subscribers {
		if matches(s.signatures, name) {
			n++
		}
	}
	return n
}

// RegisterGauges exports qits.events.stream.pending and
// qits.events.stream.subscribers on meter (or the global meter if nil).
func (h *Hub) RegisterGauges(meter metric.Meter) error {
	if meter == nil {
		meter = otel.Meter("qits-events")
	}
	transportAttr := attribute.Key("transport")
	_, err := meter.Int64ObservableGauge(
		MetricPending,
		metric.WithUnit("By"),
		metric.WithDescription("UTF-8 bytes of event stream frames owed to readers"),
		metric.WithInt64Callback(func(_ context.Context, obs metric.Int64Observer) error {
			obs.Observe(h.PendingBytes(TransportWebSocket), metric.WithAttributes(transportAttr.String(TransportWebSocket)))
			obs.Observe(h.PendingBytes(TransportSSE), metric.WithAttributes(transportAttr.String(TransportSSE)))
			return nil
		}),
	)
	if err != nil {
		return err
	}
	_, err = meter.Int64ObservableGauge(
		MetricSubscribers,
		metric.WithUnit("{subscriber}"),
		metric.WithDescription("Event stream readers in the fan-out"),
		metric.WithInt64Callback(func(_ context.Context, obs metric.Int64Observer) error {
			obs.Observe(h.SubscriberCount(TransportWebSocket), metric.WithAttributes(transportAttr.String(TransportWebSocket)))
			obs.Observe(h.SubscriberCount(TransportSSE), metric.WithAttributes(transportAttr.String(TransportSSE)))
			return nil
		}),
	)
	return err
}

func (h *Hub) opened(sink Sink, signatures map[string]struct{}) {
	cp := make(map[string]struct{}, len(signatures))
	for k := range signatures {
		cp[k] = struct{}{}
	}
	h.mu.Lock()
	h.subscribers[sink.ID()] = &subscriber{sink: sink, signatures: cp}
	h.mu.Unlock()
}

func (h *Hub) closed(id string) {
	h.mu.Lock()
	delete(h.subscribers, id)
	h.mu.Unlock()
}

func (h *Hub) subscribe(id, rawFrame string) {
	sigs, err := ParseSubscribe(rawFrame)
	if err != nil {
		h.log.Debug("dropped unreadable stream subscribe frame", "connection", id, "error", err)
		return
	}
	h.mu.Lock()
	if existing, ok := h.subscribers[id]; ok {
		h.subscribers[id] = &subscriber{sink: existing.sink, signatures: sigs}
	}
	h.mu.Unlock()
}

// Publish enqueues a newly committed event onto the ordered fan-out worker.
// Never blocks the caller; if the fan-out queue is full, sheds every reader.
func (h *Hub) Publish(ev events.Created) {
	h.mu.RLock()
	empty := len(h.subscribers) == 0
	h.mu.RUnlock()
	if empty {
		return
	}
	select {
	case <-h.stop:
		return
	case h.queue <- func() { h.fanOut(ev) }:
	default:
		h.overloaded()
	}
}

func (h *Hub) fanOut(ev events.Created) {
	raw, err := json.Marshal(ev)
	if err != nil {
		h.log.Error("could not serialize event for stream", "id", ev.ID, "error", err)
		return
	}
	frame := string(raw)
	nbytes := int64(len(raw))

	h.mu.RLock()
	targets := make([]*subscriber, 0, len(h.subscribers))
	for _, sub := range h.subscribers {
		if matches(sub.signatures, ev.Name) {
			targets = append(targets, sub)
		}
	}
	h.mu.RUnlock()

	for _, sub := range targets {
		sink := sub.sink
		if !sink.IsOpen() {
			h.closed(sink.ID())
			continue
		}
		sink.Send(ev.ID, frame, nbytes)
		if !sink.IsOpen() {
			h.closed(sink.ID())
		}
	}
	h.HoldBudget()
}

// HoldBudget enforces maxTotalPendingBytes by shedding the largest stalled
// reader first until total backlog fits within the budget (qits-3652).
func (h *Hub) HoldBudget() {
	total := h.backlogBytes()
	if total <= h.maxTotalPending {
		return
	}
	now := time.Now().UnixNano()
	stalledNanos := h.stalledAfter.Nanoseconds()

	h.mu.RLock()
	var stalled []Sink
	for _, sub := range h.subscribers {
		s := sub.sink
		if s.BacklogBytes() > 0 && now-s.LastProgressNanos() >= stalledNanos {
			stalled = append(stalled, s)
		}
	}
	h.mu.RUnlock()

	sort.Slice(stalled, func(i, j int) bool {
		return stalled[i].BacklogBytes() > stalled[j].BacklogBytes()
	})
	for _, s := range stalled {
		if total <= h.maxTotalPending {
			break
		}
		b := s.BacklogBytes()
		s.Shed(fmt.Sprintf("owes largest stalled backlog (%d bytes) while stream owes %d past %d budget", b, total, h.maxTotalPending))
		h.closed(s.ID())
		total -= b
	}
}

func (h *Hub) backlogBytes() int64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	var total int64
	for _, sub := range h.subscribers {
		total += sub.sink.BacklogBytes()
	}
	return total
}

func (h *Hub) overloaded() {
	h.log.Warn("stream fan-out queue full; ending every stream connection", "capacity", FanOutQueueCap)
	h.mu.Lock()
	all := make([]Sink, 0, len(h.subscribers))
	for _, sub := range h.subscribers {
		all = append(all, sub.sink)
	}
	clear(h.subscribers)
	h.mu.Unlock()
	for _, s := range all {
		s.Shed("was open while the fan-out queue was full")
	}
}

func matches(sigs map[string]struct{}, name string) bool {
	if _, ok := sigs[Everything]; ok {
		return true
	}
	_, ok := sigs[name]
	return ok
}

// ParseNames parses ?names=A,B for SSE. Blank or absent means silence.
func ParseNames(raw string) map[string]struct{} {
	out := map[string]struct{}{}
	if strings.TrimSpace(raw) == "" {
		return out
	}
	for _, part := range strings.Split(raw, ",") {
		if t := strings.TrimSpace(part); t != "" {
			out[t] = struct{}{}
		}
	}
	return out
}

// ParseSubscribe parses {"subscribe":["A","B"]} for WebSocket.
func ParseSubscribe(raw string) (map[string]struct{}, error) {
	var msg struct {
		Subscribe json.RawMessage `json:"subscribe"`
	}
	if err := json.Unmarshal([]byte(raw), &msg); err != nil {
		return nil, fmt.Errorf("not JSON: %w", err)
	}
	if len(msg.Subscribe) == 0 {
		return nil, fmt.Errorf("no 'subscribe' array")
	}
	var entries []any
	if err := json.Unmarshal(msg.Subscribe, &entries); err != nil {
		return nil, fmt.Errorf("no 'subscribe' array")
	}
	out := map[string]struct{}{}
	for _, e := range entries {
		if s, ok := e.(string); ok && strings.TrimSpace(s) != "" {
			out[s] = struct{}{}
		}
	}
	return out, nil
}

// boundedBookkeeping holds the per-reader byte/frame counters shared by both
// WebSocket and SSE sinks, matching BoundedSink.java.
type boundedBookkeeping struct {
	id               string
	transport        string
	maxPending       int64
	transportPending *atomic.Int64
	log              *slog.Logger

	pending      atomic.Int64
	frames       atomic.Int64
	shed         atomic.Bool
	lastProgress atomic.Int64
	abortFn      func()
}

func initBoundedBookkeeping(b *boundedBookkeeping, id, transport string, maxPending int64, transportPending *atomic.Int64, log *slog.Logger, abortFn func()) {
	b.id = id
	b.transport = transport
	b.maxPending = maxPending
	b.transportPending = transportPending
	b.log = log
	b.abortFn = abortFn
	b.lastProgress.Store(time.Now().UnixNano())
}

func (b *boundedBookkeeping) ID() string              { return b.id }
func (b *boundedBookkeeping) Transport() string       { return b.transport }
func (b *boundedBookkeeping) PendingBytes() int64     { return b.pending.Load() }
func (b *boundedBookkeeping) LastProgressNanos() int64 { return b.lastProgress.Load() }

func (b *boundedBookkeeping) BacklogBytes() int64 {
	if b.frames.Load() > 1 {
		return b.pending.Load()
	}
	return 0
}

func (b *boundedBookkeeping) isShed() bool { return b.shed.Load() }

func (b *boundedBookkeeping) accountAndCheck(nbytes int64) bool {
	if b.shed.Load() {
		return false
	}
	owed := b.pending.Add(nbytes)
	queued := b.frames.Add(1)
	if queued == 1 {
		b.lastProgress.Store(time.Now().UnixNano())
	}
	b.transportPending.Add(nbytes)
	if owed > b.maxPending && queued > 1 {
		b.released(nbytes)
		b.Shed(fmt.Sprintf("owes %d bytes of frames, past its %d bound", owed, b.maxPending))
		return false
	}
	return true
}

func (b *boundedBookkeeping) released(nbytes int64) {
	b.lastProgress.Store(time.Now().UnixNano())
	b.pending.Add(-nbytes)
	b.frames.Add(-1)
	b.transportPending.Add(-nbytes)
}

func (b *boundedBookkeeping) releasedAll() {
	left := b.pending.Swap(0)
	b.frames.Store(0)
	b.transportPending.Add(-left)
}

func (b *boundedBookkeeping) Shed(why string) {
	if !b.shed.CompareAndSwap(false, true) {
		return
	}
	b.log.Warn("ending stream connection so it reconnects and catches up",
		"transport", b.transport, "connection", b.id, "reason", why)
	if b.abortFn != nil {
		b.abortFn()
	}
}
