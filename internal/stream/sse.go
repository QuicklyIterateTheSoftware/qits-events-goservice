package stream

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/ids"
)

type sseFrame struct {
	eventID string
	data    string
	bytes   int64
}

type sseSink struct {
	boundedBookkeeping
	out    chan sseFrame
	cancel context.CancelFunc

	closeOnce sync.Once
	closed    chan struct{}
}

func (s *sseSink) IsOpen() bool {
	if s.isShed() {
		return false
	}
	select {
	case <-s.closed:
		return false
	default:
		return true
	}
}

func (s *sseSink) Send(eventID, frame string, nbytes int64) {
	if !s.accountAndCheck(nbytes) {
		return
	}
	select {
	case <-s.closed:
		s.released(nbytes)
	case s.out <- sseFrame{eventID: eventID, data: frame, bytes: nbytes}:
	default:
		// 256-frame buffer full: shed immediately so client reconnects & catches up.
		s.released(nbytes)
		s.Shed("exceeded SSE 256-frame buffer")
	}
}

func (s *sseSink) markClosed() {
	s.closeOnce.Do(func() {
		close(s.closed)
		s.releasedAll()
	})
}

// ServeSSE handles GET /events/api/stream?names=... as Server-Sent Events:
// immediate `: open` comment flush, 20s `: keepalive` comments, and
// `id: <eventId>\ndata: <json>\n\n` frames (no event: or retry: fields).
func (h *Hub) ServeSSE(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	if _, err := fmt.Fprint(w, ": open\n\n"); err != nil {
		return
	}
	if err := rc.Flush(); err != nil {
		return
	}

	ctx, cancel := context.WithCancel(r.Context())
	id := "sse-" + ids.New().String()
	sigs := ParseNames(r.URL.Query().Get("names"))

	var sink *sseSink
	sink = &sseSink{
		out:    make(chan sseFrame, SSEFrameCap),
		cancel: cancel,
		closed: make(chan struct{}),
	}
	initBoundedBookkeeping(
		&sink.boundedBookkeeping,
		id,
		TransportSSE,
		h.maxPending,
		h.pendingCounter(TransportSSE),
		h.log,
		func() {
			// Expire write deadline immediately so any stalled socket write unblocks and resets.
			_ = rc.SetWriteDeadline(time.Now())
			cancel()
		},
	)

	h.opened(sink, sigs)
	defer func() {
		h.closed(id)
		sink.markClosed()
		cancel()
	}()

	ticker := time.NewTicker(h.keepalive)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-sink.closed:
			return
		case f := <-sink.out:
			if _, err := fmt.Fprintf(w, "id: %s\ndata: %s\n\n", f.eventID, f.data); err != nil {
				sink.released(f.bytes)
				return
			}
			err := rc.Flush()
			sink.released(f.bytes)
			if err != nil {
				return
			}
		case <-ticker.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		}
	}
}
