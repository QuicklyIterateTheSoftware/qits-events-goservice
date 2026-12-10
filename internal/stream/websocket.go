package stream

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/ids"
)

const (
	wsOverflowReason = "event stream backlog over its bound; reconnect and catch up from /events/api/events"
	wsWriteTimeout   = 30 * time.Second
)

type wsFrame struct {
	data  string
	bytes int64
}

type wsSink struct {
	boundedBookkeeping
	conn   *websocket.Conn
	cancel context.CancelFunc
	out    chan wsFrame

	closeOnce sync.Once
	closed    chan struct{}
}

func (s *wsSink) IsOpen() bool {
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

func (s *wsSink) Send(_ string, frame string, nbytes int64) {
	if !s.accountAndCheck(nbytes) {
		return
	}
	select {
	case <-s.closed:
		s.released(nbytes)
	case s.out <- wsFrame{data: frame, bytes: nbytes}:
	default:
		s.released(nbytes)
		s.Shed("websocket outbound channel full")
	}
}

func (s *wsSink) markClosed() {
	s.closeOnce.Do(func() {
		close(s.closed)
		s.releasedAll()
	})
}

// ServeWebSocket upgrades GET /events/stream and manages subscribe frames and
// non-blocking outbound event delivery.
func (h *Hub) ServeWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:       []string{auth.WebSocketBearerMarker},
		CompressionMode:    websocket.CompressionDisabled,
		InsecureSkipVerify: true, // Origin already checked by ingress/Normalizer.
	})
	if err != nil {
		return
	}

	ctx, cancel := context.WithCancel(r.Context())
	id := "ws-" + ids.New().String()

	var sink *wsSink
	sink = &wsSink{
		conn:   conn,
		cancel: cancel,
		out:    make(chan wsFrame, 1024),
		closed: make(chan struct{}),
	}
	initBoundedBookkeeping(
		&sink.boundedBookkeeping,
		id,
		TransportWebSocket,
		h.maxPending,
		h.pendingCounter(TransportWebSocket),
		h.log,
		func() {
			// Best-effort 1013 close frame, then cancel read/write loops.
			go func() {
				_ = conn.Close(websocket.StatusTryAgainLater, wsOverflowReason)
				cancel()
			}()
		},
	)

	h.opened(sink, nil)
	defer func() {
		h.closed(id)
		sink.markClosed()
		cancel()
		_ = conn.CloseNow()
	}()

	// Writer goroutine: drains sink.out so the Hub fan-out never blocks.
	writeDone := make(chan struct{})
	go func() {
		defer close(writeDone)
		for {
			select {
			case <-ctx.Done():
				return
			case <-sink.closed:
				return
			case f := <-sink.out:
				wctx, wcancel := context.WithTimeout(ctx, wsWriteTimeout)
				err := conn.Write(wctx, websocket.MessageText, []byte(f.data))
				wcancel()
				sink.released(f.bytes)
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()

	// Reader loop: applies {"subscribe": [...]} frames until disconnect.
	for {
		msgType, data, err := conn.Read(ctx)
		if err != nil {
			break
		}
		if msgType == websocket.MessageText {
			h.subscribe(id, string(data))
		}
	}
	cancel()
	<-writeDone
}
