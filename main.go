// Command qits-events-goservice is the platform's event bus in Go, replacing
// the native Quarkus qits-events-service (qits-3707).
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"qits.wohlben.eu/qits-events-goservice/internal/api"
	"qits.wohlben.eu/qits-events-goservice/internal/config"
	"qits.wohlben.eu/qits-events-goservice/internal/events"
	"qits.wohlben.eu/qits-events-goservice/internal/ingress"
	"qits.wohlben.eu/qits-events-goservice/internal/publishrate"
	"qits.wohlben.eu/qits-events-goservice/internal/readerlag"
	"qits.wohlben.eu/qits-events-goservice/internal/retention"
	"qits.wohlben.eu/qits-events-goservice/internal/stream"
	"qits.wohlben.eu/qits-events-goservice/migrations"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-integrations-golib/telemetry"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-integrations-golib/tlsserve"
)

// Publisher names this service in its logs.
const Publisher = "qits-events-goservice"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	err := run(ctx, nil)
	stop()
	if err != nil {
		fmt.Fprintf(os.Stderr, "qits-events-goservice stopped: %v\n", err)
		os.Exit(1)
	}
}

// setupTelemetry is telemetry.Setup, but for a test that reads the metrics.
var setupTelemetry = telemetry.Setup

func run(ctx context.Context, listening func(plain, secure net.Addr)) (err error) {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	tokens, err := auth.FromEnv()
	if err != nil {
		return err
	}
	certificate, err := certificateFromEnv(cfg, tokens)
	if err != nil {
		return err
	}
	shutdown, err := setupTelemetry(ctx, telemetry.Options{Tokens: tokens})
	exporting := true
	switch {
	case errors.Is(err, telemetry.ErrNoEndpoint):
		shutdown, exporting = func(context.Context) error { return nil }, false
	case err != nil:
		return err
	}
	defer shutdown(context.Background())

	log := newLogger(Publisher, exporting, os.Stderr)
	slog.SetDefault(log)
	defer func() {
		if err != nil {
			log.Error("qits-events-goservice stopped", "error", err)
		}
	}()

	pool, err := db.OpenFromEnv(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	pool.Patience = cfg.DBRetryDeadline
	if _, err := migrations.Apply(ctx, pool); err != nil {
		return err
	}

	purger := retention.New(retention.Options{
		Pool:     pool,
		Interval: cfg.Retention.Interval,
		Batch:    cfg.Retention.Batch,
		Log:      log,
	})
	// Stopped when run returns, however it returns, and waited for before the
	// pool closes.
	purgeCtx, stopPurge := context.WithCancel(ctx)
	wait := purger.Start(purgeCtx)
	defer func() { stopPurge(); wait() }()

	hub := stream.NewHub(stream.Options{
		MaxPendingBytes:      cfg.Stream.MaxPendingBytes,
		MaxTotalPendingBytes: cfg.Stream.MaxTotalPendingBytes,
		Log:                  log,
	})
	defer hub.Close()
	if err := hub.RegisterGauges(nil); err != nil {
		return err
	}

	rates, err := publishrate.Register(publishrate.Options{Pool: pool, Log: log})
	if err != nil {
		return err
	}
	// Before the pool closes: telemetry collects once more after that.
	defer rates.Unregister()
	readers := readerlag.New(readerlag.Options{Pool: pool, Settle: cfg.StoredSettle, Log: log})
	lags, err := readers.Register(nil)
	if err != nil {
		return err
	}
	defer lags.Unregister()

	svc := events.NewService(events.Options{
		Pool:          pool,
		StoredSettle:  cfg.StoredSettle,
		CutoverBefore: cfg.CutoverBefore,
		Log:           log,
	})
	svc.OnCreated(hub.Publish)
	if certificate != nil {
		// In-process certificate reload notification: qits-events IS the bus,
		// so CertificateIssued / CertificateExpiring land right here without
		// needing a self-subscription or a second eventstream database.
		svc.OnCreated(func(ev events.Created) {
			if ev.Name == tlscert.EventIssued || ev.Name == tlscert.EventExpiring {
				var payload []byte
				if ev.Payload != nil {
					payload = []byte(*ev.Payload)
				}
				if herr := certificate.HandleEvent(ev.Name, payload); herr != nil {
					log.Warn("could not notify certificate holder of event", "event", ev.Name, "error", herr)
				}
			}
		})
	}

	var probes health.Registry
	probes.AddReadiness("database", pool.Ping)
	if certificate != nil {
		probes.AddReadiness("public-certificate", func(context.Context) error {
			if !certificate.Ready() {
				return errors.New("no public certificate yet")
			}
			return nil
		})
	}

	validator := auth.NewValidator()
	appHandler := api.New(api.Handler{
		Service:   svc,
		Hub:       hub,
		Validator: validator,
		Probes:    &probes,
		Log:       log,
		Readers:   readers,
	})
	handler := ingress.Wrap(appHandler, ingress.Options{
		Gate:     &auth.Normalizer{Validator: validator, Client: tokens, Domain: cfg.Domain, Log: log},
		Sessions: &auth.SessionGate{Client: tokens, Domain: cfg.Domain, Log: log},
		CORS:     cfg.Ingress.CORS,
		Domain:   cfg.Domain,
	})

	plain, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return err
	}
	opts := tlsserve.Options{
		PlainListener: plain,
		Log:           log,
		Linger:        15 * time.Second,
		ShutdownDelay: -1,
	}
	var secure net.Addr
	if certificate != nil {
		tl, err := net.Listen("tcp", cfg.TLSAddr)
		if err != nil {
			plain.Close()
			return err
		}
		opts.Source, opts.TLSListener, opts.ShutdownDelay, secure = certificate, tl, 0, tl.Addr()
	}
	log.Info("qits-events-goservice listening",
		"addr", plain.Addr().String(),
		"tls", secure != nil,
	)
	if listening != nil {
		listening(plain.Addr(), secure)
	}
	return tlsserve.Serve(ctx, handler, opts)
}

func certificateFromEnv(cfg config.Config, tokens tlscert.TokenSource) (*tlscert.Holder, error) {
	if !cfg.Ingress.TLS {
		return nil, nil
	}
	if strings.TrimSpace(os.Getenv(tlscert.EnvCertFile)) == "" && strings.TrimSpace(os.Getenv(tlscert.EnvKeyFile)) == "" {
		return nil, nil
	}
	return tlscert.New(tlscert.Options{Tokens: tokens})
}
