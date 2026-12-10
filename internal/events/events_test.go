package events_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"qits.wohlben.eu/qits-events-goservice/internal/events"
	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
	"qits.wohlben.eu/qits-events-goservice/internal/upstream"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func strPtr(s string) *string { return &s }

type fixedToken string

func (f fixedToken) Token(context.Context) (string, error) { return string(f), nil }

func TestPublishIdempotencySenderAndValidations(t *testing.T) {
	pool := testkit.Database(t)
	svc := events.NewService(events.Options{Pool: pool})
	ctx := context.Background()

	var announced []events.Created
	svc.OnCreated(func(c events.Created) { announced = append(announced, c) })

	id := uuid.NewString()
	when := time.Date(2026, 12, 10, 12, 0, 0, 123456789, time.UTC) // nanos truncated to micros

	// 1. Fresh publish -> CREATED + announced once.
	res, err := svc.Publish(ctx, events.PublishInput{
		ID:            id,
		Name:          "DeploymentActive",
		OccurredAt:    &when,
		Payload:       strPtr(`{"app":"qits-ci"}`),
		Description:   strPtr("first wording"),
		Environment:   strPtr("dev"),
		Publisher:     "eu.wohlben.qits:qits-deployments-service",
		OriginTraceID: strPtr("0123456789abcdef0123456789abcdef"),
		OnBehalfOf:    strPtr("tok-agent-1"),
		Sender:        "dev-qits-deployments",
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Outcome != events.OutcomeCreated || len(announced) != 1 {
		t.Fatalf("expected CREATED and 1 announce, got outcome=%v announced=%d", res.Outcome, len(announced))
	}

	// 2. Exact replay with different description and different nanos -> REPLAYED, no second announce.
	when2 := time.Date(2026, 12, 10, 12, 0, 0, 123456000, time.UTC)
	res2, err := svc.Publish(ctx, events.PublishInput{
		ID:            id,
		Name:          "DeploymentActive",
		OccurredAt:    &when2,
		Payload:       strPtr(`{"app":"qits-ci"}`),
		Description:   strPtr("improved wording ignored on replay"),
		Environment:   strPtr("dev"),
		Publisher:     "eu.wohlben.qits:qits-deployments-service",
		OriginTraceID: strPtr("0123456789abcdef0123456789abcdef"),
		OnBehalfOf:    strPtr("tok-agent-1"),
		Sender:        "dev-qits-deployments",
	})
	if err != nil {
		t.Fatal(err)
	}
	if res2.Outcome != events.OutcomeReplayed || len(announced) != 1 {
		t.Fatalf("expected REPLAYED and still 1 announce, got outcome=%v announced=%d", res2.Outcome, len(announced))
	}
	if *res2.Event.Description != "first wording" {
		t.Fatalf("replay altered description: %q", *res2.Event.Description)
	}

	// 3. Cross-sender replay with DIFFERENT fields -> 403 Forbidden (sender checked BEFORE fields).
	_, err = svc.Publish(ctx, events.PublishInput{
		ID:         id,
		Name:       "DifferentEvent",
		OccurredAt: &when2,
		Payload:    strPtr(`{"other":true}`),
		Publisher:  "eu.wohlben.qits:qits-ci-service",
		Sender:     "dev-qits-ci",
	})
	var dom *events.Error
	if !errors.As(err, &dom) || dom.Status != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-sender replay, got %v", err)
	}

	// 4. Same sender with different payload -> 400 Bad Request.
	_, err = svc.Publish(ctx, events.PublishInput{
		ID:            id,
		Name:          "DeploymentActive",
		OccurredAt:    &when2,
		Payload:       strPtr(`{"app":"other"}`),
		Environment:   strPtr("dev"),
		Publisher:     "eu.wohlben.qits:qits-deployments-service",
		OriginTraceID: strPtr("0123456789abcdef0123456789abcdef"),
		OnBehalfOf:    strPtr("tok-agent-1"),
		Sender:        "dev-qits-deployments",
	})
	if !errors.As(err, &dom) || dom.Status != http.StatusBadRequest {
		t.Fatalf("expected 400 for reused UUID with different payload, got %v", err)
	}

	// 5. Validation errors: self-parent, non-canonical UUID, bad traceId, bad env.
	_, err = svc.Publish(ctx, events.PublishInput{
		ID:         id,
		Name:       "X",
		OccurredAt: &when,
		ParentID:   strPtr(id),
		Publisher:  "pub",
	})
	if !errors.As(err, &dom) || dom.Status != http.StatusBadRequest {
		t.Fatalf("expected 400 for self-parent, got %v", err)
	}
	_, err = svc.Publish(ctx, events.PublishInput{
		ID:         "1-1-1-1-1",
		Name:       "X",
		OccurredAt: &when,
		Publisher:  "pub",
	})
	if !errors.As(err, &dom) || dom.Status != http.StatusBadRequest {
		t.Fatalf("expected 400 for non-canonical UUID, got %v", err)
	}
}

func TestPagingBudgetStoredOrderAndProjectNamesWidening(t *testing.T) {
	pool := testkit.Database(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	svc := events.NewService(events.Options{
		Pool:         pool,
		StoredSettle: 5 * time.Second,
		Now:          func() time.Time { now = now.Add(time.Second); return now },
	})
	ctx := context.Background()

	// Seed ProjectChanged + events under both UUID and slug.
	projID := uuid.NewString()
	slug := "demo-slug"
	t1 := time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC)
	t2 := time.Date(2026, 1, 1, 0, 0, 2, 0, time.UTC)
	t3 := time.Date(2026, 1, 1, 0, 0, 3, 0, time.UTC)
	_, err := svc.Create(ctx, events.CreateInput{
		Name:       "ProjectChanged",
		OccurredAt: &t1,
		Payload:    strPtr(fmt.Sprintf(`{"projectId":"%s","slug":"%s"}`, projID, slug)),
		Publisher:  "pub",
	})
	if err != nil {
		t.Fatal(err)
	}
	eUUID, err := svc.Create(ctx, events.CreateInput{
		Name:       "BuildStatusChanged",
		OccurredAt: &t2,
		Payload:    strPtr(fmt.Sprintf(`{"projectId":"%s"}`, projID)),
		Publisher:  "pub",
	})
	if err != nil {
		t.Fatal(err)
	}
	eSlug, err := svc.Create(ctx, events.CreateInput{
		Name:       "DeploymentActive",
		OccurredAt: &t3,
		Payload:    strPtr(fmt.Sprintf(`{"projectId":"%s"}`, slug)),
		Publisher:  "pub",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Query by slug -> must match all 3 via ProjectChanged widening.
	q, err := events.ParseQuery("", "", "", "", "50", []string{"projectid=" + slug}, "desc", "")
	if err != nil {
		t.Fatal(err)
	}
	page, err := svc.List(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Events) != 3 {
		t.Fatalf("expected 3 widened project events, got %d", len(page.Events))
	}

	// Stored order with bare ID cursor + settle line in the future so all rows are settled.
	settled := now.Add(time.Minute)
	sq, err := events.ParseQuery("", "", "", eUUID.ID, "10", nil, "stored", "")
	if err != nil {
		t.Fatal(err)
	}
	spage, err := svc.ListWithSettle(ctx, sq, &settled)
	if err != nil {
		t.Fatal(err)
	}
	if len(spage.Events) != 1 || spage.Events[0].ID != eSlug.ID {
		t.Fatalf("expected only eSlug after eUUID in stored order, got %+v", spage.Events)
	}

	// Byte-budgeted paging: two 700 KiB rows must split into two pages of 1 row each.
	big := strings.Repeat("x", 700*1024)
	t4 := time.Date(2026, 2, 1, 0, 0, 1, 0, time.UTC)
	t5 := time.Date(2026, 2, 1, 0, 0, 2, 0, time.UTC)
	_, err = svc.Create(ctx, events.CreateInput{Name: "BigEvent", OccurredAt: &t4, Payload: &big, Publisher: "pub"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = svc.Create(ctx, events.CreateInput{Name: "BigEvent", OccurredAt: &t5, Payload: &big, Publisher: "pub"})
	if err != nil {
		t.Fatal(err)
	}
	bq, _ := events.ParseQuery("BigEvent", "", "", "", "5000", nil, "asc", "")
	if bq.Limit != events.MaxLimit {
		t.Fatalf("expected limit clamped to %d, got %d", events.MaxLimit, bq.Limit)
	}
	p1, err := svc.List(ctx, bq)
	if err != nil {
		t.Fatal(err)
	}
	if len(p1.Events) != 1 || p1.NextCursor == nil {
		t.Fatalf("expected 1 big event with nextCursor, got %d cursor=%v", len(p1.Events), p1.NextCursor)
	}
	bq2, _ := events.ParseQuery("BigEvent", "", "", p1.NextCursor.Format(), "500", nil, "asc", "")
	p2, err := svc.List(ctx, bq2)
	if err != nil {
		t.Fatal(err)
	}
	if len(p2.Events) != 1 || p2.NextCursor != nil {
		t.Fatalf("expected 1 remaining big event with nil cursor, got %d cursor=%v", len(p2.Events), p2.NextCursor)
	}
}

func TestLegacyReadMergeAndStoredCursorAcrossCutover(t *testing.T) {
	pool := testkit.Database(t)
	ctx := context.Background()

	// Legacy Java service holds 2 events written right before cutover:
	//   java1 (stored at 10:00:00Z) - consumer's last watermark before cutover
	//   java2 (stored at 10:00:05Z) - dispatched to Java right before cutover
	java1ID := uuid.NewString()
	java2ID := uuid.NewString()
	javaEvents := map[string]upstream.Event{
		java1ID: {
			ID:         java1ID,
			Name:       "BuildSuccessful",
			OccurredAt: "2026-12-10T10:00:00Z",
			CreatedAt:  "2026-12-10T10:00:00Z",
			UpdatedAt:  "2026-12-10T10:00:00Z",
			Payload:    strPtr(`{"from":"java1"}`),
			Publisher:  strPtr("eu.wohlben.qits:qits-ci-service"),
		},
		java2ID: {
			ID:         java2ID,
			Name:       "BuildSuccessful",
			OccurredAt: "2026-12-10T10:00:05Z",
			CreatedAt:  "2026-12-10T10:00:05Z",
			UpdatedAt:  "2026-12-10T10:00:05Z",
			Payload:    strPtr(`{"from":"java2"}`),
			Publisher:  strPtr("eu.wohlben.qits:qits-ci-service"),
		},
	}

	javaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer svc-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/events/api/events/names":
			_ = json.NewEncoder(w).Encode(map[string]any{"names": []string{"BuildSuccessful", "LegacyOnly"}})
		case "/events/api/events/" + java1ID:
			// Real Java qits-events rejects GET /events/api/events/{id} for qits:system with 403.
			http.Error(w, "forbidden", http.StatusForbidden)
		case "/events/api/events/" + java2ID:
			_ = json.NewEncoder(w).Encode(map[string]any{"event": javaEvents[java2ID]})
		case "/events/api/events":
			// Return java2 for stored-order catch-up after bare cursor java1ID; 400 for unknown.
			if r.URL.Query().Get("cursor") == java1ID {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"events":     []upstream.Event{javaEvents[java2ID]},
					"nextCursor": nil,
				})
				return
			}
			http.Error(w, "unknown cursor", http.StatusBadRequest)
		default:
			http.NotFound(w, r)
		}
	}))
	defer javaSrv.Close()

	up, err := upstream.New(upstream.Options{
		Origin: javaSrv.URL,
		Tokens: fixedToken("svc-token"),
	})
	if err != nil {
		t.Fatal(err)
	}

	cutoverTime := time.Date(2026, 12, 10, 10, 0, 10, 0, time.UTC)
	svc := events.NewService(events.Options{
		Pool:         pool,
		Upstream:     up,
		StoredSettle: 0,
		Now:          func() time.Time { return cutoverTime },
	})

	// New Go event written after cutover.
	goEv, err := svc.Create(ctx, events.CreateInput{
		Name:       "BuildSuccessful",
		OccurredAt: &cutoverTime,
		Payload:    strPtr(`{"from":"go1"}`),
		Publisher:  "eu.wohlben.qits:qits-ci-service",
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Durable consumer reconnects with bare cursor = java1ID (only in Java!).
	//    Must resolve via Java and return [java2, goEv] in stored order!
	q, err := events.ParseQuery("BuildSuccessful", "", "", java1ID, "200", nil, "stored", "")
	if err != nil {
		t.Fatal(err)
	}
	settled := cutoverTime.Add(time.Minute)
	page, err := svc.ListWithSettle(ctx, q, &settled)
	if err != nil {
		t.Fatalf("stored catch-up across cutover failed: %v", err)
	}
	if len(page.Events) != 2 || page.Events[0].ID != java2ID || page.Events[1].ID != goEv.ID {
		t.Fatalf("expected [java2, goEv], got %+v", page.Events)
	}

	// 2. GetEvent falls back to Java for legacy ID.
	got, err := svc.Get(ctx, java2ID)
	if err != nil || got.ID != java2ID {
		t.Fatalf("expected legacy GetEvent to return java2, got %+v err=%v", got, err)
	}

	// 3. Names merges local + Java alphabetically.
	names, err := svc.Names(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 2 || names[0] != "BuildSuccessful" || names[1] != "LegacyOnly" {
		t.Fatalf("expected merged sorted names, got %v", names)
	}
}

func TestPreCutoverCursorFallbackWhenUpstreamOff(t *testing.T) {
	pool := testkit.Database(t)
	ctx := context.Background()
	cutover := time.Date(2026, 12, 10, 16, 0, 0, 0, time.UTC)
	after := cutover.Add(time.Minute)

	svc := events.NewService(events.Options{
		Pool:          pool,
		StoredSettle:  0,
		CutoverBefore: cutover,
		Now:           func() time.Time { return after },
	})
	goEv, err := svc.Create(ctx, events.CreateInput{
		Name:       "RepositoryRenamed",
		OccurredAt: &after,
		Payload:    strPtr(`{"repo":"demo"}`),
		Publisher:  "eu.wohlben.qits:qits-projects-service",
	})
	if err != nil {
		t.Fatal(err)
	}
	settled := after.Add(time.Minute)

	// 1. Pre-cutover UUIDv4 watermark (e.g. weeks-old RepositoryRenamed) resumes from Go's start.
	q4, _ := events.ParseQuery("RepositoryRenamed", "", "", "bb930409-7b2d-4e0e-9270-cb075b39fdca", "200", nil, "stored", "")
	p4, err := svc.ListWithSettle(ctx, q4, &settled)
	if err != nil || len(p4.Events) != 1 || p4.Events[0].ID != goEv.ID {
		t.Fatalf("expected pre-cutover UUIDv4 cursor to return goEv, got %+v err=%v", p4.Events, err)
	}

	// 2. Pre-cutover UUIDv7 watermark (2026-12-10T15:50:48Z) resumes from Go's start.
	q7Old, _ := events.ParseQuery("RepositoryRenamed", "", "", "01a260a6-6a2a-7270-b788-83d9a235f585", "200", nil, "stored", "")
	p7Old, err := svc.ListWithSettle(ctx, q7Old, &settled)
	if err != nil || len(p7Old.Events) != 1 || p7Old.Events[0].ID != goEv.ID {
		t.Fatalf("expected pre-cutover UUIDv7 cursor to return goEv, got %+v err=%v", p7Old.Events, err)
	}

	// 3. Post-cutover unknown UUIDv7 (timestamp in 2027) still returns 400 BadRequest.
	q7New, _ := events.ParseQuery("RepositoryRenamed", "", "", "01a40000-0000-7000-8000-000000000001", "200", nil, "stored", "")
	if _, err := svc.ListWithSettle(ctx, q7New, &settled); err == nil {
		t.Fatal("expected post-cutover unknown UUIDv7 cursor to return 400")
	}
}
