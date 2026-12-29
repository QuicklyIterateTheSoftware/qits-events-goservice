package events_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"qits.wohlben.eu/qits-events-goservice/internal/events"
	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func strPtr(s string) *string { return &s }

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
		Keep:          "30d",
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
		Keep:          "30d",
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
		Keep:       "30d",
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
		Keep:          "30d",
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
		Keep:       "30d",
	})
	if !errors.As(err, &dom) || dom.Status != http.StatusBadRequest {
		t.Fatalf("expected 400 for self-parent, got %v", err)
	}
	_, err = svc.Publish(ctx, events.PublishInput{
		ID:         "1-1-1-1-1",
		Name:       "X",
		OccurredAt: &when,
		Publisher:  "pub",
		Keep:       "30d",
	})
	if !errors.As(err, &dom) || dom.Status != http.StatusBadRequest {
		t.Fatalf("expected 400 for non-canonical UUID, got %v", err)
	}
}

func TestPagingBudgetStoredOrderAndProjectNamesWidening(t *testing.T) {
	pool := testkit.Database(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	svc := events.NewService(events.Options{
		Pool: pool,
		Now:  func() time.Time { now = now.Add(time.Second); return now },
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
		Keep:       "30d",
	})
	if err != nil {
		t.Fatal(err)
	}
	eUUID, err := svc.Create(ctx, events.CreateInput{
		Name:       "BuildStatusChanged",
		OccurredAt: &t2,
		Payload:    strPtr(fmt.Sprintf(`{"projectId":"%s"}`, projID)),
		Publisher:  "pub",
		Keep:       "30d",
	})
	if err != nil {
		t.Fatal(err)
	}
	eSlug, err := svc.Create(ctx, events.CreateInput{
		Name:       "DeploymentActive",
		OccurredAt: &t3,
		Payload:    strPtr(fmt.Sprintf(`{"projectId":"%s"}`, slug)),
		Publisher:  "pub",
		Keep:       "30d",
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

	// Stored order with bare ID cursor.
	sq, err := events.ParseQuery("", "", "", eUUID.ID, "10", nil, "stored", "")
	if err != nil {
		t.Fatal(err)
	}
	spage, err := svc.List(ctx, sq)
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
	_, err = svc.Create(ctx, events.CreateInput{Name: "BigEvent", OccurredAt: &t4, Payload: &big, Publisher: "pub", Keep: "30d"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = svc.Create(ctx, events.CreateInput{Name: "BigEvent", OccurredAt: &t5, Payload: &big, Publisher: "pub", Keep: "30d"})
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

// The filter projectid finds the events of a project whichever of "projectId"
// and "projectSlug" they have, and answers an id as it answers a slug (qits-5439).
func TestTheProjectFilterFindsEitherKey(t *testing.T) {
	pool := testkit.Database(t)
	base := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	svc := events.NewService(events.Options{Pool: pool, Now: func() time.Time { return base }})
	ctx := context.Background()

	const (
		mine, other, created = "0a000000-0000-7000-8000-000000000001", "0a000000-0000-7000-8000-000000000002", "0a000000-0000-7000-8000-000000000003"
		stranger             = "0a000000-0000-7000-8000-000000000004"
	)
	label := map[string]string{} // event id -> label
	n := 0
	put := func(name, as, payload string) {
		t.Helper()
		n++
		at := base.Add(time.Duration(n) * time.Second)
		ev, err := svc.Create(ctx, events.CreateInput{Name: name, OccurredAt: &at, Payload: &payload, Publisher: "p", Keep: "30d"})
		if err != nil {
			t.Fatal(err)
		}
		label[ev.ID] = as
	}
	const state = "ReleaseRequestStateChanged"
	put("ProjectCreated", "mine made", `{"projectId":"`+mine+`","slug":"my_old"}`)
	put("ProjectChanged", "mine renamed", `{"projectId":"`+mine+`","slug":"mine"}`)
	put("ProjectChanged", "other", `{"projectId":"`+other+`","slug":"other"}`)
	put("ProjectCreated", "created", `{"projectId":"`+created+`","slug":"created"}`)

	put(state, "by id", `{"projectId":"`+mine+`","repoName":"r","state":"FINALIZED"}`)
	put(state, "slug in projectId", `{"projectId":"mine","repoName":"r","state":"RELEASED"}`)
	put(state, "by projectSlug", `{"projectSlug":"mine","repoName":"r","state":"FINALIZED"}`)
	put(state, "both", `{"projectId":"`+mine+`","projectSlug":"mine","repoName":"r","state":"RELEASED"}`)
	put("Work", "nested", `{"entities":[{"projectSlug":"Mine"}]}`)
	put("Work", "old slug", `{"projectSlug":"my_old"}`)

	put(state, "other by projectSlug", `{"projectSlug":"other","repoName":"r","state":"FINALIZED"}`)
	put(state, "other both", `{"projectId":"`+other+`","projectSlug":"other","repoName":"r","state":"FINALIZED"}`)
	put("Work", "slug that starts alike", `{"projectSlug":"mine-too"}`)
	put("Work", "slug with a letter for the _", `{"projectSlug":"myxold"}`)
	put("Work", "my slug under another key", `{"repoName":"mine","slug":"mine","upstreamProjectSlug":"mine"}`)
	put("Work", "created by projectSlug", `{"projectSlug":"created"}`)
	put("Work", "created by id", `{"projectId":"`+created+`"}`)
	put("Work", "unknown by projectSlug", `{"projectSlug":"unknown"}`)
	put("Work", "unknown in projectId", `{"projectId":"unknown"}`)
	put("Work", "stranger", `{"projectId":"`+stranger+`"}`)

	read := func(name, limit, order string, attrs ...string) []string {
		t.Helper()
		q, err := events.ParseQuery(name, "", "", "", limit, attrs, order, "")
		if err != nil {
			t.Fatal(err)
		}
		page, err := svc.List(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		got := []string{}
		for _, ev := range page.Events {
			got = append(got, label[ev.ID])
		}
		return got
	}
	all := []string{"old slug", "nested", "both", "by projectSlug", "slug in projectId", "by id", "mine renamed", "mine made"}
	for _, tc := range []struct {
		asked string
		want  []string
	}{
		{"projectid=mine", all},
		{"projectid=" + mine, all},
		{"projectid=my_old", all},
		{"projectId=MINE", all},
		{"PROJECTID=" + strings.ToUpper(mine), all},
		{"projectid=created", []string{"created by id", "created by projectSlug", "created"}},
		{"projectid=" + created, []string{"created by id", "created by projectSlug", "created"}},
		{"projectid=unknown", []string{"unknown in projectId", "unknown by projectSlug"}},
		{"projectid=" + stranger, []string{"stranger"}},
		{"projectid=nobody", []string{}},
		{"projectid=m%", []string{}},
		{`projectid=mine\`, []string{}},
		// A key of its own, as before: only the literal key and value.
		{"projectslug=mine", []string{"nested", "both", "by projectSlug"}},
		{"projectSlug=" + mine, []string{}},
	} {
		if got := read("", "", "desc", tc.asked); !slices.Equal(got, tc.want) {
			t.Errorf("attr=%s finds %q, want %q", tc.asked, got, tc.want)
		}
		// As a set: all were stored at one instant.
		got, want := read("", "", "stored", tc.asked), slices.Clone(tc.want)
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("attr=%s finds %q in stored order, want %q", tc.asked, got, want)
		}
	}

	// The checkout daemon: the newest finalized release of a repository.
	for _, project := range []string{"mine", mine} {
		got := read(state, "1", "desc", "reponame=r", "state=finalized", "projectid="+project)
		if !slices.Equal(got, []string{"by projectSlug"}) {
			t.Errorf("the newest finalized release of %s is %q", project, got)
		}
	}
}

// Each pattern costs time on every stored event.
func TestPatternsAreDistinct(t *testing.T) {
	f := events.AttrFilter{Key: "projectid", Values: []string{"a", "B", "b", "id"}, Slugs: []string{"a", "b"}}
	want := []string{`%"projectid":"a"%`, `%"projectid":"b"%`, `%"projectid":"id"%`, `%"projectslug":"a"%`, `%"projectslug":"b"%`}
	if got := f.Patterns(); !slices.Equal(got, want) {
		t.Errorf("patterns %q, want %q", got, want)
	}
}

func TestTheSearchTakesItsTextLiterally(t *testing.T) {
	pool := testkit.Database(t)
	svc := events.NewService(events.Options{Pool: pool})
	ctx := context.Background()
	payloads := []string{`{"k":"100% a_b!"}`, `{"k":"1000 axb!"}`, `{"k":"c\\d"}`, `{"k":"cd"}`}
	for i := range payloads {
		if _, err := svc.Create(ctx, events.CreateInput{Name: "E", Payload: &payloads[i], Publisher: "p", Keep: "30d"}); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ q, attr, want string }{
		{q: "100%", want: payloads[0]},
		{q: "A_B!", want: payloads[0]},
		{attr: "K=100% a_b!", want: payloads[0]},
		{q: `c\\d`, want: payloads[2]},
		{attr: `k=c\\d`, want: payloads[2]},
	} {
		q, err := events.ParseQuery("", "", tc.q, "", "", []string{tc.attr}, "", "")
		if err != nil {
			t.Fatal(err)
		}
		page, err := svc.List(ctx, q)
		if err != nil || len(page.Events) != 1 || *page.Events[0].Payload != tc.want {
			t.Errorf("q=%s attr=%s finds %+v, %v", tc.q, tc.attr, page.Events, err)
		}
	}
}

func TestPreCutoverCursorFallbackWhenUpstreamOff(t *testing.T) {
	pool := testkit.Database(t)
	ctx := context.Background()
	cutover := time.Date(2026, 12, 10, 16, 0, 0, 0, time.UTC)
	after := cutover.Add(time.Minute)

	svc := events.NewService(events.Options{
		Pool:          pool,
		CutoverBefore: cutover,
		Now:           func() time.Time { return after },
	})
	goEv, err := svc.Create(ctx, events.CreateInput{
		Name:       "RepositoryRenamed",
		OccurredAt: &after,
		Payload:    strPtr(`{"repo":"demo"}`),
		Publisher:  "eu.wohlben.qits:qits-projects-service",
		Keep:       "30d",
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Pre-cutover UUIDv4 watermark (e.g. weeks-old RepositoryRenamed) resumes from Go's start.
	q4, _ := events.ParseQuery("RepositoryRenamed", "", "", "bb930409-7b2d-4e0e-9270-cb075b39fdca", "200", nil, "stored", "")
	p4, err := svc.List(ctx, q4)
	if err != nil || len(p4.Events) != 1 || p4.Events[0].ID != goEv.ID {
		t.Fatalf("expected pre-cutover UUIDv4 cursor to return goEv, got %+v err=%v", p4.Events, err)
	}

	// 2. Pre-cutover UUIDv7 watermark (2026-12-10T15:50:48Z) resumes from Go's start.
	q7Old, _ := events.ParseQuery("RepositoryRenamed", "", "", "01a260a6-6a2a-7270-b788-83d9a235f585", "200", nil, "stored", "")
	p7Old, err := svc.List(ctx, q7Old)
	if err != nil || len(p7Old.Events) != 1 || p7Old.Events[0].ID != goEv.ID {
		t.Fatalf("expected pre-cutover UUIDv7 cursor to return goEv, got %+v err=%v", p7Old.Events, err)
	}

	// 3. Post-cutover unknown UUIDv7 (timestamp in 2027) still returns 400 BadRequest.
	q7New, _ := events.ParseQuery("RepositoryRenamed", "", "", "01a40000-0000-7000-8000-000000000001", "200", nil, "stored", "")
	if _, err := svc.List(ctx, q7New); err == nil {
		t.Fatal("expected post-cutover unknown UUIDv7 cursor to return 400")
	}
}

func TestPageByteBudgetSplittingAndOversizedSingleRow(t *testing.T) {
	pool := testkit.Database(t)
	ctx := context.Background()
	base := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	svc := events.NewService(events.Options{
		Pool: pool,
		Now:  func() time.Time { return base },
	})

	// Two 600 KiB rows exceed the 1 MiB page cap together -> must split across 2 pages.
	big600k := `{"blob":"` + strings.Repeat("a", 600*1024) + `"}`
	t1 := base.Add(time.Second)
	t2 := base.Add(2 * time.Second)
	e1, err := svc.Create(ctx, events.CreateInput{Name: "Big", OccurredAt: &t1, Payload: &big600k, Publisher: "pub", Keep: "30d"})
	if err != nil {
		t.Fatal(err)
	}
	e2, err := svc.Create(ctx, events.CreateInput{Name: "Big", OccurredAt: &t2, Payload: &big600k, Publisher: "pub", Keep: "30d"})
	if err != nil {
		t.Fatal(err)
	}

	q, err := events.ParseQuery("Big", "", "", "", "50", nil, "asc", "")
	if err != nil {
		t.Fatal(err)
	}
	p1, err := svc.List(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	if len(p1.Events) != 1 || p1.Events[0].ID != e1.ID || p1.NextCursor == nil {
		t.Fatalf("expected 1st page [e1] with nextCursor, got len=%d next=%v", len(p1.Events), p1.NextCursor)
	}
	q2, err := events.ParseQuery("Big", "", "", p1.NextCursor.Format(), "50", nil, "asc", "")
	if err != nil {
		t.Fatal(err)
	}
	p2, err := svc.List(ctx, q2)
	if err != nil {
		t.Fatal(err)
	}
	if len(p2.Events) != 1 || p2.Events[0].ID != e2.ID || p2.NextCursor != nil {
		t.Fatalf("expected 2nd page [e2] with nil nextCursor, got len=%d next=%v", len(p2.Events), p2.NextCursor)
	}

	// Single row larger than 1 MiB must still be returned alone (never deadlocks paging).
	big1200k := `{"blob":"` + strings.Repeat("b", 1200*1024) + `"}`
	t3 := base.Add(3 * time.Second)
	e3, err := svc.Create(ctx, events.CreateInput{Name: "Huge", OccurredAt: &t3, Payload: &big1200k, Publisher: "pub", Keep: "30d"})
	if err != nil {
		t.Fatal(err)
	}
	qh, _ := events.ParseQuery("Huge", "", "", "", "50", nil, "desc", "")
	ph, err := svc.List(ctx, qh)
	if err != nil || len(ph.Events) != 1 || ph.Events[0].ID != e3.ID {
		t.Fatalf("expected oversized single event returned alone, got len=%d err=%v", len(ph.Events), err)
	}
}

func TestConcurrentIdenticalPublishRace(t *testing.T) {
	pool := testkit.Database(t)
	ctx := context.Background()
	svc := events.NewService(events.Options{Pool: pool})
	id := uuid.NewString()
	when := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	const workers = 6
	var created, replayed int
	var mu sync.Mutex
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := svc.Publish(ctx, events.PublishInput{
				ID: id, Name: "RaceEvent", OccurredAt: &when,
				Payload: strPtr(`{"n":1}`), Publisher: "pub", Sender: "dev-ci", Keep: "30d",
			})
			if err != nil {
				errs <- err
				return
			}
			mu.Lock()
			if res.Outcome == events.OutcomeCreated {
				created++
			} else {
				replayed++
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent publish failed: %v", err)
	}
	if created != 1 || replayed != workers-1 {
		t.Fatalf("expected 1 created and %d replayed, got created=%d replayed=%d", workers-1, created, replayed)
	}
}

func TestValidationsQueryParsingChildrenNamesAndDelete(t *testing.T) {
	pool := testkit.Database(t)
	ctx := context.Background()
	svc := events.NewService(events.Options{Pool: pool})

	// Error.Error(), NotFound, Order.String(), FormatInstant(0 micros vs non-zero).
	nf := events.NotFound("missing")
	if nf.Error() != "missing" || nf.Status != http.StatusNotFound {
		t.Fatalf("unexpected NotFound: %+v", nf)
	}
	if events.OrderDesc.String() != "desc" || events.OrderAsc.String() != "asc" || events.OrderStored.String() != "stored" {
		t.Fatal("unexpected Order.String()")
	}
	if got := events.FormatInstant(time.Date(2026, 1, 1, 0, 0, 0, 120000000, time.UTC)); got != "2026-01-01T00:00:00.120Z" {
		t.Fatalf("FormatInstant fractional = %q", got)
	}
	if got := events.FormatInstant(time.Date(2026, 1, 1, 0, 0, 0, 123456000, time.UTC)); got != "2026-01-01T00:00:00.123456Z" {
		t.Fatalf("FormatInstant micros = %q", got)
	}
	if _, err := events.ParseInstant("bad-instant"); err == nil {
		t.Fatal("expected ParseInstant error")
	}

	// Validation errors & optional blanks.
	if err := events.RequireText("   ", "name"); err == nil {
		t.Fatal("expected blank RequireText error")
	}
	if err := events.RequireUUID("", "id"); err == nil {
		t.Fatal("expected blank RequireUUID error")
	}
	if err := events.RequireUUID("not-a-uuid", "id"); err == nil {
		t.Fatal("expected RequireUUID error")
	}
	badUUID := "bad"
	if _, err := events.NormalizeUUIDIfPresent(&badUUID, "parentId"); err == nil {
		t.Fatal("expected NormalizeUUIDIfPresent error")
	}
	if err := events.RequireEnvironmentIfPresent(nil, "environment"); err != nil {
		t.Fatalf("nil env must be allowed: %v", err)
	}
	blank := "   "
	if s, err := events.NormalizeSubject(&blank, "onBehalfOf"); err != nil || s != nil {
		t.Fatalf("blank subject must normalize to nil: %v %v", s, err)
	}
	badEnv := "BAD!"
	if err := events.RequireEnvironmentIfPresent(&badEnv, "environment"); err == nil {
		t.Fatal("expected RequireEnvironmentIfPresent error")
	}
	if _, err := events.NormalizeEnvironment(&badEnv, "environment"); err == nil {
		t.Fatal("expected NormalizeEnvironment error")
	}
	if err := events.RequirePublisher("", "publisher"); err == nil {
		t.Fatal("expected blank RequirePublisher error")
	}
	if err := events.RequirePublisher(strings.Repeat("x", 300), "publisher"); err == nil {
		t.Fatal("expected too-long RequirePublisher error")
	}
	badTrace := "zz"
	if _, err := events.NormalizeTraceID(&badTrace, "originTraceId"); err == nil {
		t.Fatal("expected NormalizeTraceID error")
	}
	badSub := strings.Repeat("s", 300)
	if _, err := events.NormalizeSubject(&badSub, "onBehalfOf"); err == nil {
		t.Fatal("expected NormalizeSubject error")
	}

	// Self-parent rejected on Publish, missing occurredAt rejected.
	selfID := uuid.NewString()
	now := time.Now().UTC()
	if _, err := svc.Publish(ctx, events.PublishInput{ID: selfID, Name: "X", OccurredAt: &now, ParentID: &selfID, Publisher: "pub", Keep: "30d"}); err == nil {
		t.Fatal("expected self-parent 400")
	}
	if _, err := svc.Publish(ctx, events.PublishInput{ID: selfID, Name: "X", Publisher: "pub", Keep: "30d"}); err == nil {
		t.Fatal("expected missing occurredAt 400")
	}

	// ParseOrder / ParseCursor / ParseStoredCursor / ParseQuery edge cases.
	if _, err := events.ParseOrder("sideways"); err == nil {
		t.Fatal("expected ParseOrder error")
	}
	if _, err := events.ParseCursor("no-comma"); err == nil {
		t.Fatal("expected ParseCursor error")
	}
	if _, err := events.ParseCursor("bad-time,0"); err == nil {
		t.Fatal("expected ParseCursor bad time error")
	}
	if _, err := events.ParseCursor("2026-01-01T00:00:00Z,"); err == nil {
		t.Fatal("expected ParseCursor empty id error")
	}
	if _, err := events.ParseStoredCursor("bad-time,0"); err == nil {
		t.Fatal("expected ParseStoredCursor error for bad instant")
	}
	if _, err := events.ParseStoredCursor("2026-01-01T00:00:00Z,"); err == nil {
		t.Fatal("expected ParseStoredCursor error for empty id")
	}
	if c, err := events.ParseStoredCursor("00000000-0000-4000-8000-000000000001"); err != nil || c.Resolved {
		t.Fatalf("expected unresolved bare stored cursor, got %+v err=%v", c, err)
	}
	if c, err := events.ParseStoredCursor("2026-01-01T00:00:00Z,00000000-0000-4000-8000-000000000001"); err != nil || !c.Resolved {
		t.Fatalf("expected resolved stored cursor, got %+v err=%v", c, err)
	}
	for _, bad := range []struct {
		name, since, q, cursor, limit, order, env string
		attrs                                     []string
	}{
		{"bad since", "nope", "", "", "", "", "", nil},
		{"bad order", "", "", "", "", "nope", "", nil},
		{"bad env", "", "", "", "", "", "BAD!", nil},
		{"bad limit nan", "", "", "", "abc", "", "", nil},
		{"bad limit zero", "", "", "", "0", "", "", nil},
		{"bad attr no eq", "", "", "", "", "", "", []string{"noequals"}},
		{"bad attr empty key", "", "", "", "", "", "", []string{"=val"}},
		{"too many attrs", "", "", "", "", "", "", []string{"a=1", "b=2", "c=3", "d=4", "e=5", "f=6", "g=7", "h=8", "i=9"}},
	} {
		if _, err := events.ParseQuery("", bad.since, bad.q, bad.cursor, bad.limit, bad.attrs, bad.order, bad.env); err == nil {
			t.Errorf("ParseQuery(%s) expected error", bad.name)
		}
	}
	// Limit > 500 clamps to 500.
	clamped, err := events.ParseQuery("A,B", "2026-01-01T00:00:00Z", "needle", "", "9999", []string{"k=v"}, "desc", "dev")
	if err != nil || clamped.Limit != events.MaxLimit || clamped.AttrFilters[0].Value() != "v" {
		t.Fatalf("unexpected clamped query: %+v err=%v", clamped, err)
	}

	// Create parent + child, test ListChildrenOf, Names, Get, Delete (200 & 404), and search/env filters.
	parent, err := svc.Create(ctx, events.CreateInput{
		Name: "ParentEv", Environment: strPtr("dev"), Payload: strPtr(`{"k":"needle"}`), Description: strPtr("parent desc"), Publisher: "pub", Keep: "30d",
	})
	if err != nil {
		t.Fatal(err)
	}
	child, err := svc.Create(ctx, events.CreateInput{
		Name: "ChildEv", Environment: strPtr("dev"), ParentID: &parent.ID, Payload: strPtr(`{"k":"v"}`), Publisher: "pub", Keep: "30d",
	})
	if err != nil {
		t.Fatal(err)
	}
	children, err := svc.ListChildrenOf(ctx, parent.ID)
	if err != nil || len(children) != 1 || children[0].ID != child.ID {
		t.Fatalf("ListChildrenOf = %+v err=%v", children, err)
	}
	names, err := svc.Names(ctx)
	if err != nil || len(names) != 2 || names[0] != "ChildEv" || names[1] != "ParentEv" {
		t.Fatalf("Names = %v err=%v", names, err)
	}
	if got, err := svc.Get(ctx, parent.ID); err != nil || got.ID != parent.ID {
		t.Fatalf("Get = %+v err=%v", got, err)
	}
	if _, err := svc.Get(ctx, uuid.NewString()); err == nil {
		t.Fatal("expected Get NotFound")
	}
	// Search by q + environment.
	sq, err := events.ParseQuery("", "", "needle", "", "10", nil, "desc", "dev")
	if err != nil {
		t.Fatal(err)
	}
	sp, err := svc.List(ctx, sq)
	if err != nil || len(sp.Events) != 1 || sp.Events[0].ID != parent.ID {
		t.Fatalf("search list = %+v err=%v", sp.Events, err)
	}
	// Delete existing -> ok; delete again -> NotFound.
	if err := svc.Delete(ctx, child.ID); err != nil {
		t.Fatalf("Delete existing failed: %v", err)
	}
	if err := svc.Delete(ctx, child.ID); err == nil {
		t.Fatal("expected Delete NotFound on second call")
	}
}

func TestKeepIsStoredShownAndNotComparedOnReplay(t *testing.T) {
	pool := testkit.Database(t)
	svc := events.NewService(events.Options{Pool: pool})
	ctx := context.Background()
	when := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	for keep, stored := range map[string]string{"8d": "8", "10d": "10", "36500d": "36500", "forever": "null"} {
		put := events.PublishInput{ID: uuid.NewString(), Name: "X", OccurredAt: &when, Publisher: "p", Keep: keep}
		res, err := svc.Publish(ctx, put)
		if err != nil || res.Outcome != events.OutcomeCreated {
			t.Fatalf("publish with keep %s: %+v, %v", keep, res, err)
		}
		posted, err := svc.Create(ctx, events.CreateInput{Name: "X", Publisher: "p", Keep: keep})
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range []events.Event{res.Event, posted} {
			var days string
			var declared bool
			if err := pool.QueryRow(ctx, "select coalesce(keep_days::text, 'null'), keep_declared from event where id = $1", ev.ID).Scan(&days, &declared); err != nil {
				t.Fatal(err)
			}
			if days != stored || !declared {
				t.Errorf("keep %s is stored with %s days, declared %v", keep, days, declared)
			}
			if got := deref(ev.ToDTO().Keep); got != keep {
				t.Errorf("keep %s is shown as %v", keep, got)
			}
		}

		// A replay with another keep is the same event and changes nothing.
		replay := func(want any) {
			t.Helper()
			for _, other := range []string{"99d", "forever"} {
				put.Keep = other
				res, err := svc.Publish(ctx, put)
				if err != nil || res.Outcome != events.OutcomeReplayed || deref(res.Event.Keep()) != want {
					t.Errorf("replay of keep %s with %s: %+v, %v", keep, other, res, err)
				}
			}
		}
		replay(keep)
		// Nor does a declared one of an event stored without.
		testkit.Undeclare(t, pool, put.ID, 30)
		replay(nil)
	}
}

func deref(s *string) any {
	if s == nil {
		return nil
	}
	return *s
}

func TestKeepIsRefused(t *testing.T) {
	for value, says := range map[string]string{
		"":   `keep is required: "forever", or whole days from 8d such as "10d"`,
		"7d": "at least 8d", "1d": "at least 8d",
		"36501d": "at most 36500d", "2147483648d": "at most 36500d", "99999999999999999999d": "at most 36500d",
		"0d": "whole days", "08d": "whole days", "10": "whole days", "-10d": "whole days",
		"240h": "whole days", "10.5d": "whole days", " 10d": "whole days", "10d\n": "whole days", "Forever": "whole days", " ": "whole days",
	} {
		_, err := events.ParseKeep(value, "keep")
		var dom *events.Error
		if !errors.As(err, &dom) || dom.Status != http.StatusBadRequest || !strings.Contains(dom.Message, says) {
			t.Errorf("ParseKeep(%q) = %v, want a 400 that says %q", value, err, says)
		}
	}
}

func TestManualDeletePreservesStoredCursorPosition(t *testing.T) {
	pool := testkit.Database(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Microsecond)
	svc := events.NewService(events.Options{Pool: pool, Now: func() time.Time { return now }})

	publish := func(name string) events.Event {
		t.Helper()
		res, err := svc.Publish(ctx, events.PublishInput{
			ID:         uuid.Must(uuid.NewV7()).String(),
			Name:       name,
			OccurredAt: &now,
			Publisher:  "pub",
			Keep:       "30d",
		})
		if err != nil {
			t.Fatalf("publish %s: %v", name, err)
		}
		return res.Event
	}

	_ = publish("E1")
	e2 := publish("E2")
	e3 := publish("E3")

	if err := svc.Delete(ctx, e2.ID); err != nil {
		t.Fatalf("Delete(e2): %v", err)
	}

	// Get(e2) and second Delete(e2) return 404 NotFound.
	if _, err := svc.Get(ctx, e2.ID); err == nil {
		t.Fatal("Get(e2) succeeded after delete, want 404")
	} else {
		var dom *events.Error
		if !errors.As(err, &dom) || dom.Status != http.StatusNotFound {
			t.Fatalf("Get(e2) err = %v, want 404", err)
		}
	}
	if err := svc.Delete(ctx, e2.ID); err == nil {
		t.Fatal("second Delete(e2) succeeded, want 404")
	} else {
		var dom *events.Error
		if !errors.As(err, &dom) || dom.Status != http.StatusNotFound {
			t.Fatalf("second Delete(e2) err = %v, want 404", err)
		}
	}

	// Stored-order list with cursor=e2.ID resumes cleanly at e2.CreatedAt and returns [e3].
	q, err := events.ParseQuery("", "", "", e2.ID, "10", nil, "stored", "")
	if err != nil {
		t.Fatalf("ParseQuery: %v", err)
	}
	page, err := svc.List(ctx, q)
	if err != nil {
		t.Fatalf("List(cursor=e2.ID): %v", err)
	}
	if len(page.Events) != 1 || page.Events[0].ID != e3.ID {
		t.Fatalf("List(cursor=e2.ID) events = %+v, want [%s]", page.Events, e3.ID)
	}
	if !page.After.Equal(e2.CreatedAt) {
		t.Fatalf("page.After = %v, want %v", page.After, e2.CreatedAt)
	}

	// Unknown recent UUIDv7 cursor still returns 400 Bad Request.
	unknownID := uuid.Must(uuid.NewV7()).String()
	uq, err := events.ParseQuery("", "", "", unknownID, "10", nil, "stored", "")
	if err != nil {
		t.Fatalf("ParseQuery(unknown): %v", err)
	}
	if _, err := svc.List(ctx, uq); err == nil {
		t.Fatal("List(unknown recent cursor) succeeded, want 400")
	} else {
		var dom *events.Error
		if !errors.As(err, &dom) || dom.Status != http.StatusBadRequest {
			t.Fatalf("List(unknown recent cursor) err = %v, want 400", err)
		}
	}
}
