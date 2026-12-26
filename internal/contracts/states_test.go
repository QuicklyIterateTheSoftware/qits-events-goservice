package contracts_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"qits.wohlben.eu/qits-events-goservice/internal/events"
	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
)

const (
	theProjectID        = "00000000-0000-4000-8000-000000000001"
	cursorBeforeState   = "2100-01-01T00:00:00Z,00000000-0000-0000-0000-000000000000"
	publishedPublisher  = "eu.wohlben.qits:qits-deployments-service"
	publishedPayload    = `{"application":"qits-eventstream-pact"}`
	seededSender        = "qits-ci"
	sha1Hex             = "0123456789abcdef0123456789abcdef01234567"
	sha2Hex             = "89abcdef0123456789abcdef0123456789abcdef"
	seededKeep          = "forever"
	catchUpPage         = 200
)

var futureBase = time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)

type states struct {
	t   testing.TB
	env *testkit.Env
}

func (s *states) reset() {
	s.env.EmptyLog(s.t)
}

func strPtr(v string) *string { return &v }

func (s *states) create(name string, occurredAt time.Time, payload, desc, parentID, envName *string) events.Event {
	s.t.Helper()
	ev, err := s.env.Service.Create(context.Background(), events.CreateInput{
		Name:        name,
		OccurredAt:  &occurredAt,
		Payload:     payload,
		Description: desc,
		ParentID:    parentID,
		Environment: envName,
		Publisher:   publisherOf(name),
		Sender:      seededSender,
		Keep:        seededKeep,
	})
	if err != nil {
		s.t.Fatalf("seed %s: %v", name, err)
	}
	return ev
}

func publisherOf(name string) string {
	switch name {
	case "SoftwareRelease", "BuildStatusChanged", "BuildSuccessful":
		return "eu.wohlben.qits:qits-ci-service"
	case "SCMPublishCommit":
		return "eu.wohlben.qits:qits-githost-service"
	case "DeploymentActive":
		return "eu.wohlben.qits:qits-deployments-service"
	default:
		return "eu.wohlben.qits:qits-projects-service"
	}
}

func softwareReleasePayload(version string) string {
	return fmt.Sprintf(`{"packageName":"qits/qits-ci","packageType":"docker","repository":"qits-ci-service","version":"%s"}`, version)
}

func deploymentActivePayload(version string) string {
	return fmt.Sprintf(`{"applicationName":"qits-ci","browserHost":"ci.qits.example","endpoints":[{"path":"/ci","upstreamHost":"dev-qits-ci","upstreamPort":8080}],"environmentName":"dev","navigation":[{"label":"CI","position":10,"slot":"main","subpath":"/"}],"version":"%s"}`, version)
}

func scmReleasePayload(projectID, repo, version, sha string) string {
	if projectID == "" {
		return fmt.Sprintf(`{"branch":"main","commitSha":"%s","repository":"%s","repositoryName":"%s","version":"%s"}`, sha, repo, repo, version)
	}
	return fmt.Sprintf(`{"branch":"main","commitSha":"%s","projectId":"%s","repository":"%s","repositoryName":"%s","version":"%s"}`, sha, projectID, repo, repo, version)
}

func releaseRequestStateChangedPayload(projectID, rrID, qualifiedID, repoID, repoName, prev, state, version, sha string) string {
	return fmt.Sprintf(`{"backingBranch":"release/%s","branches":["main"],"changedAt":"2026-01-01T00:00:00Z","mergedSha":"%s","previousState":"%s","projectId":"%s","releaseRequestId":"%s","releaseRequestQualifiedId":"%s","repoId":"%s","repoName":"%s","state":"%s","version":"%s"}`,
		qualifiedID, sha, prev, projectID, rrID, qualifiedID, repoID, repoName, state, version)
}

func buildStatusChangedPayload(phase, prev, status string) string {
	return fmt.Sprintf(`{"branch":"main","commitSha":"%s","phase":"%s","previousStatus":"%s","projectId":"%s","repoId":"00000000-0000-4000-8000-0000000000b1","repoName":"qits-ci-service","runId":"00000000-0000-4000-8000-0000000000c1","status":"%s"}`,
		sha1Hex, phase, prev, theProjectID, status)
}

type stateSetup struct {
	params map[string]any
	tokens []string
}

func paramsOnly(p map[string]any) stateSetup {
	return stateSetup{params: p}
}

func (s *states) handlers() map[string]func() stateSetup {
	dev := strPtr("dev")
	return map[string]func() stateSetup{
		"a few recent events": func() stateSetup {
			ticket := s.create("TicketReported", futureBase.Add(time.Second), strPtr(`{"ticket":"qits-1"}`), strPtr("Ticket qits-1 was reported"), nil, nil)
			request := s.create("ReleaseRequestChanged", futureBase.Add(2*time.Second), strPtr(`{"state":"PENDING"}`), strPtr("A release request is waiting for its checks"), &ticket.ID, nil)
			deployment := s.create("DeploymentActive", futureBase.Add(3*time.Second), strPtr(`{"application":"qits-projects"}`), strPtr("qits-projects is deployed"), nil, nil)
			return paramsOnly(map[string]any{
				"deploymentEventId": deployment.ID,
				"requestEventId":    request.ID,
				"ticketEventId":     ticket.ID,
			})
		},
		"no events": func() stateSetup {
			return paramsOnly(map[string]any{})
		},
		"the newest event": func() stateSetup {
			first := s.create("SoftwareRelease", futureBase.Add(time.Second), strPtr(softwareReleasePayload("2026.101.100000")), nil, nil, dev)
			second := s.create("DeploymentActive", futureBase.Add(2*time.Second), strPtr(deploymentActivePayload("2026.101.100000")), nil, nil, dev)
			return paramsOnly(map[string]any{"firstEventId": first.ID, "secondEventId": second.ID})
		},
		"one SoftwareRelease event": func() stateSetup {
			ev := s.create("SoftwareRelease", futureBase.Add(time.Second), strPtr(softwareReleasePayload("2026.101.100000")), nil, nil, dev)
			return paramsOnly(map[string]any{"eventId": ev.ID})
		},
		"one DeploymentActive event": func() stateSetup {
			ev := s.create("DeploymentActive", futureBase.Add(time.Second), strPtr(deploymentActivePayload("2026.101.100000")), nil, nil, dev)
			return paramsOnly(map[string]any{"eventId": ev.ID})
		},
		"one SCMRelease event": func() stateSetup {
			ev := s.create("SCMRelease", futureBase.Add(time.Second), strPtr(scmReleasePayload("", "qits-ci-service", "2026.101.100000", sha1Hex)), nil, nil, dev)
			return paramsOnly(map[string]any{"eventId": ev.ID})
		},
		"events to catch up on": func() stateSetup {
			return paramsOnly(s.eventsToCatchUpOn())
		},
		"events to catch up on, fifty at a time": func() stateSetup {
			p := s.eventsToCatchUpOn()
			p["cursor"] = cursorBeforeState
			return paramsOnly(p)
		},
		"events in a window to page back through": func() stateSetup {
			p := s.eventsToCatchUpOn()
			until := futureBase.Add(10 * time.Second)
			p["since"] = events.FormatInstant(futureBase)
			p["until"] = events.FormatInstant(until)
			p["limit"] = "2"
			p["cursor"] = events.FormatInstant(until.Add(time.Microsecond)) + ",0"
			return paramsOnly(p)
		},
		"SoftwareRelease events to catch up on": func() stateSetup {
			first := s.create("SoftwareRelease", futureBase.Add(time.Second), strPtr(softwareReleasePayload("2026.101.100000")), nil, nil, dev)
			second := s.create("SoftwareRelease", futureBase.Add(2*time.Second), strPtr(softwareReleasePayload("2026.102.100000")), nil, nil, dev)
			return paramsOnly(map[string]any{"firstEventId": first.ID, "secondEventId": second.ID})
		},
		"DeploymentActive events to catch up on": func() stateSetup {
			first := s.create("DeploymentActive", futureBase.Add(time.Second), strPtr(deploymentActivePayload("2026.101.100000")), nil, nil, dev)
			second := s.create("DeploymentActive", futureBase.Add(2*time.Second), strPtr(deploymentActivePayload("2026.102.100000")), nil, nil, dev)
			return paramsOnly(map[string]any{"firstEventId": first.ID, "secondEventId": second.ID})
		},
		"SCMRelease events to catch up on": func() stateSetup {
			first := s.create("SCMRelease", futureBase.Add(time.Second), strPtr(scmReleasePayload("", "qits-ci-service", "2026.101.100000", sha1Hex)), nil, nil, dev)
			second := s.create("SCMRelease", futureBase.Add(2*time.Second), strPtr(scmReleasePayload("", "qits-ci-service", "2026.102.100000", sha2Hex)), nil, nil, dev)
			return paramsOnly(map[string]any{"firstEventId": first.ID, "secondEventId": second.ID})
		},
		"project lifecycle events": func() stateSetup {
			projectID := uuid.NewString()
			deletedProjectID := uuid.NewString()
			c := s.create("ProjectCreated", futureBase.Add(time.Second), strPtr(fmt.Sprintf(`{"createdAt":"2026-01-01T00:00:00Z","projectId":"%s","projectName":"Demo","slug":"demo","supportsEnvironments":false}`, projectID)), nil, nil, dev)
			ch := s.create("ProjectChanged", futureBase.Add(2*time.Second), strPtr(fmt.Sprintf(`{"changedAt":"2026-01-01T00:00:00Z","projectId":"%s","projectName":"Demo","slug":"demo","supportsEnvironments":true}`, projectID)), nil, nil, dev)
			d := s.create("ProjectDeleted", futureBase.Add(3*time.Second), strPtr(fmt.Sprintf(`{"deletedAt":"2026-01-01T00:00:00Z","projectId":"%s","slug":"old"}`, deletedProjectID)), nil, nil, dev)
			return paramsOnly(map[string]any{
				"changedEventId":   ch.ID,
				"createdEventId":   c.ID,
				"deletedEventId":   d.ID,
				"deletedProjectId": deletedProjectID,
				"projectId":        projectID,
			})
		},
		"more than a page of DeploymentActive events": func() stateSetup {
			for i := 1; i <= catchUpPage+1; i++ {
				s.create("DeploymentActive", futureBase.Add(time.Duration(i)*time.Second), strPtr(deploymentActivePayload(fmt.Sprintf("2026.101.%d", 100000+i))), nil, nil, dev)
			}
			return paramsOnly(map[string]any{})
		},
		"a repository with a release": func() stateSetup {
			projectID := uuid.NewString()
			older := s.create("SCMRelease", futureBase.Add(time.Second), strPtr(scmReleasePayload(projectID, "qits-ci-service", "2026.101.100000", sha1Hex)), nil, nil, dev)
			newest := s.create("SCMRelease", futureBase.Add(2*time.Second), strPtr(scmReleasePayload(projectID, "qits-ci-service", "2026.102.100000", sha2Hex)), nil, nil, dev)
			s.create("SCMRelease", futureBase.Add(3*time.Second), strPtr(scmReleasePayload(projectID, "qits-ci-frontend", "2026.103.100000", sha1Hex)), nil, nil, dev)
			return paramsOnly(map[string]any{
				"olderEventId":   older.ID,
				"projectId":      projectID,
				"releaseEventId": newest.ID,
				"repositoryName": "qits-ci-service",
			})
		},
		"a repository with a finalized release request": func() stateSetup {
			projectID := uuid.NewString()
			older := s.create("ReleaseRequestStateChanged", futureBase.Add(time.Second), strPtr(releaseRequestStateChangedPayload(projectID, "00000000-0000-4000-8000-0000000000a1", "qits-ci-service-rr-1", "00000000-0000-4000-8000-0000000000b1", "qits-ci-service", "RELEASED", "FINALIZED", "2026.101.100000", sha1Hex)), nil, nil, dev)
			finalized := s.create("ReleaseRequestStateChanged", futureBase.Add(2*time.Second), strPtr(releaseRequestStateChangedPayload(projectID, "00000000-0000-4000-8000-0000000000a2", "qits-ci-service-rr-2", "00000000-0000-4000-8000-0000000000b1", "qits-ci-service", "RELEASED", "FINALIZED", "2026.102.100000", sha2Hex)), nil, nil, dev)
			s.create("ReleaseRequestStateChanged", futureBase.Add(3*time.Second), strPtr(releaseRequestStateChangedPayload(projectID, "00000000-0000-4000-8000-0000000000a3", "qits-ci-service-rr-3", "00000000-0000-4000-8000-0000000000b1", "qits-ci-service", "READY", "RELEASED", "2026.103.100000", sha1Hex)), nil, nil, dev)
			s.create("ReleaseRequestStateChanged", futureBase.Add(4*time.Second), strPtr(releaseRequestStateChangedPayload(projectID, "00000000-0000-4000-8000-0000000000a4", "qits-ci-frontend-rr-1", "00000000-0000-4000-8000-0000000000b2", "qits-ci-frontend", "RELEASED", "FINALIZED", "2026.104.100000", sha2Hex)), nil, nil, dev)
			return paramsOnly(map[string]any{
				"olderEventId":   older.ID,
				"projectId":      projectID,
				"releaseEventId": finalized.ID,
				"repositoryName": "qits-ci-service",
			})
		},
		"no event with the given id": func() stateSetup {
			return paramsOnly(map[string]any{"eventId": uuid.NewString()})
		},
		"an event with the given id": func() stateSetup {
			eventID := uuid.NewString()
			when := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			if _, err := s.env.Service.Publish(context.Background(), events.PublishInput{
				ID:         eventID,
				Name:       "DeploymentActive",
				OccurredAt: &when,
				Payload:    strPtr(`{"application":"another-application"}`),
				Publisher:  publishedPublisher,
				Sender:     seededSender,
				Keep:       seededKeep,
			}); err != nil {
				s.t.Fatal(err)
			}
			// Stored before a keep was required (qits-5391): its keep is null.
			testkit.Undeclare(s.t, s.env.Pool, eventID, 0)
			return paramsOnly(map[string]any{"eventId": eventID})
		},
		"the same event published before": func() stateSetup {
			eventID := uuid.NewString()
			when := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			if _, err := s.env.Service.Publish(context.Background(), events.PublishInput{
				ID:         eventID,
				Name:       "DeploymentActive",
				OccurredAt: &when,
				Payload:    strPtr(publishedPayload),
				Publisher:  publishedPublisher,
				Sender:     seededSender,
				Keep:       seededKeep,
			}); err != nil {
				s.t.Fatal(err)
			}
			return paramsOnly(map[string]any{"eventId": eventID})
		},
		"events of two names": func() stateSetup {
			first, second := "GoldenMasterAlpha", "GoldenMasterBeta"
			s.create(first, futureBase.Add(time.Second), strPtr(`{"note":"alpha"}`), nil, nil, dev)
			s.create(second, futureBase.Add(2*time.Second), strPtr(`{"note":"beta"}`), nil, nil, dev)
			return paramsOnly(map[string]any{"firstName": first, "secondName": second})
		},
		"no event recorded by hand": func() stateSetup {
			return paramsOnly(map[string]any{})
		},
		"a project with recent events": func() stateSetup {
			return paramsOnly(s.aProjectWithRecentEvents())
		},
		"a project with recent events, filtered by name": func() stateSetup {
			return paramsOnly(s.aProjectWithRecentEvents())
		},
		"a project with no events": func() stateSetup {
			projectID := uuid.NewString()
			s.create("ReleaseRequestStateChanged", futureBase.Add(time.Second), strPtr(releaseRequestStateChangedPayload(uuid.NewString(), "00000000-0000-4000-8000-0000000000a2", "qits-other-service-rr-1", "00000000-0000-4000-8000-0000000000b2", "qits-other-service", "PENDING", "READY", "2026.105.100000", sha2Hex)), nil, nil, dev)
			token := strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
			return stateSetup{
				params: map[string]any{"projectId": projectID, "projectSlug": "project-" + token},
				tokens: []string{token},
			}
		},
		"a project with recent events, read by its slug": func() stateSetup {
			projectID := uuid.NewString()
			otherProjectID := uuid.NewString()
			token := strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
			slug := "project-" + token
			proj := s.create("ProjectChanged", futureBase.Add(time.Second), strPtr(fmt.Sprintf(`{"changedAt":"2026-01-01T00:00:00Z","projectId":"%s","projectName":"%s","slug":"%s","supportsEnvironments":false}`, projectID, slug, slug)), nil, nil, dev)
			build := s.create("BuildStatusChanged", futureBase.Add(2*time.Second), strPtr(fmt.Sprintf(`{"branch":"main","commitSha":"%s","phase":"VERIFY","previousStatus":"RUNNING","projectId":"%s","repoId":"00000000-0000-4000-8000-0000000000b1","repoName":"qits-ci-service","runId":"00000000-0000-4000-8000-0000000000c1","status":"SUCCEEDED"}`, sha1Hex, projectID)), nil, nil, dev)
			deploy := s.create("DeploymentActive", futureBase.Add(3*time.Second), strPtr(fmt.Sprintf(`{"applicationName":"qits-ci","commitSha":"%s","deploymentId":"00000000-0000-4000-8000-0000000000e1","environmentName":"dev","projectId":"%s","version":"2026.101.100000"}`, sha1Hex, slug)), nil, nil, dev)
			ticket := s.create("EntityTransitioned", futureBase.Add(4*time.Second), strPtr(fmt.Sprintf(`{"entities":[{"archetype":"TICKET","entityId":"00000000-0000-4000-8000-0000000000d1","number":42,"projectId":"%s","slug":"qits-42","status":"REFINED","statusBefore":"REPORTED","title":"Show a project's events"}],"transitionedAt":"2026-01-01T00:00:00Z"}`, slug)), nil, nil, dev)
			other := s.create("ReleaseRequestStateChanged", futureBase.Add(5*time.Second), strPtr(releaseRequestStateChangedPayload(otherProjectID, "00000000-0000-4000-8000-0000000000a2", "qits-other-service-rr-1", "00000000-0000-4000-8000-0000000000b2", "qits-other-service", "PENDING", "READY", "2026.105.100000", sha2Hex)), nil, nil, dev)
			return stateSetup{
				params: map[string]any{
					"buildEventId":          build.ID,
					"deployEventId":         deploy.ID,
					"otherProjectEventId":   other.ID,
					"otherProjectId":        otherProjectID,
					"projectChangedEventId": proj.ID,
					"projectId":             projectID,
					"projectSlug":           slug,
					"ticketEventId":         ticket.ID,
				},
				tokens: []string{token},
			}
		},
		"an event of a project with a cause and effects": func() stateSetup {
			cause, ev := s.seedAProjectEvent()
			return paramsOnly(map[string]any{
				"causeId":   cause.ID,
				"eventId":   ev.ID,
				"projectId": theProjectID,
			})
		},
		"the cause of a project event": func() stateSetup {
			cause, _ := s.seedAProjectEvent()
			return paramsOnly(map[string]any{
				"eventId":   cause.ID,
				"projectId": theProjectID,
			})
		},
		"an event of a project with no effects": func() stateSetup {
			ev := s.create("BuildStatusChanged", futureBase.Add(time.Second), strPtr(buildStatusChangedPayload("VERIFY", "RUNNING", "FAILED")), strPtr("qits-ci-service main: VERIFY failed"), nil, dev)
			return paramsOnly(map[string]any{
				"eventId":   ev.ID,
				"projectId": theProjectID,
			})
		},
	}
}

func (s *states) eventsToCatchUpOn() map[string]any {
	dev := strPtr("dev")
	release := s.create("SCMRelease", futureBase.Add(time.Second), strPtr(scmReleasePayload("", "qits-ci-service", "2026.101.100000", sha1Hex)), strPtr("qits-ci-service 2026.101.100000 is released"), nil, dev)
	software := s.create("SoftwareRelease", futureBase.Add(2*time.Second), strPtr(softwareReleasePayload("2026.101.100000")), strPtr("qits/qits-ci 2026.101.100000 is published"), &release.ID, dev)
	deployment := s.create("DeploymentActive", futureBase.Add(3*time.Second), strPtr(deploymentActivePayload("2026.101.100000")), strPtr("qits-ci is deployed"), &software.ID, dev)
	return map[string]any{
		"firstEventId":  release.ID,
		"secondEventId": software.ID,
		"thirdEventId":  deployment.ID,
	}
}

func (s *states) aProjectWithRecentEvents() map[string]any {
	dev := strPtr("dev")
	projectID := uuid.NewString()
	otherProjectID := uuid.NewString()
	rr := s.create("ReleaseRequestStateChanged", futureBase.Add(time.Second), strPtr(releaseRequestStateChangedPayload(projectID, "00000000-0000-4000-8000-0000000000a1", "qits-ci-service-rr-12", "00000000-0000-4000-8000-0000000000b1", "qits-ci-service", "PENDING", "READY", "2026.101.100000", sha1Hex)), nil, nil, dev)
	build := s.create("BuildStatusChanged", futureBase.Add(2*time.Second), strPtr(fmt.Sprintf(`{"branch":"main","commitSha":"%s","phase":"VERIFY","previousStatus":"RUNNING","projectId":"%s","repoId":"00000000-0000-4000-8000-0000000000b1","repoName":"qits-ci-service","runId":"00000000-0000-4000-8000-0000000000c1","status":"SUCCEEDED"}`, sha1Hex, projectID)), nil, nil, dev)
	ticket := s.create("EntityTransitioned", futureBase.Add(3*time.Second), strPtr(fmt.Sprintf(`{"entities":[{"archetype":"TICKET","entityId":"00000000-0000-4000-8000-0000000000d1","number":42,"projectId":"%s","slug":"qits-42","status":"REFINED","statusBefore":"REPORTED","title":"Show a project's events"}],"transitionedAt":"2026-01-01T00:00:00Z"}`, projectID)), nil, nil, dev)
	commit := s.create("SCMPublishCommit", futureBase.Add(4*time.Second), strPtr(fmt.Sprintf(`{"branch":"main","message":"feat(qits-42): show a project's events","parents":["%s"],"projectId":"%s","repoId":"00000000-0000-4000-8000-0000000000b1","repoName":"qits-ci-service","sha":"%s"}`, sha1Hex, projectID, sha2Hex)), nil, nil, dev)
	other := s.create("ReleaseRequestStateChanged", futureBase.Add(5*time.Second), strPtr(releaseRequestStateChangedPayload(otherProjectID, "00000000-0000-4000-8000-0000000000a2", "qits-other-service-rr-1", "00000000-0000-4000-8000-0000000000b2", "qits-other-service", "PENDING", "READY", "2026.105.100000", sha2Hex)), nil, nil, dev)
	return map[string]any{
		"buildEventId":          build.ID,
		"commitEventId":         commit.ID,
		"otherProjectEventId":   other.ID,
		"otherProjectId":        otherProjectID,
		"projectId":             projectID,
		"releaseRequestEventId": rr.ID,
		"ticketEventId":         ticket.ID,
	}
}

func (s *states) seedAProjectEvent() (events.Event, events.Event) {
	dev := strPtr("dev")
	cause := s.create("ReleaseRequestStateChanged", futureBase.Add(time.Second), strPtr(releaseRequestStateChangedPayload(theProjectID, "00000000-0000-4000-8000-0000000000a1", "qits-ci-service-rr-12", "00000000-0000-4000-8000-0000000000b1", "qits-ci-service", "PENDING", "READY", "2026.101.100000", sha1Hex)), strPtr("Release request qits-ci-service-rr-12 is ready"), nil, dev)
	ev := s.create("BuildStatusChanged", futureBase.Add(2*time.Second), strPtr(buildStatusChangedPayload("VERIFY", "RUNNING", "SUCCEEDED")), strPtr("qits-ci-service main: VERIFY succeeded"), &cause.ID, dev)
	s.create("BuildStatusChanged", futureBase.Add(3*time.Second), strPtr(buildStatusChangedPayload("PUBLISH", "PENDING", "RUNNING")), strPtr("qits-ci-service main: PUBLISH started"), &ev.ID, dev)
	s.create("BuildSuccessful", futureBase.Add(4*time.Second), strPtr(fmt.Sprintf(`{"branch":"main","commitSha":"%s","projectId":"%s","repoId":"00000000-0000-4000-8000-0000000000b1","repoName":"qits-ci-service","runId":"00000000-0000-4000-8000-0000000000c1","version":"2026.101.100000"}`, sha1Hex, theProjectID)), strPtr("qits-ci-service main built 2026.101.100000"), &ev.ID, dev)
	return cause, ev
}
