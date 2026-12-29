package events_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"qits.wohlben.eu/qits-events-goservice/internal/events"
	"qits.wohlben.eu/qits-events-goservice/internal/testkit"
)

// BenchmarkPublish is the time of one publish while others publish through two
// instances of the service (qits-5571):
//
//	go test ./internal/events -run '^$' -bench Publish -benchtime 4000x
//
// The test database does not wait for its disk. QITS_PGTEST_DSN names one that does.
func BenchmarkPublish(b *testing.B) {
	for _, writers := range []int{1, 2, 8, 32} {
		b.Run(fmt.Sprintf("writers=%d", writers), func(b *testing.B) {
			pool := testkit.Database(b)
			services := []*events.Service{
				events.NewService(events.Options{Pool: pool}),
				events.NewService(events.Options{Pool: testkit.SamePool(b, pool)}),
			}
			payload := fmt.Sprintf(`{"text":%q}`, make([]byte, 100))
			times := make([]time.Duration, b.N)
			next := make(chan int)
			var wg sync.WaitGroup
			for w := range writers {
				wg.Go(func() {
					for i := range next {
						start := time.Now()
						_, err := services[w%2].Publish(context.Background(), events.PublishInput{
							ID: uuid.NewString(), Name: "N", OccurredAt: &start, Payload: &payload,
							Publisher: "p", Sender: "s", Keep: "30d"})
						if err != nil {
							b.Error(err)
						}
						times[i] = time.Since(start)
					}
				})
			}
			b.ResetTimer()
			for i := range b.N {
				next <- i
			}
			close(next)
			wg.Wait()
			b.StopTimer()
			slices.Sort(times)
			b.ReportMetric(float64(times[b.N/2].Microseconds()), "p50-µs")
			b.ReportMetric(float64(times[b.N*99/100].Microseconds()), "p99-µs")
			b.ReportMetric(float64(times[b.N-1].Microseconds()), "max-µs")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "events/s")
		})
	}
}
