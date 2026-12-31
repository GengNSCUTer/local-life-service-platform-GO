package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestOpenPollScheduleAndResponseOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		p := pollPlan{User: 17, Start: start.UnixNano(), End: start.Add(120 * time.Millisecond).UnixNano(), Interval: int64(40 * time.Millisecond), Planned: 3}
		records := []Record{{event: event{Type: "like", Sender: 9, Receiver: 17, Target: 13}, Insert: p.Start, Committed: p.Start + 1}}
		s := newPollStream(&p, records)
		g := localGateway(29840)
		g.client.Transport = fakeTransport(func(req *http.Request) (*http.Response, error) {
			data := `{"success":true,"data":{"list":[{"id":2,"senderId":9,"receiverId":17,"targetId":13,"type":"like"}]}}`
			switch time.Since(start) {
			case 0:
				time.Sleep(600 * time.Millisecond)
			case 40 * time.Millisecond:
				time.Sleep(20 * time.Millisecond)
				data = `{"success":true,"data":{"list":[]}}`
			case 80 * time.Millisecond:
				time.Sleep(100 * time.Millisecond)
			case 120 * time.Millisecond:
				time.Sleep(10 * time.Millisecond)
			default:
				t.Errorf("unexpected dispatch %s", time.Since(start))
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(data))}, nil
		})
		done := make(chan struct{})
		close(done)
		capacity := make(chan struct{}, pollConcurrency)
		s.run(g, capacity, done, records)
		s.finalize()
		if p.Sent != 3 || p.Missed != 0 || p.TailSent != 1 || p.TailMissed != 0 || len(capacity) != 0 || time.Since(start) != 600*time.Millisecond {
			t.Fatalf("did not drain four independent requests: %+v %v", p, time.Since(start))
		}
		o := s.observe(records[0])
		if o.Timeout || o.Polls != 2 || o.FirstVisible != start.Add(130*time.Millisecond).UnixNano() || o.LastMiss != start.Add(60*time.Millisecond).UnixNano() || o.WindowEnd != o.FirstVisible {
			t.Fatalf("first visible must include the actual network wait: %+v", o)
		}
	})
}

func TestPollSkipsExpiredAndSaturatedSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now().Add(-80 * time.Millisecond)
		p := pollPlan{User: 17, Start: start.UnixNano(), End: start.Add(200 * time.Millisecond).UnixNano(), Interval: int64(40 * time.Millisecond), Planned: 5}
		s := newPollStream(&p, nil)
		g := localGateway(29840)
		g.client.Transport = fakeTransport(func(req *http.Request) (*http.Response, error) {
			time.Sleep(200 * time.Millisecond)
			return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader(""))}, nil
		})
		done := make(chan struct{})
		close(done)
		capacity := make(chan struct{}, 1)
		s.run(g, capacity, done, nil)
		s.finalize()
		if p.Sent != 1 || p.Errors != 1 || p.Late != 2 || p.Saturated != 2 || p.Missed != 4 || len(capacity) != 0 || len(s.samples) != 5 {
			t.Fatal(p, s.samples)
		}
		seen := map[int64]bool{}
		for _, r := range s.samples {
			if seen[r.Scheduled] || (r.Dispatch != 0) != (r.Status == "error") || r.Completed < r.Scheduled {
				t.Fatal(r)
			}
			seen[r.Scheduled] = true
		}
	})
}

func TestPollReplaySkipsPreCommitAndUsesCompletion(t *testing.T) {
	r := Record{event: event{Target: 13, Receiver: 17}, Insert: 1, Committed: 20}
	s := newPollStream(&pollPlan{User: 17, End: 500}, []Record{r})
	hit := []pollItem{{Target: 13, Message: 2}}
	s.record(pollSample{Scheduled: 70, Dispatch: 70, Completed: 100, Status: "ok", Items: hit})
	s.record(pollSample{Scheduled: 2, Dispatch: 2, Completed: 19, Status: "ok", Items: hit})
	s.record(pollSample{Scheduled: 30, Dispatch: 30, Completed: 40, Status: "ok", Items: hit})
	s.record(pollSample{Scheduled: 10, Dispatch: 10, Completed: 22, Status: "ok"})
	s.finalize()
	o := s.observe(r)
	if o.Polls != 2 || o.WindowStart != 20 || o.LastMiss != 22 || o.FirstVisible != 40 || o.Message != 2 {
		t.Fatal(o)
	}
}

func TestOpenInsertSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		records := scenario("control").schedule(start)[:3]
		dispatchInserts(records, func(r *Record) string {
			r.Insert = time.Now().UnixNano()
			r.CommitStart = r.Insert
			if r.Seq == 1 {
				time.Sleep(614 * time.Millisecond)
			}
			r.Committed = time.Now().UnixNano()
			return ""
		})
		for i, r := range records {
			if r.Error != "" || r.Seq != i+1 || r.Dispatch != r.Scheduled || r.Insert != r.Scheduled || r.Committed == 0 {
				t.Fatal(r)
			}
		}
		if records[2].Committed >= records[0].Committed || time.Since(start) != 614*time.Millisecond {
			t.Fatal(records)
		}
	})
}

func TestInsertSaturationAndExpiredSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		records := []Record{{Scheduled: now.Add(-251 * time.Millisecond).UnixNano()}}
		for i := range insertConcurrency + 1 {
			records = append(records, Record{Scheduled: now.Add(time.Duration(i) * time.Millisecond).UnixNano()})
		}
		dispatchInserts(records, func(r *Record) string { time.Sleep(time.Second); return "commit" })
		if records[0].Error != "late" || records[0].Dispatch != 0 || records[len(records)-1].Error != "saturated" || records[len(records)-1].Dispatch != 0 {
			t.Fatal(records)
		}
		for _, r := range records[1 : len(records)-1] {
			if r.Error != "commit" || r.Dispatch != r.Scheduled {
				t.Fatal(r)
			}
		}
	})
}

// An expired slot must roll back before Exec even if it started on time.
type slowBegin struct {
	driver.Conn
	driver.Tx
	rolledBack bool
}

func (d *slowBegin) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (*slowBegin) Driver() driver.Driver                          { return nil }
func (*slowBegin) Close() error                                   { return nil }
func (d *slowBegin) Begin() (driver.Tx, error)                    { time.Sleep(251 * time.Millisecond); return d, nil }
func (d *slowBegin) Rollback() error                              { d.rolledBack = true; return nil }

func TestSlowBeginPreservesInsertDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := new(slowBegin)
		db := sql.OpenDB(d)
		defer db.Close()
		records := []Record{{Scheduled: time.Now().UnixNano()}}
		dispatchInserts(records, func(r *Record) string { return r.insert(db) })
		r := records[0]
		if r.Error != "late" || r.Dispatch != r.Scheduled || r.Insert-r.Scheduled != int64(251*time.Millisecond) || r.CommitStart != 0 || r.Committed != 0 || !d.rolledBack {
			t.Fatalf("late Begin hidden: %+v", r)
		}
	})
}

func TestSlowPollResponsesDoNotReduceOfferedRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := scenario("control")
		c.Seconds = 4
		plans := c.polling(time.Now())
		g := localGateway(c.Port)
		if g.client.Transport.(*http.Transport).MaxConnsPerHost < pollConcurrency {
			t.Fatal("HTTP transport queues requests below poll capacity")
		}
		g.client.Transport = fakeTransport(func(req *http.Request) (*http.Response, error) {
			time.Sleep(2400 * time.Millisecond)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"success":true,"data":{"list":[]}}`))}, nil
		})
		capacity := make(chan struct{}, pollConcurrency)
		done := make(chan struct{})
		close(done)
		var workers sync.WaitGroup
		for i := range plans {
			s := newPollStream(&plans[i], nil)
			workers.Go(func() {
				s.run(g, capacity, done, nil)
				s.finalize()
				for _, sample := range s.samples {
					if sample.Dispatch != sample.Scheduled || sample.Completed-sample.Dispatch != int64(2400*time.Millisecond) {
						t.Errorf("unexpected slot %+v", sample)
					}
				}
			})
		}
		workers.Wait()
		total := 0
		for _, p := range plans {
			if p.Sent != p.Planned || p.Errors+p.Missed+p.TailSent+p.TailMissed != 0 {
				t.Fatal(p)
			}
			total += p.Sent
		}
		if total != 65*c.Seconds || len(capacity) != 0 {
			t.Fatalf("sent %d, outstanding %d", total, len(capacity))
		}
	})
}

func TestPollRejectsWrongOrDuplicateTargets(t *testing.T) {
	s := newPollStream(&pollPlan{User: 17}, []Record{{event: event{Receiver: 17, Sender: 9, Type: "like", Target: 13}}})
	row := item{ID: 2, ReceiverID: 17, SenderID: 9, Type: "like", TargetID: 13}
	for _, mutate := range []func(*item){
		func(i *item) { i.ReceiverID++ }, func(i *item) { i.SenderID++ }, func(i *item) { i.TargetID++ },
		func(i *item) { i.Type = "special_post" }, func(i *item) { i.ID = 0 },
	} {
		bad := row
		mutate(&bad)
		if _, ok := s.pageItems(page{List: []item{bad}}); ok {
			t.Fatal(bad)
		}
	}
	if _, ok := s.pageItems(page{List: []item{row, row}}); ok {
		t.Fatal("duplicate target accepted")
	}
}

func TestPollRequiresCompleteResponse(t *testing.T) {
	g := localGateway(29840)
	g.client.Transport = fakeTransport(func(req *http.Request) (*http.Response, error) {
		body := io.MultiReader(strings.NewReader(`{"success":true,"data":{"list":[]}}`), strings.NewReader("extra"))
		return &http.Response{StatusCode: 200, Body: io.NopCloser(body)}, nil
	})
	if err := g.request(17, "/messages", nil, &page{}); err == nil {
		t.Fatal("accepted incomplete or malformed response")
	}
}

func TestFeedDeadlineUsesResponseCompletion(t *testing.T) {
	for _, overrun := range []time.Duration{0, time.Nanosecond} {
		t.Run(overrun.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				g := localGateway(29840)
				g.client.Transport = fakeTransport(func(req *http.Request) (*http.Response, error) {
					data := `{"success":true,"data":{"list":[]}}`
					if req.Method == http.MethodPost {
						data = `{"success":true,"data":1}`
					} else if time.Since(start) == visibilityTimeout-pollInterval {
						time.Sleep(pollInterval + overrun)
						data = `{"success":true,"data":{"list":[{"id":1,"title":"Probe feed","userId":20003}]}}`
					}
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(data))}, nil
				})
				s := g.feed()
				if time.Since(start) != visibilityTimeout+overrun {
					t.Fatal("final response did not straddle the deadline")
				}
				if overrun == 0 {
					if s.Error != "" || s.Visible != s.Started+int64(visibilityTimeout) {
						t.Fatalf("on-time response rejected: %+v", s)
					}
				} else if s.Error == "" || s.Visible != 0 {
					t.Fatalf("late response accepted: %+v", s)
				}
			})
		})
	}
}
