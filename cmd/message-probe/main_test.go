package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func scenario(group string) config {
	return config{Group: group, Followers: 100000, Rate: 4, Seconds: 900, SpecialEvery: 30, Port: 29840}
}

func TestSchedule(t *testing.T) {
	base := time.Unix(100, 0)
	control := scenario("control").schedule(base)
	if len(control) != 3600 {
		t.Fatalf("control records=%d", len(control))
	}
	for _, group := range []string{"same", "cross"} {
		c := scenario(group)
		records := c.schedule(base)
		if len(records) != 3630 {
			t.Fatalf("scheduled=%d", len(records))
		}
		var hash kafka.Hash
		seen := map[string]bool{}
		like := 0
		for i, r := range records {
			if r.Seq != i+1 || seen[r.ID] || r.Target != firstBlog+i || (i > 0 && records[i-1].Scheduled >= r.Scheduled) {
				t.Fatalf("invalid or repeated event %+v", r)
			}
			seen[r.ID] = true
			partition := 0
			if r.Type == "like" {
				ref := control[like]
				if r.Target != ref.Target || r.Scheduled != ref.Scheduled || r.Receiver != firstReader+like%readers ||
					r.Scheduled != base.Add(time.Duration(like)*250*time.Millisecond).UnixNano() {
					t.Fatal("ordinary cohort changed")
				}
				like++
			} else {
				if r.Type != "special_post" || r.Receiver != 0 || r.Sender != author || records[i-1].Type != "like" || records[i+1].Type != "like" {
					t.Fatalf("invalid interleave %+v", r)
				}
				if group == "cross" {
					partition = 1
				}
			}
			if hash.Balance(kafka.Message{Key: []byte(r.ID)}, 0, 1, 2) != partition || r.Partition != partition {
				t.Fatalf("invalid partition %+v", r)
			}
		}
		if like != len(control) {
			t.Fatal("incomplete ordinary plan")
		}
	}
}

func TestGuards(t *testing.T) {
	c := scenario("same")
	if err := c.validate(); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*config){
		func(s *config) { s.Group = "" }, func(s *config) { s.Followers = 12000 }, func(s *config) { s.Rate = 0 },
		func(s *config) { s.Port = 0 }, func(s *config) { s.SpecialEvery = 1 },
	} {
		bad := c
		mutate(&bad)
		if bad.validate() == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
	if !isStageDir("stage7-social-hot.Z1aaBc") || isStageDir("stage7-orders.Z1aaBc") {
		t.Fatal("invalid fixture guard")
	}
	t.Setenv("MYSQL_USER", "hmdp_stage7")
	t.Setenv("MYSQL_DATABASE", "hmdp_stage7")
	t.Setenv("MYSQL_PASSWORD", "unused")
	t.Setenv("MYSQL_ADDR", "example.org:29841")
	if _, err := c.open(); err == nil {
		t.Fatal("nonlocal address accepted")
	}
}

type fakeTransport func(*http.Request) (*http.Response, error)

func (f fakeTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestFirstVisible(t *testing.T) {
	g := localGateway(29840)
	if g.client.Transport.(*http.Transport).Proxy != nil || g.client.CheckRedirect(nil, nil) != http.ErrUseLastResponse {
		t.Fatal("gateway must stay on loopback")
	}
	calls := 0
	g.client.Transport = fakeTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "127.0.0.1:29840" || r.URL.Path != "/messages" {
			t.Fatal(r.URL)
		}
		calls++
		status := 200
		data := `{"success":true,"data":{"list":[{"id":2,"senderId":9,"receiverId":17,"targetId":13,"type":"like"}]}}`
		switch calls {
		case 1:
			status = 503
		case 2:
			data = `{"success":true,"data":{"list":[{"id":2,"senderId":9,"receiverId":17,"targetId":14,"type":"like"}]}}`
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewBufferString(data))}, nil
	})
	plan := pollPlan{User: 17, Interval: int64(time.Second), End: time.Now().Add(time.Minute).UnixNano()}
	r := Record{event: event{ID: "evt", Receiver: 17, Sender: 9, Target: 13, Type: "like"}, Insert: time.Now().UnixNano(), Committed: time.Now().UnixNano()}
	stream := newPollStream(&plan, []Record{r, {event: event{Receiver: 17, Sender: 9, Target: 14, Type: "like"}}})
	for range 3 {
		stream.request(g, pollSample{User: 17, Scheduled: time.Now().UnixNano(), Items: []pollItem{}})
	}
	stream.finalize()
	if plan.Sent != 3 || plan.Errors != 1 {
		t.Fatalf("invalid accounting %+v", plan)
	}
	o := stream.observe(r)
	if o.Polls != 3 || o.Errors != 1 || o.LastMiss <= o.Insert || o.FirstVisible <= o.LastMiss || o.Message != 2 {
		t.Fatalf("%+v", o)
	}
	raw, err := json.Marshal(o)
	if err != nil || !bytes.Contains(raw, []byte(`"eventId":"evt"`)) {
		t.Fatalf("%s %v", raw, err)
	}
}

func TestSummaryCannotPassMissingOrLateSamples(t *testing.T) {
	s := summary{Planned: 12, Committed: 12, Expected: 14, Observed: 14, LikeCount: 11, LikePlanned: 11, Feed: feedSample{Visible: 1}}
	if err := s.check(); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*summary){
		func(s *summary) { s.Observed-- }, func(s *summary) { s.PollErrors++ }, func(s *summary) { s.PollMissed++ }, func(s *summary) { s.Late++ },
		func(s *summary) { s.Timeouts++ }, func(s *summary) { s.Committed-- }, func(s *summary) { s.Feed.Visible = 0 },
	} {
		bad := s
		mutate(&bad)
		if bad.check() == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
}

func TestPollBudgetsAreIdentical(t *testing.T) {
	start := time.Unix(77, 0)
	base := scenario("control").polling(start)
	for _, group := range []string{"control", "same", "cross"} {
		plans := scenario(group).polling(start)
		total := 0
		slots := make(map[int64]bool)
		if len(plans) != 5 {
			t.Fatal(plans)
		}
		for i, p := range plans {
			if p != base[i] {
				t.Fatalf("different plan %s/%d", group, i)
			}
			for slot := p.Phase; slot < int64(time.Second); slot += p.Interval {
				if slots[slot] {
					t.Fatalf("overlap %d", slot)
				}
				slots[slot] = true
			}
			total += p.Planned
		}
		if total != 65*900 || len(slots) != 65 {
			t.Fatalf("budget=%d slots=%d", total, len(slots))
		}
	}
}

func TestPollBacklogUsesOnePageAndExpiresUnobserved(t *testing.T) {
	p := pollPlan{User: 7, Interval: 40, End: 1000}
	var records []Record
	var result page
	for i := 1; i <= 21; i++ {
		e := event{Type: "like", Sender: 1, Target: i, Receiver: 7}
		records = append(records, Record{event: e, Insert: 1, Committed: 2})
		if i > 1 {
			result.List = append(result.List, item{Type: "like", SenderID: 1, ReceiverID: 7, ID: i, TargetID: i})
		}
	}
	s := newPollStream(&p, records)
	items, ok := s.pageItems(result)
	if !ok {
		t.Fatal("rejected valid full page")
	}
	s.record(pollSample{Scheduled: 40, Completed: 90, Status: "late"})
	s.record(pollSample{Scheduled: 80, Dispatch: 80, Completed: 85, Status: "ok", Items: items})
	s.record(pollSample{Scheduled: 1001, Dispatch: 1001, Completed: 1002, Status: "ok", Items: items})
	s.record(pollSample{Scheduled: int64(visibilityTimeout), Dispatch: int64(visibilityTimeout), Completed: int64(visibilityTimeout) + 4, Status: "ok", Items: []pollItem{{Target: 1, Message: 1}}})
	s.finalize()
	if p.Sent != 1 || p.Missed != 1 || p.Late != 1 || p.TailSent != 2 {
		t.Fatal(p)
	}
	for _, r := range records[1:] {
		o := s.observe(r)
		if o.Timeout || o.Message != r.Target || o.FirstVisible != 85 || o.Missed != 1 || o.FullPages != 1 {
			t.Fatal(o)
		}
	}
	lost := s.observe(records[0])
	if !lost.Timeout || lost.FirstVisible != 0 || lost.FullPages != 2 || lost.LastMiss != 1002 || lost.Polls != 2 || lost.Missed != 1 {
		t.Fatalf("%+v", lost)
	}
}

func TestIdlePollStillCountsErrors(t *testing.T) {
	p := pollPlan{End: 1000}
	s := newPollStream(&p, nil)
	if _, ok := s.pageItems(page{}); ok {
		t.Fatal("missing list accepted")
	}
	if _, ok := s.pageItems(page{List: []item{}}); !ok {
		t.Fatal("empty list rejected")
	}
	s.record(pollSample{Scheduled: 1, Dispatch: 1, Completed: 2, Status: "error"})
	s.record(pollSample{Scheduled: 2, Dispatch: 2, Completed: 3, Status: "ok"})
	s.finalize()
	if p.Sent != 2 || p.Errors != 1 || p.LastError == "" {
		t.Fatalf("idle plan: %+v", p)
	}
}
