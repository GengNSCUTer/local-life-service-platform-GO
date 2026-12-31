package main

import (
	"cmp"
	"slices"
	"sort"
	"sync"
	"time"
)

// Fixed during the entire load, including control when there are no special
// messages. Each reader has independent phased slots even under slow responses.
type pollPlan struct {
	User          int    `json:"receiverId"`
	Interval      int64  `json:"intervalNs"`
	Phase         int64  `json:"phaseNs"`
	Start         int64  `json:"startNs"`
	End           int64  `json:"endNs"`
	Planned       int    `json:"planned"`
	Sent          int    `json:"sent"`
	Missed        int    `json:"missed"`
	Errors        int    `json:"errors"`
	TailSent      int    `json:"tailSent"`
	TailMissed    int    `json:"tailMissed"`
	TailErrors    int    `json:"tailErrors"`
	Late          int    `json:"late"`
	Saturated     int    `json:"saturated"`
	TailLate      int    `json:"tailLate"`
	TailSaturated int    `json:"tailSaturated"`
	LastError     string `json:"lastError,omitempty"`
}

func (c config) polling(start time.Time) []pollPlan {
	var plans []pollPlan
	add := func(user, rate, phaseMS int) {
		plans = append(plans, pollPlan{User: user, Interval: int64(time.Second) / int64(rate), Phase: int64(phaseMS) * int64(time.Millisecond),
			Start: start.UnixNano(), End: start.Add(time.Duration(c.Seconds) * time.Second).UnixNano(), Planned: c.Seconds * rate})
	}
	for i := 0; i < readers; i++ {
		add(firstReader+i, 25, 20*i)
	}
	for i, u := range c.subscribers() {
		add(u, 5, 10+60*i)
	}
	return plans
}

type observation struct {
	Record
	User         int    `json:"observedReceiverId"`
	Message      int    `json:"messageId"`
	FirstVisible int64  `json:"firstVisibleNs"`
	LastMiss     int64  `json:"lastMissNs"`
	Polls        int    `json:"polls"`
	Missed       int    `json:"missed"`
	Interval     int64  `json:"intervalNs"`
	WindowStart  int64  `json:"windowStartNs"`
	WindowEnd    int64  `json:"windowEndNs"`
	FullPages    int    `json:"fullPages"`
	Errors       int    `json:"errors"`
	LastError    string `json:"lastError,omitempty"`
	Timeout      bool   `json:"timeout"`
}

// A valid page retains only the numeric identities needed to replay the
// observation. Never serialize HTTP payloads, headers or transport errors.
type pollItem struct {
	Target  int `json:"targetId"`
	Message int `json:"messageId"`
}

type pollSample struct {
	User      int        `json:"receiverId"`
	Scheduled int64      `json:"scheduledNs"`
	Dispatch  int64      `json:"dispatchNs"`
	Completed int64      `json:"completedNs"`
	Status    string     `json:"status"`
	Items     []pollItem `json:"items"`
}

type pollStream struct {
	plan    *pollPlan
	targets map[int]event
	mu      sync.Mutex
	samples []pollSample
	lastHit map[int]int64
	skipped []int64
}

func newPollStream(p *pollPlan, records []Record) *pollStream {
	s := &pollStream{plan: p, targets: make(map[int]event), lastHit: make(map[int]int64), samples: make([]pollSample, 0, p.Planned)}
	for _, r := range records {
		if r.Receiver == p.User || r.Type == "special_post" && p.User >= firstFollower {
			s.targets[r.Target] = r.event
		}
	}
	return s
}

func (s *pollStream) pageItems(p page) ([]pollItem, bool) {
	if p.List == nil || len(p.List) > 20 {
		return nil, false
	}
	items := make([]pollItem, 0, len(p.List))
	for _, row := range p.List {
		e, ok := s.targets[row.TargetID]
		if !ok || row.ReceiverID != s.plan.User || row.ID <= 0 || row.SenderID != e.Sender || row.Type != e.Type {
			return nil, false
		}
		for _, old := range items {
			if old.Target == row.TargetID || old.Message == row.ID {
				return nil, false
			}
		}
		items = append(items, pollItem{Target: row.TargetID, Message: row.ID})
	}
	return items, true
}

func (s *pollStream) record(r pollSample) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.samples = append(s.samples, r)
	for _, item := range r.Items {
		s.lastHit[item.Target] = max(s.lastHit[item.Target], r.Completed)
	}
}

// Only called after all SQL workers finish. Last hits suffice for deciding
// when to stop issuing tail slots. In-flight responses are still drained.
func (s *pollStream) settled(records []Record, now int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range records {
		r := &records[i]
		if _, ok := s.targets[r.Target]; ok && r.Committed > 0 &&
			s.lastHit[r.Target] < r.Committed && now <= r.Insert+int64(visibilityTimeout) {
			return false
		}
	}
	return true
}

func (s *pollStream) request(g *gateway, r pollSample) {
	now := time.Now().UnixNano()
	// A queued goroutine can miss its slot even after acquiring capacity.
	if now >= r.Scheduled+s.plan.Interval {
		r.Status, r.Completed = "late", now
		s.record(r)
		return
	}
	var response page
	r.Dispatch = now
	err := g.request(r.User, "/messages", nil, &response)
	r.Completed = time.Now().UnixNano()
	r.Status = "error"
	if err == nil {
		if items, ok := s.pageItems(response); ok {
			r.Status, r.Items = "ok", items
		}
	}
	s.record(r)
}

func (s *pollStream) run(g *gateway, capacity chan struct{}, inserted <-chan struct{}, records []Record) {
	p := s.plan
	var requests sync.WaitGroup
	for due := p.Start + p.Phase; ; due += p.Interval {
		time.Sleep(time.Until(time.Unix(0, due)))
		now := time.Now().UnixNano()
		if due >= p.End {
			select {
			case <-inserted:
				if s.settled(records, now) {
					requests.Wait()
					return
				}
			default:
			}
		}
		r := pollSample{User: p.User, Scheduled: due, Items: []pollItem{}}
		if now >= due+p.Interval {
			r.Status, r.Completed = "late", now
			s.record(r)
			continue
		}
		select {
		case capacity <- struct{}{}:
			requests.Go(func() {
				defer func() { <-capacity }()
				s.request(g, r)
			})
		default:
			r.Status, r.Completed = "saturated", now
			s.record(r)
		}
	}
}

// Replay in actual response order after all inserts and requests finish.
// Dispatch order and goroutine wakeup order can both disagree with completion.
func (s *pollStream) finalize() {
	slices.SortFunc(s.samples, func(a, b pollSample) int {
		if c := cmp.Compare(a.Completed, b.Completed); c != 0 {
			return c
		}
		return cmp.Compare(a.Scheduled, b.Scheduled)
	})
	p := s.plan
	for _, r := range s.samples {
		sent, missed, failed, late, saturated := &p.Sent, &p.Missed, &p.Errors, &p.Late, &p.Saturated
		if r.Scheduled >= p.End {
			sent, missed, failed, late, saturated = &p.TailSent, &p.TailMissed, &p.TailErrors, &p.TailLate, &p.TailSaturated
		}
		if r.Dispatch == 0 {
			*missed++
			s.skipped = append(s.skipped, r.Scheduled)
			if r.Status == "late" {
				*late++
			} else {
				*saturated++
			}
			continue
		}
		*sent++
		if r.Status != "ok" {
			*failed++
			p.LastError = r.Status
		}
	}
	slices.Sort(s.skipped)
}

func (s *pollStream) observe(r Record) observation {
	deadline := r.Insert + int64(visibilityTimeout)
	o := observation{Record: r, User: s.plan.User, Interval: s.plan.Interval, WindowStart: r.Committed, WindowEnd: deadline, Timeout: true}
	first := sort.Search(len(s.samples), func(i int) bool { return s.samples[i].Completed >= o.WindowStart })
	for _, sample := range s.samples[first:] {
		if sample.Completed > deadline {
			break
		}
		if sample.Dispatch == 0 {
			continue
		}
		o.Polls++
		if sample.Status != "ok" {
			o.Errors++
			o.LastError = sample.Status
			continue
		}
		if len(sample.Items) == 20 {
			o.FullPages++
		}
		for _, item := range sample.Items {
			if item.Target == r.Target {
				o.Message, o.FirstVisible, o.WindowEnd, o.Timeout = item.Message, sample.Completed, sample.Completed, false
				break
			}
		}
		if !o.Timeout {
			break
		}
		o.LastMiss = sample.Completed
	}
	for _, due := range s.skipped {
		if due > o.WindowEnd {
			break
		}
		if due >= o.WindowStart {
			o.Missed++
		}
	}
	return o
}
