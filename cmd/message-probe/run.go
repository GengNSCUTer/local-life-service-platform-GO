package main

import (
	"bufio"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

type Record struct {
	event
	Scheduled   int64  `json:"scheduledNs"`
	Dispatch    int64  `json:"dispatchNs"`
	Insert      int64  `json:"insertNs"`
	CommitStart int64  `json:"commitStartNs"`
	Committed   int64  `json:"committedNs"`
	Error       string `json:"error,omitempty"`
}

const (
	insertConcurrency = 8
	insertTolerance   = int64(250 * time.Millisecond)
)

func (r *Record) insert(db *sql.DB) string {
	tx, err := db.Begin()
	if err != nil {
		return "begin"
	}
	defer tx.Rollback()
	// due_at is a mutable relay lease. Keep both client-side commit bounds.
	r.Insert = time.Now().UnixNano()
	// The slot can expire during Begin. Preserve the actual pre-Exec time
	// even when rolling back without sending the INSERT.
	if r.Insert-r.Scheduled > insertTolerance {
		return "late"
	}
	_, err = tx.Exec(`INSERT INTO social_message_outbox (event_id,sender_id,receiver_id,target_id,type)
		VALUES (?,?,?,?,?)`, r.ID, r.Sender, r.Receiver, r.Target, r.Type)
	if err != nil {
		return "exec"
	}
	r.CommitStart = time.Now().UnixNano()
	if err = tx.Commit(); err != nil {
		return "commit"
	}
	r.Committed = time.Now().UnixNano()
	return ""
}

// Each goroutine owns one fixed record, so completion order never changes
// the event file's sequence. No retries or backfill of expired slots.
func dispatchInserts(records []Record, insert func(*Record) string) {
	capacity := make(chan struct{}, insertConcurrency)
	var workers sync.WaitGroup
	for i := range records {
		r := &records[i]
		time.Sleep(time.Until(time.Unix(0, r.Scheduled)))
		if time.Now().UnixNano()-r.Scheduled > insertTolerance {
			r.Error = "late"
			continue
		}
		select {
		case capacity <- struct{}{}:
			workers.Go(func() {
				defer func() { <-capacity }()
				now := time.Now().UnixNano()
				if now-r.Scheduled > insertTolerance {
					r.Error = "late"
					return
				}
				r.Dispatch = now
				r.Error = insert(r)
			})
		default:
			r.Error = "saturated"
		}
	}
	workers.Wait()
}

type summary struct {
	Start        int64      `json:"startNs"`
	Planned      int        `json:"planned"`
	Committed    int        `json:"committed"`
	InsertErrors int        `json:"insertErrors"`
	Late         int        `json:"lateOver250ms"`
	Expected     int        `json:"expectedObservations"`
	Observed     int        `json:"observations"`
	PollErrors   int        `json:"pollErrors"`
	PollMissed   int        `json:"pollMissed"`
	PollPlan     []pollPlan `json:"pollPlan"`
	Timeouts     int        `json:"timeouts"`
	LikePlanned  int        `json:"ordinaryPlanned"`
	LikeCount    int        `json:"ordinaryVisible"`
	LikeP99Ns    *int64     `json:"ordinaryVisibleP99Ns"`
	LikeP99      *float64   `json:"ordinaryVisibleP99Ms"`
	Feed         feedSample `json:"feed"`
}

func (s summary) check() error {
	for _, p := range s.PollPlan {
		if p.Planned != p.Sent+p.Missed || p.Sent == 0 || p.Missed != p.Late+p.Saturated ||
			p.TailMissed != p.TailLate+p.TailSaturated || p.Missed+p.TailMissed+p.Errors+p.TailErrors != 0 {
			return fmt.Errorf("incomplete poll accounting for %d", p.User)
		}
	}
	if s.Planned != s.Committed || s.InsertErrors != 0 || s.Late != 0 ||
		s.Expected != s.Observed || s.PollErrors != 0 || s.PollMissed != 0 || s.Timeouts != 0 || s.Feed.Visible == 0 || s.LikeCount != s.LikePlanned || s.LikeCount == 0 {
		return fmt.Errorf("probe incomplete: committed=%d/%d insertErrors=%d late=%d samples=%d/%d ordinary=%d/%d pollErrors=%d pollMissed=%d timeouts=%d feed=%q",
			s.Committed, s.Planned, s.InsertErrors, s.Late, s.Observed, s.Expected, s.LikeCount, s.LikePlanned, s.PollErrors, s.PollMissed, s.Timeouts, s.Feed.Error)
	}
	return nil
}

// A special event is scheduled halfway between two ordinary inserts. Actual
// broker ordering must be checked from partition/offset, not inferred here.
func (c config) schedule(start time.Time) []Record {
	var records []Record
	ordinary := 0
	for _, e := range c.active() {
		offset := time.Duration(ordinary) * time.Second / time.Duration(c.Rate)
		if e.Type == "special_post" {
			offset -= time.Second / time.Duration(2*c.Rate)
		} else {
			ordinary++
		}
		records = append(records, Record{event: e, Scheduled: start.Add(offset).UnixNano()})
	}
	return records
}

func (c config) run(db *sql.DB) error {
	if err := c.checkFixture(db); err != nil {
		return err
	}
	g := localGateway(c.Port)
	defer g.client.CloseIdleConnections()
	for _, u := range c.users() {
		var p page
		if err := g.request(u, "/messages", nil, &p); err != nil {
			return fmt.Errorf("session check user %d: %w", u, err)
		}
		if p.List == nil || len(p.List) != 0 {
			return fmt.Errorf("expected empty messages first page for user %d", u)
		}
	}

	events, err := c.output("events.jsonl")
	if err != nil {
		return err
	}
	defer events.Close()
	visible, err := c.output("visible.jsonl")
	if err != nil {
		return err
	}
	defer visible.Close()
	polls, err := c.output("polls.jsonl")
	if err != nil {
		return err
	}
	defer polls.Close()
	buffer := bufio.NewWriterSize(polls, 128<<10)
	sampled := json.NewEncoder(buffer)
	writer, observed := json.NewEncoder(events), json.NewEncoder(visible)
	start := time.Now().Add(time.Second)
	if c.startNS != 0 {
		start = time.Unix(0, c.startNS)
	}
	records := c.schedule(start)
	s := summary{Start: start.UnixNano(), Planned: len(records), LikePlanned: c.Seconds * c.Rate}
	if time.Until(start) > time.Minute || time.Until(start) < 0 {
		return errors.New("start-ns must be in the next minute after session checks")
	}

	// SQL and poll slots run independently. The Feed probe has a separate
	// transport and does not compete for the /messages connection budget.
	db.SetMaxOpenConns(insertConcurrency)
	db.SetMaxIdleConns(insertConcurrency)
	feedGateway := localGateway(c.Port)
	defer feedGateway.client.CloseIdleConnections()
	inserted := make(chan struct{})
	capacity := make(chan struct{}, pollConcurrency)
	s.PollPlan = c.polling(start)
	var streams []*pollStream
	var observers sync.WaitGroup
	for i := range s.PollPlan {
		stream := newPollStream(&s.PollPlan[i], records)
		streams = append(streams, stream)
		s.Expected += len(stream.targets)
		observers.Go(func() { stream.run(g, capacity, inserted, records) })
	}
	feed := make(chan feedSample, 1)
	go func() {
		time.Sleep(time.Until(start.Add(time.Second)))
		feed <- feedGateway.feed()
	}()
	dispatchInserts(records, func(r *Record) string { return r.insert(db) })
	close(inserted)
	observers.Wait()
	s.Feed = <-feed

	var pollErr, writeErr, visibleErr error
	for _, stream := range streams {
		stream.finalize()
		p := stream.plan
		s.PollErrors += p.Errors + p.TailErrors
		s.PollMissed += p.Missed + p.TailMissed
		for _, sample := range stream.samples {
			if pollErr == nil {
				pollErr = sampled.Encode(sample)
			}
		}
	}
	var ordinary []int64
	for _, r := range records {
		if writeErr == nil {
			writeErr = writer.Encode(r)
		}
		if r.Error == "late" || r.Insert-r.Scheduled > insertTolerance {
			s.Late++
		}
		if r.Error != "" || r.Committed == 0 {
			s.InsertErrors++
			continue
		}
		s.Committed++
		for _, stream := range streams {
			if _, ok := stream.targets[r.Target]; !ok {
				continue
			}
			o := stream.observe(r)
			if visibleErr == nil {
				visibleErr = observed.Encode(o)
			}
			s.Observed++
			if o.Timeout {
				s.Timeouts++
			} else if o.Type == "like" {
				ordinary = append(ordinary, o.FirstVisible-o.Insert)
			}
		}
	}
	s.LikeCount = len(ordinary)
	if len(ordinary) > 0 && len(ordinary) == s.LikePlanned {
		slices.Sort(ordinary)
		s.LikeP99Ns = &ordinary[(99*len(ordinary)-1)/100]
		ms := float64(*s.LikeP99Ns) / 1e6
		s.LikeP99 = &ms
	}
	return errors.Join(writeErr, visibleErr, pollErr, buffer.Flush(), polls.Sync(), events.Sync(), visible.Sync(),
		c.write("feed.jsonl", s.Feed), c.write("summary.json", s), s.check())
}
