package main

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"time"
)

// Run after the fixed-rate probe and drain. Audit all durable cursors, then
// compare every page for the five sampled readers on both gateway replicas.
// These reads never contribute to the first-visible latency measurement.
func (c config) auditSplit(db *sql.DB, report map[string]any) error {
	// A failed visibility observation or page must not suppress SQL evidence.
	return errors.Join(c.auditJobs(db, report), c.auditReaders(db, report))
}

type shardState struct {
	eventID                                 string
	sender, target, end, count, shard, last int
	complete, done                          bool
}

func (c config) validShard(e event, index int, state shardState) bool {
	count, end, last := 1, e.Receiver, e.Receiver
	if e.Receiver == 0 {
		// Probe subscribers are contiguous. The combined workload has one
		// subscriber per author, always on shard zero regardless of ID.
		count, end = 8, firstFollower+c.Followers-1
		last = end - (end-index)%8
	}
	return state.eventID == e.ID && state.sender == e.Sender && state.target == e.Target &&
		state.complete && state.done && state.count == count && state.end == end &&
		state.shard == index && index < count && state.last == last
}

func (c config) auditJobs(db *sql.DB, report map[string]any) error {
	background, err := c.backgroundDeliveries(db, report)
	if err != nil {
		return err
	}
	want := make(map[string]event)
	probes := 0
	if c.Fanout == "split" {
		for _, e := range c.active() {
			if e.Type == "special_post" {
				want[e.ID] = e
				probes++
			}
		}
		for id, e := range background {
			want[id] = e
		}
	}
	rows, err := db.Query(`SELECT j.event_id,j.sender_id,j.target_id,j.end_receiver,j.shard_count,
        j.remaining_shards=0 AND j.completed_at IS NOT NULL,
        s.shard,s.last_receiver,s.due_at IS NULL AND s.attempts=0
        FROM social_message_fanout_jobs j LEFT JOIN social_message_fanout_shards s USING(event_id)
        ORDER BY j.event_id,s.shard`)
	if err != nil {
		return err
	}
	defer rows.Close()
	combined := len(want) - probes
	var current string
	var index int
	for rows.Next() {
		var state shardState
		if err := rows.Scan(&state.eventID, &state.sender, &state.target, &state.end, &state.count,
			&state.complete, &state.shard, &state.last, &state.done); err != nil {
			return err
		}
		e, ok := want[state.eventID]
		if index == 0 {
			current = state.eventID
		}
		if !ok || state.eventID != current || !c.validShard(e, index, state) {
			return fmt.Errorf("invalid task for blog %d shard %d", state.target, state.shard)
		}
		index = (index + 1) % state.count
		if index == 0 {
			delete(want, state.eventID)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(want) > 0 {
		return fmt.Errorf("%d missing or incomplete jobs", len(want))
	}
	report["verified_jobs"], report["verified_shards"] = probes, probes*8
	report["background_jobs"], report["background_shards"] = combined, combined
	return nil
}

type storedMessage struct {
	ID, SenderID, TargetID int
	Type, Stamp            string
}

func loadMessages(db *sql.DB, user int, ids *[]sqlMessage) ([]storedMessage, error) {
	rows, err := db.Query(`SELECT id,sender_id,target_id,type,created_at,event_id,is_read
        FROM social_notifications WHERE receiver_id=? ORDER BY created_at DESC,id DESC`, user)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var messages []storedMessage
	for rows.Next() {
		var m storedMessage
		var eventID string
		var read bool
		if err := rows.Scan(&m.ID, &m.SenderID, &m.TargetID, &m.Type, &m.Stamp, &eventID, &read); err != nil {
			return nil, err
		}
		if len(eventID) < 3 || eventID[:3] != "p7-" || read {
			return nil, fmt.Errorf("unexpected notification for probe user %d", user)
		}
		*ids = append(*ids, sqlMessage{eventID, user, m.ID})
		messages = append(messages, m)
	}
	return messages, rows.Err()
}

func (g *gateway) auditPages(user int, expected []storedMessage) (int, error) {
	var unread int
	if err := g.request(user, "/messages/unread", nil, &unread); err != nil {
		return 0, err
	}
	if unread != len(expected) {
		return 0, fmt.Errorf("unread %d, expected %d", unread, len(expected))
	}
	path := "/messages"
	for pages := 1; ; pages++ {
		var p struct {
			List []struct {
				ID, ReceiverID, SenderID, TargetID int
				Type                               string
				CreatedAt                          time.Time
				IsRead                             *bool
			}
			NextCursor *string
		}
		if err := g.request(user, path, nil, &p); err != nil {
			return 0, err
		}
		n := min(20, len(expected))
		if p.List == nil || len(p.List) != n || p.NextCursor == nil || (*p.NextCursor == "") != (len(expected) == n) {
			return 0, errors.New("incomplete page or invalid continuation")
		}
		for i, m := range p.List {
			row := storedMessage{m.ID, m.SenderID, m.TargetID, m.Type, m.CreatedAt.Format("2006-01-02 15:04:05.000")}
			if m.ReceiverID != user || m.IsRead == nil || *m.IsRead || row != expected[i] {
				return 0, fmt.Errorf("message mismatch page %d row %d", pages, i)
			}
		}
		expected = expected[n:]
		if len(expected) == 0 {
			return pages, nil
		}
		path = "/messages?cursor=" + url.QueryEscape(*p.NextCursor)
	}
}
