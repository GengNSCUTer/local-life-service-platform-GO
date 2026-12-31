package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// seed_inbox assigns one special subscriber (the first viewer) to each
// of 48 ordinary and four popular authors. Verify both before and after
// load. There are no subscription changes in the combined workload.
func checkBackgroundSubscriptions(db *sql.DB) (map[int]int, error) {
	rows, err := db.Query(`SELECT s.follow_user_id,s.user_id,
        s.since_blog_id=(SELECT MAX(id) FROM tb_blog WHERE id<?),
        EXISTS(SELECT 1 FROM social_follows f WHERE f.follow_user_id=s.follow_user_id AND f.user_id=s.user_id)
        FROM social_special_follows s WHERE s.follow_user_id<>?`, firstBlog, author)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	recipients := map[int]int{}
	for rows.Next() {
		var writer, user int
		var initial, following bool
		if err := rows.Scan(&writer, &user, &initial, &following); err != nil {
			return nil, err
		}
		if !initial || !following || writer < 2300 || writer >= 2352 || recipients[writer] != 0 || user != 8001+(writer-2300)%48 {
			return nil, fmt.Errorf("unexpected subscription for author %d", writer)
		}
		recipients[writer] = user
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(recipients) != 52 {
		return nil, fmt.Errorf("expected 52 background subscriptions, found %d", len(recipients))
	}
	return recipients, nil
}

// All live posts are allocated after the last explicitly seeded probe ID.
// The Feed probe has an ordinary follower but no special subscription.
func (c config) backgroundPosts(db *sql.DB, recipients map[int]int) (map[int]event, error) {
	raw, err := os.ReadFile(c.path("feed.jsonl"))
	if err != nil {
		return nil, err
	}
	var feed feedSample
	if err := json.Unmarshal(raw, &feed); err != nil {
		return nil, err
	}
	rows, err := db.Query("SELECT id,user_id,title FROM tb_blog WHERE id>=?", firstBlog+len(c.plan()))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	posts := map[int]event{}
	slots := map[int]bool{}
	seenFeed := false
	for rows.Next() {
		var id, writer int
		var title string
		if err := rows.Scan(&id, &writer, &title); err != nil {
			return nil, err
		}
		if id == feed.BlogID && writer == feedAuthor && title == "Probe feed" && feed.Title == title {
			seenFeed = true
			continue
		}
		slot, err := strconv.Atoi(strings.TrimPrefix(title, "Concurrent post "))
		if err != nil || slot < 0 || slot >= 360*c.Seconds || slots[slot] || title != "Concurrent post "+strconv.Itoa(slot) || recipients[writer] == 0 {
			return nil, fmt.Errorf("invalid background blog %d", id)
		}
		slots[slot] = true
		posts[id] = event{Type: "special_post", Sender: writer, Target: id, Receiver: recipients[writer]}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if !seenFeed {
		return nil, errors.New("missing Feed probe post")
	}
	return posts, nil
}

// Match each delivery exactly once. Totals alone cannot detect switched
// receivers, swapped senders, or a duplicate masking an omitted blog.
func matchBackground(posts map[int]event, deliveries []event) (map[string]event, error) {
	matched := map[string]event{}
	seen := map[int]bool{}
	for _, d := range deliveries {
		post, ok := posts[d.Target]
		if !ok || seen[d.Target] || d.Type != post.Type || d.Receiver != post.Receiver || d.Sender != post.Sender ||
			d.ID == "" || matched[d.ID].ID != "" || strings.HasPrefix(d.ID, "p7-") {
			return nil, fmt.Errorf("unexpected special delivery for blog %d", d.Target)
		}
		seen[d.Target] = true
		matched[d.ID] = d
	}
	if len(seen) != len(posts) {
		return nil, fmt.Errorf("missing %d background deliveries", len(posts)-len(seen))
	}
	return matched, nil
}

func (c config) backgroundDeliveries(db *sql.DB, report map[string]any) (map[string]event, error) {
	recipients, err := checkBackgroundSubscriptions(db)
	if err != nil {
		return nil, err
	}
	posts, err := c.backgroundPosts(db, recipients)
	if err != nil {
		return nil, err
	}
	report["background_posts"], report["feed_posts"] = len(posts), 1
	rows, err := db.Query(`SELECT event_id,sender_id,target_id,receiver_id,type,is_read FROM social_notifications
        WHERE type='special_post' AND event_id NOT LIKE 'p7-%'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	deliveries := make([]event, 0, len(posts))
	for rows.Next() {
		var d event
		var read bool
		if err := rows.Scan(&d.ID, &d.Sender, &d.Target, &d.Receiver, &d.Type, &read); err != nil {
			return nil, err
		}
		if read {
			return nil, fmt.Errorf("unexpected read for blog %d", d.Target)
		}
		deliveries = append(deliveries, d)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	report["background_deliveries"] = len(deliveries)
	return matchBackground(posts, deliveries)
}
