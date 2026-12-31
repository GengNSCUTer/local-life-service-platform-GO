package main

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
)

func seedBatch(tx *sql.Tx, prefix string, size int, row func(int) string) error {
	for i := 0; i < size; {
		var buf strings.Builder
		buf.WriteString(prefix)
		end := min(size, i+500)
		for ; i < end; i++ {
			buf.WriteString(row(i))
			if i+1 < end {
				buf.WriteByte(',')
			}
		}
		if _, err := tx.Exec(buf.String()); err != nil {
			return err
		}
	}
	return nil
}

func (c config) seedUsers(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := c.insertUsers(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (c config) insertUsers(tx *sql.Tx) error {
	var n int
	query := "SELECT COUNT(*) FROM tb_user WHERE id BETWEEN 1 AND 12000"
	if c.Fanout != "" {
		query = "SELECT COUNT(*) FROM social_user_profiles WHERE id BETWEEN 1 AND 12000 AND profile_version=1 AND NOT profile_deleted"
	}
	if err := tx.QueryRow(query).Scan(&n); err != nil {
		return err
	}
	if n != 12000 {
		return errors.New("expected social-hot seed users before message-probe seed")
	}
	columns := "INSERT INTO tb_user (id,phone,nick_name) VALUES "
	if c.Fanout != "" {
		columns = "INSERT INTO social_user_profiles (id,nick_name,icon,profile_version) VALUES "
	}
	return seedBatch(tx, columns, c.Followers+readers+4, func(i int) string {
		uid := author + i
		if i >= readers+4 {
			uid = firstFollower + i - readers - 4
		}
		if c.Fanout != "" {
			return fmt.Sprintf("(%d,'probe %d','',1)", uid, uid)
		}
		return fmt.Sprintf("(%d,'198%08d','probe %d')", uid, uid, uid)
	})
}

// Seed identical underlying data even when control suppresses special events.
// The fixed IDs ensure a dirty or reused fixture fails on a primary key.
func (c config) seed(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := c.insertUsers(tx); err != nil {
		return err
	}
	if c.Fanout == "" && os.Getenv("SOCIAL_PROFILE_PROJECTION") == "true" {
		if _, err = tx.Exec(`INSERT INTO social_user_profiles (id,nick_name,icon,profile_version)
			SELECT id,nick_name,icon,1 FROM tb_user WHERE id BETWEEN ? AND ? OR id BETWEEN ? AND ?`,
			author, firstReader+readers-1, firstFollower, firstFollower+c.Followers-1); err != nil {
			return err
		}
	}
	if _, err = tx.Exec("INSERT INTO social_follows (user_id,follow_user_id) VALUES (?,?)", feedReader, feedAuthor); err != nil {
		return err
	}
	err = seedBatch(tx, "INSERT INTO social_follows (user_id,follow_user_id) VALUES ", c.Followers, func(i int) string {
		return fmt.Sprintf("(%d,%d)", firstFollower+i, author)
	})
	if err != nil {
		return err
	}
	if _, err = tx.Exec(`INSERT INTO social_special_follows (user_id,follow_user_id,since_blog_id)
		SELECT user_id, follow_user_id, (SELECT MAX(id) FROM tb_blog) FROM social_follows WHERE follow_user_id=?`, author); err != nil {
		return err
	}
	events := c.plan()
	var likes []int
	err = seedBatch(tx, "INSERT INTO tb_blog (id,shop_id,user_id,title,images,content,liked,notification_mode) VALUES ", len(events), func(i int) string {
		user, liked, pull := author, 0, 1
		if events[i].Type == "like" {
			user, liked, pull = events[i].Receiver, 1, 0
			likes = append(likes, events[i].Target)
		}
		return fmt.Sprintf("(%d,1,%d,'Probe target %d','','fixture',%d,%d)", events[i].Target, user, events[i].Target, liked, pull)
	})
	if err != nil {
		return err
	}
	if err = seedBatch(tx, "INSERT INTO social_blog_likes (blog_id,user_id) VALUES ", len(likes), func(i int) string {
		return fmt.Sprintf("(%d,%d)", likes[i], sender)
	}); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	if err = c.checkFixture(db); err != nil {
		return err
	}
	if c.Fanout != "" {
		if _, err := checkBackgroundSubscriptions(db); err != nil {
			return err
		}
	}
	f, err := c.output("users.txt")
	if err != nil {
		return err
	}
	for _, id := range c.users() {
		if _, err := fmt.Fprintln(f, id); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	return c.write("fixture.json", c)
}

func (c config) checkFixture(db *sql.DB) error {
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM social_special_follows s
		JOIN social_follows f USING(user_id,follow_user_id)
		WHERE s.follow_user_id=? AND s.since_blog_id<? AND s.user_id BETWEEN ? AND ?`,
		author, firstBlog, firstFollower, firstFollower+c.Followers-1).Scan(&n); err != nil {
		return err
	}
	if n != c.Followers {
		return fmt.Errorf("expected %d eligible followers, found %d", c.Followers, n)
	}
	size := len(c.plan())
	if err := db.QueryRow(`SELECT COUNT(*) FROM tb_blog WHERE id BETWEEN ? AND ?
		AND title=CONCAT('Probe target ',id)`, firstBlog, firstBlog+size-1).Scan(&n); err != nil {
		return err
	}
	if n != size {
		return errors.New("missing probe target or unexpected title")
	}
	return nil
}

func (c config) active() []event {
	all := c.plan()
	if c.Group != "control" {
		return all
	}
	out := all[:0]
	for _, e := range all {
		if e.Type == "like" {
			out = append(out, e)
		}
	}
	return out
}

// Inspect the full probe prefix, including any deliveries outside its audience.
// uk_receiver_event means a complete eligible count covers every recipient.
func (c config) audit(db *sql.DB) error {
	if err := c.checkFixture(db); err != nil {
		return err
	}
	var pending int
	if err := db.QueryRow("SELECT COUNT(*) FROM social_message_outbox WHERE event_id LIKE 'p7-%'").Scan(&pending); err != nil {
		return err
	}
	rows, err := db.Query(`SELECT event_id, type, sender_id, target_id, COUNT(*), MIN(receiver_id), MAX(receiver_id), SUM(is_read)
		FROM social_notifications WHERE event_id LIKE 'p7-%' GROUP BY event_id,type,sender_id,target_id`)
	if err != nil {
		return err
	}
	defer rows.Close()
	want := map[string]event{}
	for _, e := range c.active() {
		want[e.ID] = e
	}
	missing, unexpected, mismatched := 0, 0, 0
	got, expected := 0, 0
	for _, e := range want {
		if e.Type == "like" {
			expected++
		} else {
			expected += c.Followers
		}
	}
	var issues []string
	for rows.Next() {
		var actual event
		var count, low, high, read int
		if err := rows.Scan(&actual.ID, &actual.Type, &actual.Sender, &actual.Target, &count, &low, &high, &read); err != nil {
			return err
		}
		got += count
		e, ok := want[actual.ID]
		delete(want, actual.ID)
		if !ok {
			unexpected++
			issues = append(issues, "unexpected "+actual.ID)
			continue
		}
		minID, maxID := e.Receiver, e.Receiver
		if e.Type == "special_post" {
			minID, maxID = firstFollower, firstFollower+c.Followers-1
		}
		if e.Type != actual.Type || e.Sender != actual.Sender || e.Target != actual.Target || count != maxID-minID+1 ||
			low != minID || high != maxID || read != 0 {
			mismatched++
			issues = append(issues, fmt.Sprintf("mismatch %s count=%d range=%d..%d read=%d", e.ID, count, low, high, read))
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for id := range want {
		missing++
		issues = append(issues, "missing "+id)
	}
	report := map[string]any{"expected": expected, "delivered": got, "pending": pending, "missing": missing,
		"unexpected": unexpected, "mismatched": mismatched, "issues": issues}
	if c.Fanout != "" {
		if err := c.auditSplit(db, report); err != nil {
			report["issues"] = append(issues, err.Error())
			return errors.Join(err, c.write("audit.json", report))
		}
	}
	if err := c.write("audit.json", report); err != nil {
		return err
	}
	if len(issues) != 0 || pending != 0 || got != expected {
		return errors.New("probe delivery discrepancy, see probe-audit.json")
	}
	return nil
}
