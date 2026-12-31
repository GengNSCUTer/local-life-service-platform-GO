package main

import (
	"bufio"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

type sqlMessage struct {
	Event    string `json:"eventId"`
	Receiver int    `json:"receiverId"`
	Message  int    `json:"messageId"`
}

func (c config) auditReaders(db *sql.DB, report map[string]any) error {
	var ids []sqlMessage
	users := append([]int{firstReader, firstReader + 1}, c.subscribers()...)
	inboxes := make(map[int][]storedMessage)
	for _, user := range users {
		messages, err := loadMessages(db, user, &ids)
		if err != nil {
			return err
		}
		inboxes[user] = messages
	}
	if err := c.writeMessageIDs(ids); err != nil {
		return err
	}
	report["verified_sql_messages"] = len(ids)
	// Keep page auditing independent of the original observation log.
	visibleErr := c.checkVisibleIDs(ids)
	pages := 0
	for _, port := range []int{c.Port, c.Port + 8} {
		g := localGateway(port)
		defer g.client.CloseIdleConnections()
		for _, user := range users {
			n, err := g.auditPages(user, inboxes[user])
			if err != nil {
				return errors.Join(visibleErr, fmt.Errorf("user %d: %w", user, err))
			}
			pages += n
		}
	}
	report["verified_pages"] = pages
	return visibleErr
}

func (c config) writeMessageIDs(ids []sqlMessage) error {
	allowed := make(map[string]bool)
	for _, e := range c.active() {
		allowed[e.ID] = true
	}
	file, err := c.output("sql-messages.jsonl")
	if err != nil {
		return err
	}
	buffer := bufio.NewWriter(file)
	out := json.NewEncoder(buffer)
	for _, row := range ids {
		if !allowed[row.Event] || row.Message <= 0 {
			err = errors.New("invalid sampled SQL notification")
			break
		}
		if err = out.Encode(row); err != nil {
			break
		}
	}
	return errors.Join(err, buffer.Flush(), file.Close())
}

func (c config) checkVisibleIDs(ids []sqlMessage) error {
	f, err := os.Open(c.path("visible.jsonl"))
	if err != nil {
		return err
	}
	defer f.Close()
	return matchVisibleIDs(f, ids)
}

func matchVisibleIDs(src io.Reader, ids []sqlMessage) error {
	type key struct {
		event string
		user  int
	}
	want := map[key]int{}
	for _, row := range ids {
		k := key{row.Event, row.Receiver}
		if row.Message <= 0 || want[k] != 0 {
			return errors.New("duplicate or invalid sampled message")
		}
		want[k] = row.Message
	}
	decoder := json.NewDecoder(src)
	for {
		var observed observation
		if err := decoder.Decode(&observed); err == io.EOF {
			break
		} else if err != nil {
			return err
		}
		k := key{observed.ID, observed.User}
		id, ok := want[k]
		// A visibility timeout is already a failed probe. Preserve the
		// eventual SQL delivery without turning it into a measured hit.
		if !ok || (observed.Timeout && (observed.Message != 0 || observed.FirstVisible != 0)) ||
			(!observed.Timeout && (observed.Message != id || observed.FirstVisible <= 0)) {
			return errors.New("visible message does not match SQL identity")
		}
		delete(want, k)
	}
	if len(want) != 0 {
		return fmt.Errorf("%d sampled SQL messages without observation", len(want))
	}
	return nil
}
