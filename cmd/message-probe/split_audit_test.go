package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"testing"
)

func TestSplitProbeMode(t *testing.T) {
	shared := scenario("same")
	for _, mode := range []string{"", "split", "split-control", "invalid"} {
		c := shared
		c.Fanout = mode
		if (c.validate() != nil) != (mode == "invalid") {
			t.Fatalf("mode %q", mode)
		}
		if !slices.Equal(c.plan(), shared.plan()) {
			t.Fatal("mode changed the event schedule")
		}
		raw, err := json.Marshal(c)
		if err != nil || bytes.Contains(raw, []byte(`"Fanout"`)) != (mode != "") {
			t.Fatalf("fixture mode %q: %s %v", mode, raw, err)
		}
	}
}

func TestSplitAuditPages(t *testing.T) {
	expected := make([]storedMessage, 21)
	messages := make([]map[string]any, 21)
	for i := range expected {
		id := len(expected) - i
		expected[i] = storedMessage{id, 9, id + 100, "like", "2026-12-30 00:00:00.000"}
		messages[i] = map[string]any{"id": id, "senderId": 9, "receiverId": 17, "targetId": id + 100,
			"type": "like", "createdAt": "2026-12-30T00:00:00Z", "isRead": false}
	}
	for _, problem := range []string{"", "unread", "no continuation", "wrong tail", "extra continuation", "missing read status", "empty"} {
		t.Run(problem, func(t *testing.T) {
			g := localGateway(29840)
			g.client.Transport = fakeTransport(func(req *http.Request) (*http.Response, error) {
				var data any
				switch req.URL.RequestURI() {
				case "/messages/unread":
					data = 21
					if problem == "unread" {
						data = 20
					}
					if problem == "empty" {
						data = 0
					}
				case "/messages":
					cursor := "next"
					if problem == "no continuation" {
						cursor = ""
					}
					data = map[string]any{"list": messages[:20], "nextCursor": cursor}
					if problem == "empty" {
						data = map[string]any{"list": messages[:0], "nextCursor": ""}
					}
				case "/messages?cursor=next":
					cursor := ""
					if problem == "extra continuation" {
						cursor = "more"
					}
					tail := messages[20:]
					if problem == "wrong tail" {
						tail = messages[:1]
					}
					if problem == "missing read status" {
						delete(messages[20], "isRead")
						defer func() { messages[20]["isRead"] = false }()
					}
					data = map[string]any{"list": tail, "nextCursor": cursor}
				default:
					t.Fatal(req.URL)
				}
				raw, err := json.Marshal(map[string]any{"success": true, "data": data})
				if err != nil {
					t.Fatal(err)
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(raw))}, nil
			})
			want := expected
			if problem == "empty" {
				want = nil
			}
			n, err := g.auditPages(17, want)
			switch problem {
			case "":
				if err != nil || n != 2 {
					t.Fatalf("pages=%d err=%v", n, err)
				}
			case "empty":
				if err != nil || n != 1 {
					t.Fatalf("empty pages=%d err=%v", n, err)
				}
			default:
				if err == nil {
					t.Fatal("accepted invalid pages")
				}
			}
		})
	}
}

func TestSplitAuditRejectsOffsettingDeliveries(t *testing.T) {
	first := event{ID: "one", Type: "special_post", Sender: 2300, Receiver: 8001, Target: 100001111}
	second := event{ID: "two", Type: "special_post", Sender: 2301, Receiver: 8002, Target: 100001112}
	posts := map[int]event{first.Target: first, second.Target: second}
	if _, err := matchBackground(posts, []event{second, first}); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*event, *event){
		"wrong recipients":    func(a, b *event) { a.Receiver, b.Receiver = b.Receiver, a.Receiver },
		"wrong authors":       func(a, b *event) { a.Sender, b.Sender = b.Sender, a.Sender },
		"duplicated post":     func(a, b *event) { b.Target, b.Sender, b.Receiver = a.Target, a.Sender, a.Receiver },
		"reused event":        func(a, b *event) { a.ID = b.ID },
		"extra Feed delivery": func(a, b *event) { b.Target++; b.Sender = feedAuthor; b.Receiver = feedReader },
	} {
		a, b := first, second
		mutate(&a, &b)
		if _, err := matchBackground(posts, []event{a, b}); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestSplitAuditShardLayout(t *testing.T) {
	c := scenario("same")
	e := event{ID: "one", Sender: 2300, Target: 100001111, Receiver: 8001}
	single := shardState{eventID: e.ID, sender: e.Sender, target: e.Target, end: e.Receiver, count: 1, last: e.Receiver, complete: true, done: true}
	if !c.validShard(e, 0, single) {
		t.Fatal("single shard must not use receiver modulo")
	}
	for _, mutate := range []func(*shardState){
		func(s *shardState) { s.eventID = "two" }, func(s *shardState) { s.count = 8 }, func(s *shardState) { s.shard = 1 },
		func(s *shardState) { s.last-- }, func(s *shardState) { s.end++ }, func(s *shardState) { s.done = false },
	} {
		bad := single
		mutate(&bad)
		if c.validShard(e, 0, bad) {
			t.Fatalf("accepted %+v", bad)
		}
	}
	e.Receiver = 0
	for i := range 8 {
		s := single
		s.end, s.count, s.shard = firstFollower+c.Followers-1, 8, i
		s.last = s.end
		for s.last%8 != i {
			s.last--
		}
		if !c.validShard(e, i, s) {
			t.Fatalf("rejected %+v", s)
		}
		s.last -= 8
		if c.validShard(e, i, s) {
			t.Fatalf("accepted incomplete cursor %+v", s)
		}
	}
}

func TestSplitAuditObservedIdentity(t *testing.T) {
	ids := []sqlMessage{{"p7-a", 30001, 123}, {"p7-a", 30002, 124}}
	good := observation{Record: Record{event: event{ID: "p7-a"}}, User: 30001, Message: 123, FirstVisible: 90}
	second := good
	second.User, second.Message = 30002, 124
	check := func(want bool, rows ...observation) {
		t.Helper()
		var stream bytes.Buffer
		enc := json.NewEncoder(&stream)
		for _, row := range rows {
			if err := enc.Encode(row); err != nil {
				t.Fatal(err)
			}
		}
		err := matchVisibleIDs(&stream, ids)
		if (err == nil) != want {
			t.Fatalf("unexpected match result %v for %+v", err, rows)
		}
	}
	check(true, second, good)
	check(false, good, good)
	check(false, second)
	swapped := good
	swapped.Message = 124
	replacement := second
	replacement.Message = 123
	check(false, swapped, replacement)
	forged := good
	forged.ID = "p7-b"
	check(false, forged, second)
	timeout := good
	timeout.Timeout = true
	check(false, timeout, second)
	timeout.FirstVisible, timeout.Message = 0, 0
	// A genuine timeout remains a probe failure, but cannot erase the SQL row.
	check(true, timeout, second)
}
