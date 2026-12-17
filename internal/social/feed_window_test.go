package social

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

func TestFeedWindowIntegrity(t *testing.T) {
	if feedWindowKey(42) != "social:feed:window:v1:42" {
		t.Fatal("unexpected key")
	}
	clock := &inboxClock{Follow: 3}
	clock.Revision[31] = 7
	w := feedWindow{Clock: clock, IDs: []uint64{90, 80}}
	raw := w.encode(42)
	if got := decodeFeedWindow(42, raw); got.Clock == nil || *got.Clock != *clock || !slices.Equal(got.IDs, w.IDs) {
		t.Fatal(raw)
	}
	if decodeFeedWindow(43, raw).Clock != nil {
		t.Fatal("accepted another viewer")
	}
	for _, bad := range []string{"", raw[:len(raw)-1], raw + "{}", strings.Replace(raw, "90", "91", 1),
		strings.Replace(raw, `"follow":3`, `"follow":4`, 1), strings.Replace(raw, "7]", "8]", 1),
		strings.Replace(raw, "7]", "7,0]", 1), strings.Replace(raw, "{", `{"extra":0,`, 1),
		strings.Replace(raw, `"ids":`, `"ids":null,"ids":`, 1)} {
		if decodeFeedWindow(42, bad).Clock != nil {
			t.Errorf("accepted %s", bad)
		}
	}
	for _, ids := range [][]uint64{{1, 1}, {0}, {1, 2}, windowTestIDs(52)} {
		invalid := feedWindow{Clock: clock, IDs: ids}
		payload, _ := json.Marshal(invalid)
		if invalid.encode(42) != "" || decodeFeedWindow(42, string(payload)).Clock != nil {
			t.Errorf("accepted %v", ids)
		}
	}
	if decodeFeedWindow(42, (feedWindow{Clock: clock}).encode(42)).Clock == nil {
		t.Fatal("empty window rejected")
	}
}

func windowTestIDs(n int) []uint64 {
	ids := make([]uint64, n)
	for i := range ids {
		ids[i] = uint64(100 - i)
	}
	return ids
}

func TestFeedWindowPage(t *testing.T) {
	ids := windowTestIDs(51)
	for _, tc := range []struct {
		size       int
		before     uint64
		start, end int
		covered    bool
	}{
		{51, 0, 0, 11, true}, {51, 101, 0, 11, true}, {51, 100, 1, 12, true}, {51, 61, 40, 51, true},
		{51, 60, 41, 51, false}, {51, 50, 51, 51, false}, {50, 60, 41, 50, true}, {50, 1, 50, 50, true}, {0, 0, 0, 0, true},
	} {
		got, ok := feedWindowPage(ids[:tc.size], tc.before)
		if ok != tc.covered || !slices.Equal(got, ids[tc.start:tc.end]) {
			t.Errorf("%+v got %v %v", tc, got, ok)
		}
	}
	merged := mergeFeedIDs(feedWindowSize, ids, []uint64{99, 101, 103, 102, 101})
	if !slices.Equal(merged, append([]uint64{103, 102, 101}, ids[:48]...)) {
		t.Fatal(merged)
	}
}

func TestFeedWindowMaximumValues(t *testing.T) {
	const maxID = ^uint64(0)
	clock := &inboxClock{Follow: maxID}
	for i := range clock.Revision {
		clock.Revision[i] = maxID
	}
	ids := make([]uint64, feedWindowSize)
	for i := range ids {
		ids[i] = maxID - uint64(i)
	}
	raw := (feedWindow{Clock: clock, IDs: ids}).encode(maxID)
	got := decodeFeedWindow(maxID, raw)
	if got.Clock == nil || *got.Clock != *clock || !slices.Equal(got.IDs, ids) {
		t.Fatalf("maximum window rejected (%d bytes)", len(raw))
	}
	t.Logf("maximum-width window: %d bytes", len(raw))
}
