package social

import (
	"slices"
	"testing"
)

func TestMergeFeedIDs(t *testing.T) {
	old := []uint64{9, 100, 9, 2}
	fresh := []uint64{10, ^uint64(0), 100}
	for _, tc := range []struct {
		limit int
		want  []uint64
	}{
		{0, nil},
		{3, []uint64{^uint64(0), 100, 10}},
		{11, []uint64{^uint64(0), 100, 10, 9, 2}},
	} {
		if got := mergeFeedIDs(tc.limit, old, nil, fresh); !slices.Equal(got, tc.want) {
			t.Fatalf("limit %d: got %v, want %v", tc.limit, got, tc.want)
		}
	}
	if !slices.Equal(old, []uint64{9, 100, 9, 2}) || !slices.Equal(fresh, []uint64{10, ^uint64(0), 100}) {
		t.Fatal("merge modified input IDs")
	}
	if len(mergeFeedIDs(11)) != 0 {
		t.Fatal("expected empty page")
	}
}
