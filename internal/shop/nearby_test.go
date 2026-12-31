package shop

import (
	"errors"
	"math"
	"testing"
)

func candidateTestQuery() CandidateQuery {
	return CandidateQuery{
		TypeID: 1, UseFrom: "2026-12-30T18:00:00.123+08:00", UseUntil: "2026-12-30T19:00:00+08:00",
	}
}

func TestCandidateFingerprint(t *testing.T) {
	q := candidateTestQuery()
	want, err := q.fingerprint()
	if err != nil {
		t.Fatal(err)
	}
	equivalent := q
	equivalent.UseFrom, equivalent.UseUntil = "2026-12-30T10:00:00.123Z", "2026-12-30T11:00:00Z"
	equivalent.X = math.Copysign(0, -1)
	if got, err := equivalent.fingerprint(); got != want || err != nil {
		t.Fatalf("equivalent inputs differ: %v", err)
	}
	for _, change := range []func(*CandidateQuery){
		func(v *CandidateQuery) { v.TypeID++ },
		func(v *CandidateQuery) { v.X = 0.0000001 },
		func(v *CandidateQuery) { v.Y = 1 },
		func(v *CandidateQuery) { v.MinPrice = new(uint64(0)) },
		func(v *CandidateQuery) { v.MaxPrice = new(uint64(0)) },
		func(v *CandidateQuery) { v.UseFrom = "2026-12-30T10:00:00.124Z" },
		func(v *CandidateQuery) { v.UseUntil = "2026-12-30T11:00:01Z" },
	} {
		changed := q
		change(&changed)
		if got, err := changed.fingerprint(); got == want || err != nil {
			t.Errorf("changed query %+v: %q, %v", changed, got, err)
		}
	}
	for _, change := range []func(*CandidateQuery){
		func(v *CandidateQuery) { v.TypeID = 0 },
		func(v *CandidateQuery) { v.X = math.NaN() },
		func(v *CandidateQuery) { v.Y = 86 },
		func(v *CandidateQuery) { v.MinPrice, v.MaxPrice = new(uint64(2)), new(uint64(1)) },
		func(v *CandidateQuery) { v.UseFrom = "2026-12-30T10:00:00" },
		func(v *CandidateQuery) { v.UseFrom = "2026-12-30T10:00:00.1234Z" },
		func(v *CandidateQuery) { v.UseUntil = v.UseFrom },
		func(v *CandidateQuery) { v.UseUntil = "2026-12-30T09:00:00Z" },
	} {
		changed := q
		change(&changed)
		if _, err := changed.fingerprint(); !errors.Is(err, ErrCandidateQuery) {
			t.Errorf("invalid query %+v: %v", changed, err)
		}
	}
}

func longitudeAt(meters float64) float64 {
	return meters / 6372797.560856 * 180 / math.Pi
}

func TestCandidateBoundaryAndNumericOrder(t *testing.T) {
	q := candidateTestQuery()
	points := []candidatePoint{
		{ID: 1, X: longitudeAt(3000.001)},
		{ID: 10, X: longitudeAt(3000)},
		{ID: 2, X: -longitudeAt(3000)},
		{ID: 11, X: longitudeAt(2999.999)},
	}
	got := q.rank(points, 0)
	if len(got) != 3 || got[0].ID != 11 || got[1].ID != 2 || got[2].ID != 10 || math.Abs(got[2].Distance-3000) > 1e-8 {
		t.Fatalf("boundary ranking = %+v", got)
	}
	if got := q.rank(got, 100); len(got) != 0 {
		t.Fatalf("past end = %+v", got)
	}
}

func TestCandidateScanPositions(t *testing.T) {
	q := candidateTestQuery()
	var points []candidatePoint
	for id := 152; id > 0; id-- {
		points = append(points, candidatePoint{ID: uint64(id)})
	}
	for _, offset := range []int{0, 50} {
		page := assembleCandidates(q.rank(points, offset), nil, offset)
		if len(page.Items) != 0 || page.next != offset+50 {
			t.Fatalf("filtered page %d = %+v", offset, page)
		}
	}
	page := assembleCandidates(q.rank(points, 100), []Record{{ID: 149}, {ID: 112}}, 100)
	if page.next != 150 || len(page.Items) != 2 || page.Items[0].next != 112 || page.Items[1].next != 149 {
		t.Fatalf("per-item positions = %+v", page)
	}
	last := assembleCandidates(q.rank(points, page.Items[1].next), []Record{{ID: 152}, {ID: 150}}, 149)
	if last.next != 0 || len(last.Items) != 2 || last.Items[0].next != 150 || last.Items[1].next != 0 {
		t.Fatalf("last page = %+v", last)
	}
}
