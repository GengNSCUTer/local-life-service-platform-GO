package social

import (
	"context"
	"errors"
	"math"
	"net/http"
	"slices"
	"testing"
)

type messageAccounts map[uint64]bool

func (a messageAccounts) Exists(_ context.Context, id uint64) (bool, error) { return a[id], nil }
func (a messageAccounts) Batch(_ context.Context, ids []uint64) (map[uint64]profile, error) {
	if a == nil {
		return nil, errors.New("unexpected profile request")
	}
	result := make(map[uint64]profile)
	for _, id := range ids {
		if a[id] {
			result[id] = profile{ID: id}
		}
	}
	return result, nil
}

func TestMessageMentions(t *testing.T) {
	for _, tc := range []struct {
		body string
		want []uint64
	}{
		{"a@42.example @@3 _@4 @5x @6_ @7号 甲@8 @abc", nil},
		{"@7，(@2) @007 @18446744073709551615", []uint64{7, 2, math.MaxUint64}},
		{"@1 @2 @3 @4 @5 @6 @7 @8 @9 @10 @2", []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}},
	} {
		got, err := mentionIDs(tc.body)
		if err != nil || !slices.Equal(got, tc.want) {
			t.Fatalf("%q: ids=%v error=%v", tc.body, got, err)
		}
	}
	for _, body := range []string{"@0", "@18446744073709551616", "@1 @2 @3 @4 @5 @6 @7 @8 @9 @10 @11"} {
		_, err := mentionIDs(body)
		var issue RequestError
		if !errors.As(err, &issue) || issue.Status != http.StatusBadRequest {
			t.Fatalf("%q: %v", body, err)
		}
	}
	s := Service{profiles: messageAccounts(nil)}
	if err := s.validateMentions(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	var issue RequestError
	if err := s.validateMentions(t.Context(), []uint64{7}); !errors.As(err, &issue) || issue.Status != http.StatusServiceUnavailable {
		t.Fatal(err)
	}
	s.profiles = messageAccounts{7: true}
	if err := s.validateMentions(t.Context(), []uint64{7, 8}); !errors.As(err, &issue) || issue.Status != http.StatusBadRequest {
		t.Fatal(err)
	}
	if err := s.validateMentions(t.Context(), []uint64{7}); err != nil {
		t.Fatal(err)
	}
	if err := queueMessage(nil, 7, 7, 10, "like"); err != nil {
		t.Fatal(err)
	}
}
