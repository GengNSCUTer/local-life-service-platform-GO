package shop

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrCandidateQuery  = errors.New("valid shop type, coordinates, price range and RFC3339 usage interval are required")
	ErrCandidateCursor = errors.New("invalid or expired nearby cursor, restart the search")
	ErrGeoChanged      = errors.New("shop index changed, restart the search")
)

type CandidateQuery struct {
	TypeID             uint64
	X, Y               float64
	MinPrice, MaxPrice *uint64
	UseFrom, UseUntil  string
}

func (q CandidateQuery) fingerprint() (string, error) {
	from, errFrom := time.Parse(time.RFC3339, q.UseFrom)
	until, errUntil := time.Parse(time.RFC3339, q.UseUntil)
	if q.TypeID == 0 || !ValidGeo(q.X, q.Y) ||
		(q.MinPrice != nil && q.MaxPrice != nil && *q.MinPrice > *q.MaxPrice) ||
		errFrom != nil || errUntil != nil || !from.Before(until) ||
		from.Nanosecond()%1e6 != 0 || until.Nanosecond()%1e6 != 0 {
		return "", ErrCandidateQuery
	}
	q.UseFrom, q.UseUntil = from.UTC().Format(time.RFC3339Nano), until.UTC().Format(time.RFC3339Nano)
	q.X, q.Y = q.X+0, q.Y+0 // Canonicalize negative zero.
	data, err := json.Marshal(q)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

// A batch uses one short-lived Redis value shared across Shop replicas. Only
// opaque random handles leave Shop. Neither the query nor an offset is trusted
// to the caller, and retrying an issued cursor does not consume it.
const cursorKey = "shop:nearby:cursor:"

type candidateCursors struct {
	Query    string
	Revision uint64
	Offsets  map[string]int
}

func (s *Service) candidateOffset(ctx context.Context, cursor, query string, revision uint64) (int, error) {
	if cursor == "" {
		return 0, nil
	}
	batch, handle, ok := strings.Cut(cursor, ".")
	if !ok || len(cursor) > 128 || batch == "" || handle == "" {
		return 0, ErrCandidateCursor
	}
	data, err := s.cache.Get(ctx, cursorKey+batch).Bytes()
	if errors.Is(err, redis.Nil) {
		return 0, ErrCandidateCursor
	}
	if err != nil {
		return 0, err
	}
	var saved candidateCursors
	if json.Unmarshal(data, &saved) != nil || saved.Query != query || saved.Offsets[handle] <= 0 {
		return 0, ErrCandidateCursor
	}
	if saved.Revision != revision {
		return 0, ErrGeoChanged
	}
	return saved.Offsets[handle], nil
}

func (s *Service) saveCandidateCursors(ctx context.Context, query string, revision uint64, page *CandidatePage) error {
	batch := rand.Text()
	saved := candidateCursors{query, revision, make(map[string]int)}
	issue := func(offset int) string {
		if offset == 0 {
			return ""
		}
		handle := rand.Text()
		saved.Offsets[handle] = offset
		return batch + "." + handle
	}
	page.NextCursor = issue(page.next)
	for i := range page.Items {
		item := &page.Items[i]
		if item.next == page.next {
			item.Cursor = page.NextCursor
		} else {
			item.Cursor = issue(item.next)
		}
	}
	if len(saved.Offsets) == 0 {
		return nil
	}
	data, err := json.Marshal(saved)
	if err != nil {
		return err
	}
	return s.cache.Set(ctx, cursorKey+batch, data, 5*time.Minute).Err()
}
