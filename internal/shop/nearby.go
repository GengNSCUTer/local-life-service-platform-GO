package shop

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"strconv"

	"github.com/redis/go-redis/v9"
)

const (
	candidateLimit   = 50
	candidateRadius  = 3000
	redisEarthRadius = 6372797.560856
)

type Candidate struct {
	NearbyShop
	Cursor string
	next   int
}

type CandidatePage struct {
	Items      []Candidate
	NextCursor string
	next       int
}

// The center of a Redis GEO cell (26 bits per axis) differs from the original
// point by <0.34 m, even at the equator. WITHDIST rounds to 4 decimals. Thus
// a 1 m overlap covers the combined error of two points swapping positions.
// Only the band around the requested ranks can affect this page. If COUNT cuts
// into the far overlap, a second search includes the entire tie group.
var candidateBand = redis.NewScript(checkGeoReady + `
if not indexReady then return false end
if ready == '0' then return {} end
local offset, size = tonumber(ARGV[4]), tonumber(ARGV[5])
local lookahead = offset + size + 1
local count = lookahead + 14
local matches = redis.call('GEOSEARCH', KEYS[1], 'FROMLONLAT', ARGV[1], ARGV[2],
    'BYRADIUS', ARGV[3], 'm', 'ASC', 'COUNT', count, 'WITHDIST')
if #matches <= offset then return {} end
local low = tonumber(matches[offset+1][2]) - 1
local high = tonumber(ARGV[3])
if #matches >= lookahead then
    high = math.min(high, tonumber(matches[lookahead][2]) + 1)
end
if #matches == count and tonumber(matches[count][2]) <= high then
    matches = redis.call('GEOSEARCH', KEYS[1], 'FROMLONLAT', ARGV[1], ARGV[2],
        'BYRADIUS', high, 'm', 'WITHDIST')
end
local remaining = offset
local result = {''}
for _, match in ipairs(matches) do
    local d = tonumber(match[2])
    if d < low then
        remaining = remaining - 1
    elseif d <= high then
        result[#result+1] = match[1]
    end
end
result[1] = tostring(remaining)
return result
`)

// Offset counts all in-radius shops before applying the price filter.
func (s *Service) candidateIDs(ctx context.Context, q CandidateQuery, revision uint64, offset int) ([]uint64, int, error) {
	for range 2 {
		key, err := s.geoIndex(ctx, q.TypeID, revision)
		if err != nil {
			return nil, 0, err
		}
		band, err := candidateBand.Run(ctx, s.cache, []string{key, key + ":ready"},
			q.X, q.Y, candidateRadius+1, offset, candidateLimit).StringSlice()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil || len(band) == 0 {
			return nil, 0, err
		}
		skip, err := strconv.Atoi(band[0])
		if err != nil {
			return nil, 0, err
		}
		ids := make([]uint64, 0, len(band)-1)
		for _, member := range band[1:] {
			id, err := strconv.ParseUint(member, 10, 64)
			if err != nil {
				return nil, 0, err
			}
			ids = append(ids, id)
		}
		return ids, skip, nil
	}
	return nil, 0, errors.New("shop GEO index repeatedly evicted during candidate search")
}

type candidatePoint struct {
	ID       uint64
	X, Y     float64
	Distance float64 `gorm:"-"`
}

func (q CandidateQuery) distance(x, y float64) float64 {
	const rad = math.Pi / 180
	dx := math.Sin(math.Remainder(x-q.X, 360) * rad / 2)
	dy := math.Sin((y - q.Y) * rad / 2)
	h := dy*dy + math.Cos(q.Y*rad)*math.Cos(y*rad)*dx*dx
	return 2 * redisEarthRadius * math.Asin(math.Sqrt(min(1, h)))
}

func (q CandidateQuery) rank(points []candidatePoint, skip int) []candidatePoint {
	ranked := points[:0]
	for _, p := range points {
		p.Distance = q.distance(p.X, p.Y)
		// Permit floating-point cancellation at an exact 3 km boundary.
		if p.Distance <= candidateRadius+1e-8 {
			p.Distance = min(candidateRadius, p.Distance)
			ranked = append(ranked, p)
		}
	}
	slices.SortFunc(ranked, func(a, b candidatePoint) int {
		if d := cmp.Compare(a.Distance, b.Distance); d != 0 {
			return d
		}
		return cmp.Compare(a.ID, b.ID)
	})
	if skip < 0 || skip >= len(ranked) {
		return nil
	}
	return ranked[skip:min(len(ranked), skip+candidateLimit+1)]
}

func (s *Service) candidatePage(ctx context.Context, q CandidateQuery, revision uint64, offset int) (CandidatePage, error) {
	ids, skip, err := s.candidateIDs(ctx, q, revision, offset)
	if err != nil || len(ids) == 0 {
		return CandidatePage{}, err
	}
	db := s.shops.db.WithContext(ctx)
	points := make([]candidatePoint, 0, len(ids))
	// Even a large group of coincident shops only needs narrow coordinate
	// rows. Chunk the IN list to stay below the MySQL placeholder limit.
	for chunk := range slices.Chunk(ids, 4096) {
		var rows []candidatePoint
		if err := db.Table(shopTable).Select("id, x, y").Where("type_id = ? AND id IN ?", q.TypeID, chunk).Find(&rows).Error; err != nil {
			return CandidatePage{}, err
		}
		points = append(points, rows...)
	}
	ranked := q.rank(points, skip)
	if len(ranked) == 0 {
		return CandidatePage{}, nil
	}
	pageIDs := make([]uint64, 0, candidateLimit)
	for _, point := range ranked[:min(len(ranked), candidateLimit)] {
		pageIDs = append(pageIDs, point.ID)
	}
	query := db.Table(shopTable).Where("type_id = ? AND id IN ?", q.TypeID, pageIDs)
	if q.MinPrice != nil {
		query = query.Where("avg_price >= ?", *q.MinPrice)
	}
	if q.MaxPrice != nil {
		query = query.Where("avg_price <= ?", *q.MaxPrice)
	}
	var shops []Record
	if err := query.Find(&shops).Error; err != nil {
		return CandidatePage{}, err
	}
	return assembleCandidates(ranked, shops, offset), nil
}

func assembleCandidates(ranked []candidatePoint, shops []Record, offset int) CandidatePage {
	byID := make(map[uint64]Record, len(shops))
	for _, row := range shops {
		byID[row.ID] = row
	}
	var page CandidatePage
	for i, point := range ranked[:min(len(ranked), candidateLimit)] {
		next := 0
		if i+1 < len(ranked) {
			next = offset + i + 1
		}
		if row, ok := byID[point.ID]; ok {
			page.Items = append(page.Items, Candidate{NearbyShop: NearbyShop{row, point.Distance}, next: next})
		}
		page.next = next
	}
	return page
}

func (s *Service) NearbyCandidates(ctx context.Context, q CandidateQuery, cursor string) (CandidatePage, error) {
	query, err := q.fingerprint()
	if err != nil {
		return CandidatePage{}, err
	}
	revision, err := s.geoRevision(ctx, q.TypeID)
	if err != nil {
		return CandidatePage{}, err
	}
	offset, err := s.candidateOffset(ctx, cursor, query, revision)
	if err != nil {
		return CandidatePage{}, err
	}
	page, err := s.candidatePage(ctx, q, revision, offset)
	if err != nil {
		return CandidatePage{}, err
	}
	if err := s.saveCandidateCursors(ctx, query, revision, &page); err != nil {
		return CandidatePage{}, err
	}
	// Check even an empty page: an edit may have moved the last shop during
	// GEOSEARCH or between the coordinate and detail reads.
	current, err := s.geoRevision(ctx, q.TypeID)
	if err != nil {
		return CandidatePage{}, err
	}
	if current != revision {
		return CandidatePage{}, ErrGeoChanged
	}
	return page, nil
}
