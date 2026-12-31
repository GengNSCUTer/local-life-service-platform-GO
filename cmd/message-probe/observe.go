package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

const (
	// 65 requests/s for the entire client timeout plus a small margin.
	pollConcurrency   = 208
	pollInterval      = 200 * time.Millisecond
	visibilityTimeout = 60 * time.Second
)

type gateway struct {
	base   string
	client http.Client
}

func localGateway(port int) *gateway {
	// No environment proxy, redirect, or externally supplied host.
	return &gateway{base: fmt.Sprintf("http://127.0.0.1:%d", port), client: http.Client{
		Transport:     &http.Transport{MaxConnsPerHost: pollConcurrency, MaxIdleConnsPerHost: pollConcurrency},
		Timeout:       3 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (g *gateway) request(user int, path string, body []byte, data any) error {
	method := "GET"
	if body != nil {
		method = "POST"
	}
	req, err := http.NewRequest(method, g.base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", fmt.Sprintf("Bearer stage7-%d", user))
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s HTTP %d", path, resp.StatusCode)
	}
	var result struct {
		Success bool
		Data    json.RawMessage
	}
	// An early complete JSON token is not the end of a streaming response.
	// Observe only after the full bounded body has arrived and validated.
	const maxBody = 1 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return err
	}
	if len(raw) > maxBody {
		return errors.New("oversize HTTP payload")
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return err
	}
	if !result.Success || len(result.Data) == 0 || bytes.Equal(result.Data, []byte("null")) {
		return errors.New("invalid successful HTTP payload")
	}
	return json.Unmarshal(result.Data, data)
}

type item struct {
	ID, ReceiverID, SenderID, TargetID, UserID int
	Type, Title                                string
}
type page struct{ List []item }

type feedSample struct {
	Title   string `json:"title"`
	BlogID  int    `json:"blogId"`
	Started int64  `json:"startedNs"`
	Posted  int64  `json:"postedNs"`
	Visible int64  `json:"firstVisibleNs"`
	Polls   int    `json:"polls"`
	Error   string `json:"error,omitempty"`
}

// A cold Feed read can use MySQL directly. This checks visibility only.
func (g *gateway) feed() (s feedSample) {
	s.Title = "Probe feed"
	body, _ := json.Marshal(map[string]any{"title": s.Title, "shopId": 1, "content": "probe"})
	s.Started = time.Now().UnixNano()
	err := g.request(feedAuthor, "/blog", body, &s.BlogID)
	s.Posted = time.Now().UnixNano()
	if err != nil {
		s.Error = err.Error()
		return
	}
	if s.BlogID <= 0 {
		s.Error = "missing blog id"
		return
	}
	for time.Since(time.Unix(0, s.Started)) < visibilityTimeout {
		var p page
		s.Polls++
		if err := g.request(feedReader, "/blog/of/follow", nil, &p); err != nil {
			s.Error = err.Error()
			return
		}
		now := time.Now().UnixNano()
		if now-s.Started > int64(visibilityTimeout) {
			break
		}
		if p.List == nil || len(p.List) > 10 {
			s.Error = "invalid Feed page"
			return
		}
		for _, row := range p.List {
			if row.ID == s.BlogID {
				if row.Title != s.Title || row.UserID != feedAuthor {
					s.Error = "unexpected Feed title or author"
					return
				}
				s.Visible = now
				return
			}
		}
		time.Sleep(pollInterval)
	}
	s.Error = "Feed item absent from first page for 60 seconds"
	return
}
