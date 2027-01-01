package main

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"

	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantdesk"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
)

func serveChat(model merchantinsight.Interpreter) error {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer listener.Close()
	host := listener.Addr().String()
	var random [32]byte
	rand.Read(random[:])
	session := base64.RawURLEncoding.EncodeToString(random[:])
	server := &http.Server{
		Handler:           chatHandler(host, session, model),
		ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second,
		IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8192, ErrorLog: log.New(io.Discard, "", 0),
	}
	fmt.Println("本机合成问答仅供本人使用，提问会发送给 DeepSeek 并可能计费。勿分享链接，按 Ctrl+C 退出。")
	fmt.Printf("http://%s/#session=%s\n", host, session)
	return server.Serve(listener)
}

// A single process owns one session. Keep only six timestamps, never the questions.
type chatQuota struct {
	mu     sync.Mutex
	recent [6]time.Time
}

func (q *chatQuota) take(now time.Time) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if now.Sub(q.recent[0]) < time.Minute {
		return false
	}
	copy(q.recent[:], q.recent[1:])
	q.recent[len(q.recent)-1] = now
	return true
}

func chatHandler(host, session string, model merchantinsight.Interpreter) http.HandlerFunc {
	page := merchantdesk.ChatHandler()
	var quota chatQuota
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Frame-Options", "DENY")
		if r.Host != host || r.URL.IsAbs() || r.URL.RawQuery != "" || r.URL.ForceQuery || r.URL.RawPath != "" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.URL.Path == "/" && r.Method == http.MethodGet {
			page(w, r)
			return
		}
		if r.URL.Path != "/question" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if len(r.Header.Values("Origin")) != 1 || r.Header.Get("Origin") != "http://"+host {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if session == "" || len(r.Header.Values("Authorization")) != 1 ||
			subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+session)) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if len(r.Header.Values("Content-Type")) != 1 || r.Header.Get("Content-Type") != "application/json" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		question, err := merchantinsight.DecodeQuestion(http.MaxBytesReader(w, r.Body, 2048))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if model == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if !quota.take(time.Now()) {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		intent, err := model.Interpret(r.Context(), question)
		if errors.Is(err, merchantinsight.ErrRateLimited) {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		if err != nil || !merchantinsight.ValidIntent(intent) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.MarshalWrite(w, struct {
			Success bool                   `json:"success"`
			Data    merchantinsight.Intent `json:"data"`
		}{true, intent})
	}
}
