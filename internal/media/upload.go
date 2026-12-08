package media

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

const maxImageSize = 5 << 20

type Store struct {
	client *minio.Client
	bucket string
	public *url.URL
}

func New(endpoint, accessKey, secretKey, bucket, publicURL string) (*Store, error) {
	if endpoint == "" {
		return nil, nil
	}
	server, err := url.Parse(endpoint)
	if err != nil || !validURL(server) || (server.Path != "" && server.Path != "/") {
		return nil, errors.New("MEDIA_S3_ENDPOINT must be an HTTP(S) origin")
	}
	public, err := url.Parse(publicURL)
	if err != nil || !validURL(public) || bucket == "" || accessKey == "" || secretKey == "" {
		return nil, errors.New("media requires a public bucket URL, bucket and credentials")
	}
	client, err := minio.New(server.Host, &minio.Options{Creds: credentials.NewStaticV4(accessKey, secretKey, ""), Secure: server.Scheme == "https"})
	if err != nil {
		return nil, fmt.Errorf("create media client: %w", err)
	}
	return &Store{client: client, bucket: bucket, public: public}, nil
}

func validURL(u *url.URL) bool {
	return (u.Scheme == "https" || u.Scheme == "http") && u.Host != "" && u.User == nil && u.RawQuery == "" && u.Fragment == ""
}

func (s *Store) Register(router *gin.Engine, login gin.HandlerFunc, logger *slog.Logger, limit int) {
	upload := s.UploadHandler(logger, limit)
	router.POST("/media/images", login, func(c *gin.Context) { upload(c.Writer, c.Request) })
}

// UploadHandler shares validation, concurrency limits and storage across HTTP entry points.
func (s *Store) UploadHandler(logger *slog.Logger, limit int) http.HandlerFunc {
	slots := make(chan struct{}, max(1, limit))
	return func(w http.ResponseWriter, r *http.Request) {
		if s == nil {
			respond(w, http.StatusServiceUnavailable, "image storage is disabled", nil)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			w.Header().Set("Retry-After", "1")
			respond(w, http.StatusServiceUnavailable, "image uploads temporarily overloaded", nil)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxImageSize+(64<<10))
		reader, err := r.MultipartReader()
		if err != nil {
			respond(w, http.StatusBadRequest, "expected multipart image", nil)
			return
		}
		part, err := reader.NextPart()
		if err != nil || part.FormName() != "image" {
			respond(w, http.StatusBadRequest, "expected image field", nil)
			return
		}
		data, err := io.ReadAll(io.LimitReader(part, maxImageSize+1))
		if len(data) > maxImageSize {
			respond(w, http.StatusRequestEntityTooLarge, "image exceeds 5 MiB", nil)
			return
		}
		if err != nil {
			respond(w, http.StatusBadRequest, "invalid image upload", nil)
			return
		}
		format, err := validateImage(data)
		if err != nil {
			respond(w, http.StatusUnsupportedMediaType, err.Error(), nil)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		key := "blog/" + rand.Text() + "." + format
		_, err = s.client.PutObject(ctx, s.bucket, key, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{ContentType: "image/" + format, DisableMultipart: true})
		if err != nil {
			logger.Warn("store blog image", "error", err)
			respond(w, http.StatusServiceUnavailable, "image storage temporarily unavailable", nil)
			return
		}
		respond(w, http.StatusCreated, "", map[string]string{"url": s.public.JoinPath(key).String()})
	}
}

func respond(w http.ResponseWriter, status int, message string, data any) {
	body, _ := json.Marshal(struct {
		Success  bool   `json:"success"`
		ErrorMsg string `json:"errorMsg,omitempty"`
		Data     any    `json:"data,omitempty"`
	}{message == "", message, data})
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func validateImage(data []byte) (string, error) {
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil || (format != "jpeg" && format != "png") || cfg.Width <= 0 || cfg.Height <= 0 || int64(cfg.Width)*int64(cfg.Height) > 16_000_000 {
		return "", errors.New("expected a JPEG or PNG of at most 16 million pixels")
	}
	if _, _, err := image.Decode(bytes.NewReader(data)); err != nil {
		return "", errors.New("image is incomplete or corrupt")
	}
	return format, nil
}
