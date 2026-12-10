package profileevent

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/segmentio/kafka-go"
)

const (
	DLQ              = "hmdp.user.profile.dlq.v1"
	Topic            = "hmdp.user.profile.v1"
	DefaultGroup     = "hmdp-social-user-profiles-v1"
	SchemaVersion    = 1
	InitialVersion   = 1
	LifecycleVersion = 2
	Upsert           = "upsert"
	Delete           = "delete"
	DeletedName      = "已删除用户"
)

type Profile struct {
	auth.Profile
	Deleted    bool      `json:"profile_deleted,omitempty"`
	Version    uint64    `json:"profile_version"`
	OccurredAt time.Time `json:"-"`
}

type Event struct {
	Kind          string            `json:"kind,omitempty"`
	ID            string            `json:"event_id"`
	SchemaVersion int               `json:"schema_version"`
	Version       uint64            `json:"profile_version"`
	OccurredAt    time.Time         `json:"occurred_at"`
	Profile       auth.Profile      `json:"profile"`
	Trace         map[string]string `json:"trace,omitempty"`
}

func (p Profile) Validate() error {
	if p.ID == 0 || p.Version == 0 || p.Deleted && (p.NickName != "" || p.Icon != "") || !utf8.ValidString(p.NickName) || !utf8.ValidString(p.Icon) || utf8.RuneCountInString(p.NickName) > 32 || utf8.RuneCountInString(p.Icon) > 255 {
		return errors.New("invalid public profile")
	}
	return nil
}

func Key(id uint64) []byte { return strconv.AppendUint(nil, id, 10) }

var ErrKeyMismatch = errors.New("profile event key differs from user ID")

func Decode(message kafka.Message) (Profile, error) {
	var event Event
	if err := json.Unmarshal(message.Value, &event); err != nil {
		return Profile{}, fmt.Errorf("decode profile event: %w", err)
	}
	if event.ID == "" || event.OccurredAt.IsZero() {
		return Profile{}, errors.New("invalid profile event envelope")
	}
	if string(message.Key) != string(Key(event.Profile.ID)) {
		return Profile{}, ErrKeyMismatch
	}
	switch event.SchemaVersion {
	case SchemaVersion:
		if event.Kind != "" {
			return Profile{}, errors.New("unexpected v1 profile event kind")
		}
	case LifecycleVersion:
		if event.Kind != Upsert && event.Kind != Delete {
			return Profile{}, errors.New("invalid profile event kind")
		}
	default:
		return Profile{}, errors.New("unsupported profile event version")
	}
	profile := Profile{Profile: event.Profile, Version: event.Version, OccurredAt: event.OccurredAt, Deleted: event.Kind == Delete}
	return profile, profile.Validate()
}
