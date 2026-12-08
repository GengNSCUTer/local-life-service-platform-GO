package user

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	mysqldriver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

const userTable = "tb_user"

type account struct {
	ID       uint64 `gorm:"primaryKey"`
	Phone    string
	NickName string
}

type repository struct {
	db            *gorm.DB
	profileOutbox bool
}

func (r repository) lookup(ctx context.Context, condition string, value any) (auth.Profile, error) {
	var result auth.Profile
	// Java's original schema permits NULL display fields.
	err := r.db.WithContext(ctx).Table(userTable).
		Select("id, COALESCE(nick_name, '') AS nick_name, COALESCE(icon, '') AS icon").
		Take(&result, condition, value).Error
	return result, err
}

func (r repository) findOrCreate(ctx context.Context, phone string) (auth.Profile, error) {
	result, err := r.lookup(ctx, "phone = ?", phone)
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return result, err
	}
	newAccount := account{Phone: phone, NickName: "user_" + rand.Text()}
	err = r.create(ctx, &newAccount)
	if err == nil {
		return auth.Profile{ID: newAccount.ID, NickName: newAccount.NickName}, nil
	}
	var duplicate *mysqldriver.MySQLError
	if errors.As(err, &duplicate) && duplicate.Number == 1062 {
		return r.lookup(ctx, "phone = ?", phone)
	}
	return auth.Profile{}, err
}

func (r repository) create(ctx context.Context, row *account) error {
	db := r.db.WithContext(ctx)
	if !r.profileOutbox {
		return db.Table(userTable).Create(row).Error
	}
	return db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Table(userTable).Create(row).Error; err != nil {
			return err
		}
		event := profileevent.Event{
			ID: rand.Text(), SchemaVersion: profileevent.SchemaVersion, Version: profileevent.InitialVersion,
			Trace: observability.TraceHeaders(ctx), OccurredAt: time.Now().UTC(), Profile: auth.Profile{ID: row.ID, NickName: row.NickName},
		}
		payload, err := json.Marshal(event)
		if err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO user_profile_outbox (event_id, user_id, profile_version, payload)
            VALUES (?, ?, ?, ?)`, event.ID, row.ID, event.Version, string(payload)).Error
	})
}
