package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"strings"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/social"
	"gorm.io/gorm"
)

func runReconciliation(ctx context.Context, db *gorm.DB, args []string) error {
	flags := flag.NewFlagSet("reconcile", flag.ContinueOnError)
	path := flags.String("snapshot", "", "User NDJSON export")
	digest := flags.String("sha256", "", "snapshot SHA-256")
	at := flags.String("snapshot-at", "", "RFC3339 snapshot start")
	repair := flags.Bool("repair", false, "apply missing and behind profiles")
	if err := flags.Parse(args); err != nil {
		return err
	}
	stamp, err := time.Parse(time.RFC3339, *at)
	if err != nil || flags.NArg() != 0 || *path == "" {
		return errors.New("snapshot, sha256 and snapshot-at are required")
	}
	input, err := os.Open(*path)
	if err != nil {
		return err
	}
	defer input.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, input); err != nil {
		return err
	}
	actual := hex.EncodeToString(hash.Sum(nil))
	if !strings.EqualFold(actual, *digest) {
		return errors.New("snapshot SHA-256 mismatch")
	}
	if _, err := input.Seek(0, io.SeekStart); err != nil {
		return err
	}
	result, err := social.ReconcileProfiles(ctx, db, input, *repair)
	if err != nil {
		return err
	}
	if *repair {
		data, err := json.Marshal(result)
		if err != nil {
			return err
		}
		if err := db.WithContext(ctx).Exec(`INSERT INTO social_profile_reconciliation_runs(snapshot_at,snapshot_sha256,result) VALUES (?,?,?)`, stamp.UTC(), actual, string(data)).Error; err != nil {
			return err
		}
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
