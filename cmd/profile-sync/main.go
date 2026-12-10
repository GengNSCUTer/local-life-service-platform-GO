package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/social"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/user"
	"github.com/segmentio/kafka-go"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) (runErr error) {
	if len(args) == 0 {
		return errors.New("usage: profile-sync {export|import|check|reconcile|review}")
	}
	cfg := config.Load()
	db, pool, err := database.Open(cfg.MySQLConfig())
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, pool.Close()) }()
	var count int
	switch args[0] {
	case "export":
		flags := flag.NewFlagSet("export", flag.ContinueOnError)
		id := flags.Uint64("user-id", 0, "optional user ID")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if flags.NArg() != 0 {
			return errors.New("unexpected export arguments")
		}
		if *id > 0 {
			return user.ExportProfile(ctx, db, os.Stdout, *id)
		}
		count, err = user.ExportProfiles(ctx, db, os.Stdout)
	case "import":
		count, err = social.ImportProfiles(ctx, db, os.Stdin)
	case "check":
		count, err = social.CheckProfiles(ctx, db, os.Stdin)
	case "reconcile":
		return runReconciliation(ctx, db, args[1:])
	case "review":
		flags := flag.NewFlagSet("review", flag.ContinueOnError)
		id := flags.Uint64("id", 0, "failure ID")
		userID := flags.Uint64("user-id", 0, "user ID with reconciliation drift")
		operator := flags.String("operator", "", "review operator")
		reason := flags.String("reason", "", "review reason")
		repair := flags.Bool("repair", false, "read one authoritative profile from stdin")
		verify := flags.Bool("verify-source", false, "verify the digest at the original Kafka offset")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if (*id == 0) == (*userID == 0) || flags.NArg() != 0 {
			return errors.New("review requires exactly one of --id or --user-id")
		}
		if *userID > 0 {
			if !*repair || *verify {
				return errors.New("review by user ID requires --repair and an authoritative profile on stdin")
			}
			var authority profileevent.Profile
			if err := json.NewDecoder(os.Stdin).Decode(&authority); err != nil {
				return err
			}
			if authority.ID != *userID {
				return errors.New("authority does not match the affected user")
			}
			return social.ReviewProfileDrift(ctx, db, authority, strings.TrimSpace(*operator), strings.TrimSpace(*reason))
		}
		failure, err := social.GetProfileFailure(ctx, db, *id)
		if err != nil {
			return err
		}
		if *verify {
			if err := verifyProfileSource(ctx, cfg.KafkaBrokers, failure); err != nil {
				return err
			}
		}
		if !*repair && *operator == "" && *reason == "" {
			return json.NewEncoder(os.Stdout).Encode(failure)
		}
		var authority *profileevent.Profile
		if *repair {
			decoder := json.NewDecoder(os.Stdin)
			authority = &profileevent.Profile{}
			if err := decoder.Decode(authority); err != nil {
				return err
			}
		}
		return social.ReviewProfileFailure(ctx, db, *id, strings.TrimSpace(*operator), strings.TrimSpace(*reason), authority)
	default:
		return errors.New("use profile-sync export, import, check, reconcile or review")
	}
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "%s: %d public profiles\n", args[0], count)
	return nil
}

func verifyProfileSource(ctx context.Context, brokers []string, failure social.ProfileFailure) error {
	if len(brokers) == 0 {
		return errors.New("Kafka broker required")
	}
	operation, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: failure.Topic, Partition: failure.KafkaPartition, MaxWait: time.Second})
	defer reader.Close()
	if err := reader.SetOffset(failure.KafkaOffset); err != nil {
		return err
	}
	msg, err := reader.FetchMessage(operation)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(msg.Value)
	if msg.Offset != failure.KafkaOffset || !bytes.Equal(digest[:], failure.Digest) {
		return errors.New("source offset or payload digest differs")
	}
	return nil
}
