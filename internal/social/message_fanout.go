package social

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"
)

// The divisor is stored in migration 030. Changing it would move subscribers
// across live cursors and requires draining the old shards first.
const messageFanoutShards = 8

var errMessageFanoutConflict = errors.New("message fanout event ID reused with different payload")

// MySQL can render MOD as a function or as an infix percentage operator.
// Match whole operands so e.g. a different divisor cannot silently strand
// subscribers in a shard the Workers never visit.
const (
	shardUser    = `(user_id|\x60user_id\x60)`
	shardOperand = `(` + shardUser + `|\(\s*` + shardUser + `\s*\))`
	shardDivisor = `(8|\(\s*8\s*\))`
)

var shardExpression = regexp.MustCompile(`(?i)^(mod\s*\(\s*` + shardOperand + `\s*,\s*` + shardDivisor + `\s*\)|` +
	shardOperand + `\s*%\s*` + shardDivisor + `)$`)

func validMessageShard(extra, expression string) bool {
	switch strings.ToUpper(strings.TrimSpace(extra)) {
	case "VIRTUAL GENERATED", "STORED GENERATED":
	default:
		return false
	}
	expression = strings.TrimSpace(expression)
	for !shardExpression.MatchString(expression) {
		if len(expression) < 2 || expression[0] != '(' || expression[len(expression)-1] != ')' {
			return false
		}
		expression = strings.TrimSpace(expression[1 : len(expression)-1])
	}
	return true
}

type messageFanoutIndex struct {
	Name, ColumnList string
	NonUnique        int
}

var requiredMessageFanoutIndexes = [...]messageFanoutIndex{
	{"social_special_follows.idx_message_followers", "follow_user_id,message_shard,user_id,since_blog_id", 1},
	{"social_special_follows.idx_special_followers", "follow_user_id,user_id", 1},
	{"social_notifications.uk_receiver_event", "receiver_id,event_id", 0},
	{"social_message_fanout_jobs.PRIMARY", "event_id", 0},
	{"social_message_fanout_jobs.idx_message_pending", "completed_at,created_at", 1},
	{"social_message_fanout_shards.PRIMARY", "event_id,shard", 0},
	{"social_message_fanout_shards.idx_message_ready", "due_at,event_id,shard", 1},
}

func validateMessageFanoutIndexes(indexes []messageFanoutIndex) error {
	for _, want := range requiredMessageFanoutIndexes {
		if !slices.Contains(indexes, want) {
			return fmt.Errorf("missing or incompatible Social message index %s", want.Name)
		}
	}
	return nil
}

func checkMessageFanoutSchema(db *gorm.DB) error {
	var extra, expression string
	if err := db.Raw(`SELECT extra, generation_expression FROM information_schema.columns
		WHERE table_schema = DATABASE() AND table_name = 'social_special_follows' AND column_name = 'message_shard'`).
		Row().Scan(&extra, &expression); err != nil {
		return fmt.Errorf("check Social migration 030 message_shard: %w", err)
	}
	if !validMessageShard(extra, expression) {
		return errors.New("Social migration 030 requires message_shard generated as MOD(user_id, 8)")
	}
	var indexes []messageFanoutIndex
	if err := db.Raw(`SELECT CONCAT(table_name, '.', index_name) AS name, non_unique AS non_unique,
		GROUP_CONCAT(COALESCE(column_name, '') ORDER BY seq_in_index) AS column_list
		FROM information_schema.statistics AS idx
		WHERE table_schema = DATABASE() AND table_name IN ('social_special_follows', 'social_notifications',
			'social_message_fanout_jobs', 'social_message_fanout_shards')
		GROUP BY table_name, index_name, non_unique
		HAVING COUNT(*) = SUM(sub_part IS NULL AND idx.collation = 'A' AND is_visible = 'YES' AND index_type = 'BTREE')`).
		Scan(&indexes).Error; err != nil {
		return fmt.Errorf("check Social message indexes: %w", err)
	}
	return validateMessageFanoutIndexes(indexes)
}

// EnableMessageFanout runs once at dedicated Worker startup. Shared databases
// and disabled Workers never register the queue gauges or start the pollers.
func (s *Service) EnableMessageFanout(ctx context.Context) error {
	return s.EnableMessageFanoutWithPacing(ctx, false)
}

// EnableMessageFanoutWithPacing sets the per-instance scheduling policy before
// starting any pollers. Changing it does not reset due dates already in MySQL.
func (s *Service) EnableMessageFanoutWithPacing(ctx context.Context, pacing bool) error {
	if !s.profileProjection {
		return errors.New("message fanout requires Social profile projection")
	}
	db := s.db.WithContext(ctx)
	var shared bool
	if err := db.Raw(`SELECT EXISTS (SELECT 1 FROM information_schema.tables
		WHERE table_schema = DATABASE() AND table_name IN ('tb_user','tb_shop','seckill_orders'))`).Row().Scan(&shared); err != nil {
		return err
	}
	if shared {
		return errors.New("message fanout requires a separate Social database")
	}
	if err := CheckProfileProjection(ctx, db); err != nil {
		return err
	}
	if err := checkMessageFanoutSchema(db); err != nil {
		return err
	}
	for _, query := range []string{
		"SELECT event_id,sender_id,target_id,end_receiver,shard_count,created_at,remaining_shards,completed_at FROM social_message_fanout_jobs FORCE INDEX (idx_message_pending) LIMIT 0",
		"SELECT event_id,shard,last_receiver,due_at,attempts FROM social_message_fanout_shards FORCE INDEX (idx_message_ready) LIMIT 0",
		"SELECT follow_user_id,message_shard,user_id,since_blog_id FROM social_special_follows FORCE INDEX (idx_message_followers,idx_special_followers) LIMIT 0",
		"SELECT id,receiver_id,sender_id,target_id,type,event_id,is_read,created_at FROM social_notifications FORCE INDEX (uk_receiver_event) LIMIT 0",
	} {
		rows, err := db.Raw(query).Rows()
		if err != nil {
			return fmt.Errorf("check Social message migrations 029/030: %w", err)
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	pool, err := db.DB()
	if err != nil {
		return err
	}
	// A poller holds at most one connection, released before Redis I/O.
	s.messageFanoutPacing = pacing
	s.messageFanoutWorkers = 1
	if n := pool.Stats().MaxOpenConnections; n == 0 || n >= 8 {
		s.messageFanoutWorkers = 2
	}
	return nil
}

// EnqueueMessageFanout is the Kafka acknowledgement boundary. The unique job
// serializes redelivery, including an ambiguous commit or a completed event.
func (s *Service) EnqueueMessageFanout(ctx context.Context, event messageEvent) error {
	if s.messageFanoutWorkers == 0 {
		return errors.New("message fanout disabled")
	}
	if event.Type != "special_post" || !event.valid() {
		return errInvalidSocialEvent
	}
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// One indexed tail seek and a bounded probe for subscriber 257. A small
		// audience needs one asynchronous page, without seven empty transactions.
		// Replays keep the original watermark and layout even across the threshold.
		if err := tx.Exec(`INSERT INTO social_message_fanout_jobs
			(event_id,sender_id,target_id,end_receiver,shard_count,remaining_shards)
			SELECT ?,?,?,bounds.last_id,bounds.parts,bounds.parts FROM (
				SELECT COALESCE((SELECT user_id FROM social_special_follows FORCE INDEX (idx_special_followers)
					WHERE follow_user_id = ? ORDER BY user_id DESC LIMIT 1),0) AS last_id,
					IF((SELECT user_id FROM social_special_follows FORCE INDEX (idx_special_followers)
						WHERE follow_user_id = ? ORDER BY user_id LIMIT 1 OFFSET ?) IS NULL,1,?) AS parts
			) AS bounds WHERE TRUE ON DUPLICATE KEY UPDATE event_id = social_message_fanout_jobs.event_id`,
			event.EventID, event.SenderID, event.TargetID, event.SenderID, event.SenderID, messageBatchSize, messageFanoutShards).Error; err != nil {
			return err
		}
		// A no-op duplicate's RowsAffected depends on CLIENT_FOUND_ROWS.
		var sender, target uint64
		var count, remaining, shards int
		var done bool
		if err := tx.Raw(`SELECT sender_id,target_id,shard_count,remaining_shards,completed_at IS NOT NULL,
			(SELECT COUNT(*) FROM social_message_fanout_shards WHERE event_id = ?)
			FROM social_message_fanout_jobs WHERE event_id = ?`, event.EventID, event.EventID).
			Row().Scan(&sender, &target, &count, &remaining, &done, &shards); err != nil {
			return err
		}
		if (count != 1 && count != messageFanoutShards) || done != (remaining == 0) || remaining > count {
			return errors.New("invalid message fanout job state")
		}
		if shards != count && (shards != 0 || remaining != count) {
			return errors.New("incomplete message fanout shard set")
		}
		if sender != event.SenderID || target != event.TargetID {
			return errMessageFanoutConflict
		}
		if shards == count {
			return nil
		}
		rows := make([]map[string]any, count)
		for i := range rows {
			rows[i] = map[string]any{"event_id": event.EventID, "shard": i}
		}
		err := tx.Table("social_message_fanout_shards").Create(rows).Error
		if messageBenchEnabled && err == nil {
			traceMessageFanoutReady(ctx, event.EventID)
		}
		return err
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

type messageFanoutPage struct {
	EventID                      string
	Shard                        uint8
	After, Last                  uint64
	Viewers                      int
	Inserted, ShardDone, JobDone bool
	Started, Committed, Finished time.Time
	Claimed, Ready               time.Time // benchmark bounds inside the SQL transaction
	DelayUS                      int64
	DueUS, ClaimUS               int64 // same database clock as the eligibility predicate
	CacheErr                     error
	cacheTrace                   messageCacheTrace
}

type messageShard struct {
	EventID      string
	Shard        uint8
	LastReceiver uint64
	Attempts     uint8
}

func messagePageCursor(after, end uint64, viewers []uint64) (uint64, bool) {
	if len(viewers) == 0 {
		return after, true
	}
	last := viewers[len(viewers)-1]
	return last, len(viewers) < messageBatchSize || last == end
}

// Space large jobs across commits without retaining a lock or tying up a
// poller. Initial pages are immediately eligible. The retry clock is separate.
func (s *Service) messagePageDelay(count int, shard uint8, done bool) time.Duration {
	if !s.messageFanoutPacing || done || count != messageFanoutShards {
		return 0
	}
	return time.Duration(180+40*int(shard)/(messageFanoutShards-1)) * time.Millisecond
}

// Each invocation owns exactly one page. READ COMMITTED avoids next-key locks
// on the ready queue. Advancing due_at rotates all available shards and jobs.
func (s *Service) messageFanoutStep(ctx context.Context) (messageFanoutPage, error) {
	p := messageFanoutPage{Started: time.Now()}
	var task messageShard
	var target uint64
	var viewers []uint64
	var inserted, shardDone, jobDone bool
	operation, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := s.db.WithContext(operation).Transaction(func(tx *gorm.DB) error {
		columns := "event_id,shard,last_receiver,attempts"
		dest := []any{&task.EventID, &task.Shard, &task.LastReceiver, &task.Attempts}
		if messageBenchEnabled {
			columns += ",TIMESTAMPDIFF(MICROSECOND,'1970-01-01',due_at),TIMESTAMPDIFF(MICROSECOND,'1970-01-01',CURRENT_TIMESTAMP(6))"
			dest = append(dest, &p.DueUS, &p.ClaimUS)
		}
		err := tx.Raw(`SELECT ` + columns + ` FROM social_message_fanout_shards
			FORCE INDEX (idx_message_ready) WHERE due_at <= CURRENT_TIMESTAMP(6)
			ORDER BY due_at,event_id,shard LIMIT 1 FOR UPDATE SKIP LOCKED`).
			Row().Scan(dest...)
		if errors.Is(err, sql.ErrNoRows) {
			return gorm.ErrRecordNotFound
		}
		if err != nil {
			return err
		}
		p.EventID, p.Shard, p.After, p.Last = task.EventID, task.Shard, task.LastReceiver, task.LastReceiver
		if messageBenchEnabled {
			p.Claimed = time.Now()
		}
		event := messageEvent{EventID: task.EventID, Type: "special_post"}
		var end uint64
		var count int
		if err := tx.Raw(`SELECT sender_id,target_id,end_receiver,shard_count FROM social_message_fanout_jobs
			WHERE event_id = ? AND completed_at IS NULL`, task.EventID).Row().Scan(&event.SenderID, &event.TargetID, &end, &count); err != nil {
			return err
		}
		target = event.TargetID
		// Page through ALL subscriptions, even if every one has since renewed.
		// The covering range limits the read to 256. Hold the current subscriptions
		// stable across the eligibility check and notification insert.
		var query *gorm.DB
		switch {
		case count == 1 && task.Shard == 0:
			query = tx.Raw(`SELECT user_id FROM social_special_follows FORCE INDEX (idx_special_followers)
				WHERE follow_user_id = ? AND user_id > ? AND user_id <= ? ORDER BY user_id LIMIT ? FOR SHARE`,
				event.SenderID, p.After, end, messageBatchSize)
		case count == messageFanoutShards && task.Shard < messageFanoutShards:
			query = tx.Raw(`SELECT user_id FROM social_special_follows FORCE INDEX (idx_message_followers)
				WHERE follow_user_id = ? AND message_shard = ? AND user_id > ? AND user_id <= ?
				ORDER BY user_id LIMIT ? FOR SHARE`, event.SenderID, task.Shard, p.After, end, messageBatchSize)
		default:
			return errors.New("invalid message fanout shard layout")
		}
		if err := query.Scan(&viewers).Error; err != nil {
			return err
		}
		if len(viewers) > 0 {
			inserted, err = insertSpecialMessages(tx, event, viewers)
			if err != nil {
				return err
			}
		}
		var last uint64
		last, shardDone = messagePageCursor(p.After, end, viewers)
		p.DelayUS = s.messagePageDelay(count, task.Shard, shardDone).Microseconds()
		update := tx.Exec(`UPDATE social_message_fanout_shards SET last_receiver = ?, attempts = 0,
			due_at = IF(?, NULL, TIMESTAMPADD(MICROSECOND, ?, CURRENT_TIMESTAMP(6)))
			WHERE event_id = ? AND shard = ?`, last, shardDone, p.DelayUS, task.EventID, task.Shard)
		if update.Error != nil {
			return update.Error
		}
		if update.RowsAffected != 1 {
			return errors.New("message shard did not advance")
		}
		if !shardDone {
			if messageBenchEnabled {
				p.Ready = time.Now()
			}
			return nil
		}
		var remaining int
		if err := tx.Raw(`SELECT remaining_shards FROM social_message_fanout_jobs
			WHERE event_id = ? AND remaining_shards > 0 FOR UPDATE`, task.EventID).Row().Scan(&remaining); err != nil {
			return err
		}
		jobDone = remaining == 1
		err = tx.Exec(`UPDATE social_message_fanout_jobs SET remaining_shards = ?,
			completed_at = IF(?, CURRENT_TIMESTAMP(6), NULL) WHERE event_id = ?`, remaining-1, jobDone, task.EventID).Error
		if messageBenchEnabled && err == nil {
			p.Ready = time.Now()
		}
		return err
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	cancel()
	if err != nil {
		if p.EventID != "" && ctx.Err() == nil {
			err = errors.Join(err, s.deferMessageShard(ctx, task))
		}
		p.Finished = time.Now()
		return p, err
	}
	p.Committed = time.Now()
	p.Viewers, p.Inserted, p.ShardDone, p.JobDone = len(viewers), inserted, shardDone, jobDone
	if p.Viewers > 0 {
		p.Last = viewers[p.Viewers-1]
	}
	if inserted {
		p.CacheErr = s.invalidateMessagePageTraced(ctx, viewers, &p)
	}
	p.Finished = time.Now()
	if messageBenchEnabled && p.CacheErr != nil {
		p.inspectInvalidation(ctx, s, viewers, target)
	}
	return p, nil
}

// A crash leaves an immediately claimable page. On a known failure, back off
// only if no other Worker has since advanced, completed or rescheduled it.
func (s *Service) deferMessageShard(ctx context.Context, task messageShard) error {
	op, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	delay := 1 << min(task.Attempts, 6)
	return s.db.WithContext(op).Exec(`UPDATE social_message_fanout_shards
		SET due_at = TIMESTAMPADD(SECOND, ?, CURRENT_TIMESTAMP(6)), attempts = LEAST(attempts + 1, 255)
		WHERE event_id = ? AND shard = ? AND last_receiver = ? AND attempts = ? AND due_at IS NOT NULL`,
		delay, task.EventID, task.Shard, task.LastReceiver, task.Attempts).Error
}

func (s *Service) messageFanoutWorker(ctx context.Context, worker int) {
	var bench *messageFanoutBench
	if messageBenchEnabled {
		bench = startMessageFanoutBench(worker, s.messageFanoutPacing)
		defer bench.stop()
	}
	for ctx.Err() == nil {
		page, err := s.messageFanoutStep(ctx)
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			bench.page(page, err)
			if err == nil {
				continue
			}
			if ctx.Err() == nil {
				s.logger.Warn("retry message fanout page", "shard", page.Shard, "error", err)
			}
		}
		wait(ctx, 100*time.Millisecond)
	}
}
