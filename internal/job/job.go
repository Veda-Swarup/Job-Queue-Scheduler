// Package job contains all job-queue logic: enqueueing, atomic claiming,
// heartbeating, reaping stale jobs, completing, and failing with retry/DLQ.
package job

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Job mirrors a row from the jobs table.
type Job struct {
	ID          int64
	QueueName   string
	Payload     []byte
	Status      string
	Priority    int
	RunAt       time.Time
	Attempts    int
	MaxAttempts int
	LockedBy    *string // nullable
	LockVersion int
	LastError   *string // nullable
	CreatedAt   time.Time
}

// EnqueueParams holds the fields a caller can set when submitting a job.
// Fields left at their zero value fall back to the database column defaults.
type EnqueueParams struct {
	QueueName   string
	Payload     []byte
	Priority    int
	RunAt       *time.Time // nil → run immediately (db default: now())
	MaxAttempts int        // 0 → db default (5)
}

// Enqueue inserts a new job row and returns the assigned ID. Step 3.
func Enqueue(ctx context.Context, pool *pgxpool.Pool, p EnqueueParams) (int64, error) {
	if len(p.Payload) == 0 {
		return 0, fmt.Errorf("payload must not be empty")
	}
	if p.QueueName == "" {
		p.QueueName = "default"
	}

	// Build the INSERT dynamically only for optional columns that were set,
	// letting the database apply its own defaults otherwise.
	var id int64
	switch {
	case p.RunAt != nil && p.MaxAttempts > 0:
		err := pool.QueryRow(ctx, `
			INSERT INTO jobs (queue_name, payload, priority, run_at, max_attempts)
			VALUES ($1, $2, $3, $4, $5)
			RETURNING id`,
			p.QueueName, p.Payload, p.Priority, *p.RunAt, p.MaxAttempts,
		).Scan(&id)
		return id, err

	case p.RunAt != nil:
		err := pool.QueryRow(ctx, `
			INSERT INTO jobs (queue_name, payload, priority, run_at)
			VALUES ($1, $2, $3, $4)
			RETURNING id`,
			p.QueueName, p.Payload, p.Priority, *p.RunAt,
		).Scan(&id)
		return id, err

	case p.MaxAttempts > 0:
		err := pool.QueryRow(ctx, `
			INSERT INTO jobs (queue_name, payload, priority, max_attempts)
			VALUES ($1, $2, $3, $4)
			RETURNING id`,
			p.QueueName, p.Payload, p.Priority, p.MaxAttempts,
		).Scan(&id)
		return id, err

	default:
		err := pool.QueryRow(ctx, `
			INSERT INTO jobs (queue_name, payload, priority)
			VALUES ($1, $2, $3)
			RETURNING id`,
			p.QueueName, p.Payload, p.Priority,
		).Scan(&id)
		return id, err
	}
}

// Claim atomically selects and locks the highest-priority pending job in the
// given queue whose run_at <= now(), marking it running and incrementing
// lock_version (the fencing token). Returns nil, nil when no job is available.
//
// The CTE collapses the select and update into one atomic statement —
// no TOCTOU gap between checking availability and claiming. Step 4.
func Claim(ctx context.Context, pool *pgxpool.Pool, queueName, workerID string) (*Job, error) {
	row := pool.QueryRow(ctx, `
		WITH next_job AS (
			SELECT id FROM jobs
			WHERE  status     = 'pending'
			  AND  run_at    <= now()
			  AND  queue_name = $1
			ORDER BY priority DESC, run_at ASC
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		UPDATE jobs
		SET    status         = 'running',
		       locked_by      = $2,
		       locked_at      = now(),
		       last_heartbeat = now(),
		       lock_version   = lock_version + 1,
		       attempts       = attempts + 1
		FROM   next_job
		WHERE  jobs.id = next_job.id
		RETURNING
		    jobs.id, jobs.queue_name, jobs.payload, jobs.status,
		    jobs.priority, jobs.run_at, jobs.attempts, jobs.max_attempts,
		    jobs.locked_by, jobs.lock_version, jobs.last_error, jobs.created_at`,
		queueName, workerID,
	)

	j := &Job{}
	err := row.Scan(
		&j.ID, &j.QueueName, &j.Payload, &j.Status,
		&j.Priority, &j.RunAt, &j.Attempts, &j.MaxAttempts,
		&j.LockedBy, &j.LockVersion, &j.LastError, &j.CreatedAt,
	)
	if err == pgx.ErrNoRows {
		return nil, nil // queue is empty right now
	}
	if err != nil {
		return nil, fmt.Errorf("claim: %w", err)
	}
	return j, nil

}

// Heartbeat refreshes last_heartbeat so the reaper knows this worker is alive.
// The lock_version guard means a heartbeat from a zombie worker whose job has
// already been reclaimed is silently ignored. Step 6 + 7.
func Heartbeat(ctx context.Context, pool *pgxpool.Pool, jobID int64, lockVersion int) error {
	_, err := pool.Exec(ctx, `
		UPDATE jobs
		SET    last_heartbeat = now()
		WHERE  id           = $1
		  AND  lock_version = $2
		  AND  status       = 'running'`,
		jobID, lockVersion,
	)
	return err
}

// Complete marks a job done. If the lock_version no longer matches (i.e. the
// reaper reclaimed and re-claimed this job), the write matches zero rows and
// safely no-ops — the fencing token prevents zombie corruption. Step 7.
func Complete(ctx context.Context, pool *pgxpool.Pool, jobID int64, lockVersion int) error {
	_, err := pool.Exec(ctx, `
		UPDATE jobs
		SET    status = 'done'
		WHERE  id           = $1
		  AND  lock_version = $2
		  AND  status       = 'running'`,
		jobID, lockVersion,
	)
	if err != nil {
		return fmt.Errorf("complete job %d: %w", jobID, err)
	}
	return nil
}

// Fail handles a failed job execution.
//   - If attempts < max_attempts: reset to 'pending' with a run_at in the
//     future computed by exponential backoff + full jitter (Step 8).
//   - If attempts >= max_attempts: move to 'dead' (DLQ). The row is preserved
//     with last_error so a human can inspect and replay if needed (Step 8).
//
// The lock_version guard applies here too — a stale worker's Fail call for an
// already-reclaimed job no-ops instead of corrupting state (Step 7).
func Fail(ctx context.Context, pool *pgxpool.Pool, j *Job, jobErr error) error {
	errMsg := jobErr.Error()

	if j.Attempts >= j.MaxAttempts {
		_, err := pool.Exec(ctx, `
			UPDATE jobs
			SET    status     = 'dead',
			       last_error = $1
			WHERE  id           = $2
			  AND  lock_version = $3
			  AND  status       = 'running'`,
			errMsg, j.ID, j.LockVersion,
		)
		return err
	}

	// Exponential backoff with full jitter.
	// delay is drawn uniformly from [0, base * 2^(attempts-1)] seconds, capped at 10 min.
	// Full jitter (vs. "equal jitter") spreads retries most aggressively, which
	// best prevents thundering herds when many jobs fail simultaneously.
	base := 5.0
	maxDelay := base * pow2(float64(j.Attempts-1))
	if maxDelay > 600 {
		maxDelay = 600
	}
	jitter := rand.Float64() * maxDelay // #nosec G404
	retryAt := time.Now().Add(time.Duration(jitter * float64(time.Second)))

	_, err := pool.Exec(ctx, `
		UPDATE jobs
		SET    status     = 'pending',
		       run_at     = $1,
		       last_error = $2,
		       locked_by  = NULL,
		       locked_at  = NULL
		WHERE  id           = $3
		  AND  lock_version = $4
		  AND  status       = 'running'`,
		retryAt, errMsg, j.ID, j.LockVersion,
	)
	return err
}

// Reap invalidates stale claims and returns jobs with attempts remaining to
// pending. Jobs that have exhausted their attempts enter the dead-letter queue.
// Running the same UPDATE on multiple worker processes simultaneously is safe —
// once one process's update lands, the row no longer matches the WHERE clause
// for any subsequent process. No leader election needed. Step 6.
func Reap(ctx context.Context, pool *pgxpool.Pool, staleAfter time.Duration) (int64, error) {
	tag, err := pool.Exec(ctx, `
		UPDATE jobs
		SET    status       = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'pending' END,
		       last_error   = 'worker heartbeat expired',
		       lock_version = lock_version + 1,
		       locked_by    = NULL,
		       locked_at    = NULL
		WHERE  status         = 'running'
		  AND  last_heartbeat < now() - $1::interval`,
		staleAfter.String(),
	)
	if err != nil {
		return 0, fmt.Errorf("reap: %w", err)
	}
	return tag.RowsAffected(), nil
}

// QueueStats holds aggregate counts for a queue, used by the /stats endpoint.
type QueueStats struct {
	Pending int64 `json:"pending"`
	Running int64 `json:"running"`
	Done    int64 `json:"done"`
	Dead    int64 `json:"dead"`
	Total   int64 `json:"total"`
}

// Stats returns aggregate job counts grouped by status for the given queue.
// If queueName is empty, counts across all queues.
func Stats(ctx context.Context, pool *pgxpool.Pool, queueName string) (*QueueStats, error) {
	var query string
	var args []any

	if queueName != "" {
		query = `SELECT status, count(*) FROM jobs WHERE queue_name = $1 GROUP BY status`
		args = []any{queueName}
	} else {
		query = `SELECT status, count(*) FROM jobs GROUP BY status`
	}

	rows, err := pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("stats: %w", err)
	}
	defer rows.Close()

	s := &QueueStats{}
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			return nil, fmt.Errorf("stats scan: %w", err)
		}
		switch status {
		case "pending":
			s.Pending = count
		case "running":
			s.Running = count
		case "done":
			s.Done = count
		case "dead":
			s.Dead = count
		}
		s.Total += count
	}
	return s, rows.Err()
}

// GetByID returns a single job by ID, or nil if not found.
func GetByID(ctx context.Context, pool *pgxpool.Pool, id int64) (*Job, error) {
	row := pool.QueryRow(ctx, `
		SELECT id, queue_name, payload, status, priority, run_at,
		       attempts, max_attempts, locked_by, lock_version,
		       last_error, created_at
		FROM jobs WHERE id = $1`, id)

	j := &Job{}
	err := row.Scan(
		&j.ID, &j.QueueName, &j.Payload, &j.Status,
		&j.Priority, &j.RunAt, &j.Attempts, &j.MaxAttempts,
		&j.LockedBy, &j.LockVersion, &j.LastError, &j.CreatedAt,
	)
	if err == pgx.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get job %d: %w", id, err)
	}
	return j, nil
}

// ReplayDead re-enqueues a dead job by resetting it to pending with attempt
// counters cleared. Returns the job ID, or 0 if the job was not in dead status.
func ReplayDead(ctx context.Context, pool *pgxpool.Pool, id int64) (int64, error) {
	var jobID int64
	err := pool.QueryRow(ctx, `
		UPDATE jobs
		SET    status     = 'pending',
		       attempts   = 0,
		       locked_by  = NULL,
		       locked_at  = NULL,
		       last_error = NULL,
		       run_at     = now()
		WHERE  id     = $1
		  AND  status = 'dead'
		RETURNING id`, id).Scan(&jobID)
	if err == pgx.ErrNoRows {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("replay job %d: %w", id, err)
	}
	return jobID, nil
}

// CompletedTotal counts committed completions since the metrics migration.
func CompletedTotal(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	var total int64
	err := pool.QueryRow(ctx, `
		SELECT COALESCE(SUM(total), 0)::bigint FROM job_completion_counts`).Scan(&total)
	return total, err
}

// WorkerUtilization returns a map of worker_id → number of jobs currently
// running. Used by /metrics to expose per-worker utilization.
func WorkerUtilization(ctx context.Context, pool *pgxpool.Pool) (map[string]int64, error) {
	rows, err := pool.Query(ctx, `
		SELECT locked_by, count(*)
		FROM   jobs
		WHERE  status = 'running' AND locked_by IS NOT NULL
		GROUP BY locked_by`)
	if err != nil {
		return nil, fmt.Errorf("worker utilization: %w", err)
	}
	defer rows.Close()

	util := make(map[string]int64)
	for rows.Next() {
		var worker string
		var count int64
		if err := rows.Scan(&worker, &count); err != nil {
			return nil, fmt.Errorf("worker utilization scan: %w", err)
		}
		util[worker] = count
	}
	return util, rows.Err()
}

// pow2 returns 2^n (integer exponent, float result).
func pow2(n float64) float64 {
	r := 1.0
	for i := 0.0; i < n; i++ {
		r *= 2
	}
	return r
}
