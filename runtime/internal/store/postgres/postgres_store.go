// Package postgres implements store.RunStore using database/sql against PostgreSQL 16,
// enforcing atomic lease takeover, atomic tool claiming, boundary sanitization, and
// in-transaction ownership locking per ADR-0003 and ADR-0005.
package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
)

// Store implements store.RunStore backed by PostgreSQL.
type Store struct {
	db *sql.DB
}

// New constructs a PostgreSQL-backed RunStore using an opened *sql.DB connection pool.
func New(db *sql.DB) *Store {
	return &Store{db: db}
}

func (s *Store) CreateRun(ctx context.Context, in store.CreateRunInput) (domain.Run, bool, error) {
	sanitizedInput := domain.SanitizeJSONObject(in.InputPayload)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.Run{}, false, err
	}
	defer func() { _ = tx.Rollback() }()

	if in.IdempotencyKey != "" {
		existing, err := scanRun(tx.QueryRowContext(ctx, `
			SELECT id, tenant_id, thread_id, trace_id, COALESCE(idempotency_key, ''),
			       status, COALESCE(lease_owner, ''), lease_expires_at, fencing_token,
			       last_event_seq, COALESCE(parent_run_id::text, ''), COALESCE(forked_from_checkpoint_id::text, ''),
			       COALESCE(model_id, ''), COALESCE(prompt_version, ''), COALESCE(pricing_version, ''),
			       input_payload, output_payload, COALESCE(error_message, ''),
			       created_at, updated_at, completed_at
			FROM runs
			WHERE tenant_id = $1 AND idempotency_key = $2
		`, in.TenantID, in.IdempotencyKey))
		if err == nil {
			return existing, false, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return domain.Run{}, false, err
		}
	}

	run, err := scanRun(tx.QueryRowContext(ctx, `
		INSERT INTO runs (
			tenant_id, thread_id, trace_id, idempotency_key, status,
			fencing_token, last_event_seq, parent_run_id, forked_from_checkpoint_id,
			model_id, prompt_version, pricing_version, input_payload
		)
		VALUES (
			$1, $2, $3, NULLIF($4, ''), 'queued',
			0, 1, NULLIF($5, '')::uuid, NULLIF($6, '')::uuid,
			NULLIF($7, ''), NULLIF($8, ''), NULLIF($9, ''), $10::jsonb
		)
		ON CONFLICT (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL
		DO NOTHING
		RETURNING id, tenant_id, thread_id, trace_id, COALESCE(idempotency_key, ''),
		          status, COALESCE(lease_owner, ''), lease_expires_at, fencing_token,
		          last_event_seq, COALESCE(parent_run_id::text, ''), COALESCE(forked_from_checkpoint_id::text, ''),
		          COALESCE(model_id, ''), COALESCE(prompt_version, ''), COALESCE(pricing_version, ''),
		          input_payload, output_payload, COALESCE(error_message, ''),
		          created_at, updated_at, completed_at
	`, in.TenantID, in.ThreadID, in.TraceID, in.IdempotencyKey,
		in.ParentRunID, in.ForkedFromCheckpointID,
		in.ModelID, in.PromptVersion, in.PricingVersion, string(sanitizedInput)))
	if errors.Is(err, sql.ErrNoRows) && in.IdempotencyKey != "" {
		existing, fetchErr := scanRun(tx.QueryRowContext(ctx, `
			SELECT id, tenant_id, thread_id, trace_id, COALESCE(idempotency_key, ''),
			       status, COALESCE(lease_owner, ''), lease_expires_at, fencing_token,
			       last_event_seq, COALESCE(parent_run_id::text, ''), COALESCE(forked_from_checkpoint_id::text, ''),
			       COALESCE(model_id, ''), COALESCE(prompt_version, ''), COALESCE(pricing_version, ''),
			       input_payload, output_payload, COALESCE(error_message, ''),
			       created_at, updated_at, completed_at
			FROM runs
			WHERE tenant_id = $1 AND idempotency_key = $2
		`, in.TenantID, in.IdempotencyKey))
		if fetchErr != nil {
			return domain.Run{}, false, fetchErr
		}
		return existing, false, nil
	}
	if err != nil {
		return domain.Run{}, false, err
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO events (run_id, seq, event_type, fencing_token, payload)
		VALUES ($1, 1, 'run_queued', 0, '{}'::jsonb)
	`, run.ID); err != nil {
		return domain.Run{}, false, err
	}

	if err := tx.Commit(); err != nil {
		return domain.Run{}, false, err
	}
	return run, true, nil
}

func (s *Store) AcquireOrTakeoverLease(ctx context.Context, workerID string, leaseTTL time.Duration) (*store.LeaseAcquisition, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var candidateID string
	var expectedToken int64
	err = tx.QueryRowContext(ctx, `
		SELECT id, fencing_token
		FROM runs
		WHERE status = 'queued'
		   OR (status = 'running' AND lease_expires_at < NOW())
		ORDER BY created_at ASC
		FOR UPDATE SKIP LOCKED
		LIMIT 1
	`).Scan(&candidateID, &expectedToken)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNoRunnableWork
	}
	if err != nil {
		return nil, err
	}

	ttlMillis := leaseTTL.Milliseconds()
	if ttlMillis <= 0 {
		ttlMillis = 1000
	}

	run, err := scanRun(tx.QueryRowContext(ctx, `
		UPDATE runs
		SET lease_owner = $1,
		    lease_expires_at = NOW() + ($2 * INTERVAL '1 millisecond'),
		    fencing_token = fencing_token + 1,
		    status = 'running',
		    last_event_seq = last_event_seq + 1,
		    updated_at = NOW()
		WHERE id = $3
		  AND fencing_token = $4
		  AND (
		    status = 'queued'
		    OR (status = 'running' AND lease_expires_at < NOW())
		  )
		RETURNING id, tenant_id, thread_id, trace_id, COALESCE(idempotency_key, ''),
		          status, COALESCE(lease_owner, ''), lease_expires_at, fencing_token,
		          last_event_seq, COALESCE(parent_run_id::text, ''), COALESCE(forked_from_checkpoint_id::text, ''),
		          COALESCE(model_id, ''), COALESCE(prompt_version, ''), COALESCE(pricing_version, ''),
		          input_payload, output_payload, COALESCE(error_message, ''),
		          created_at, updated_at, completed_at
	`, workerID, ttlMillis, candidateID, expectedToken))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNoRunnableWork
	}
	if err != nil {
		return nil, err
	}

	payload := domain.SanitizeEventPayload(
		domain.EventLeaseAcquired,
		domain.RedactPayload(map[string]any{"lease_ttl_ms": ttlMillis}),
	)
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO events (run_id, seq, event_type, worker_id, fencing_token, payload)
		VALUES ($1, $2, 'lease_acquired', $3, $4, $5::jsonb)
	`, run.ID, run.LastEventSeq, workerID, run.FencingToken, string(payload)); err != nil {
		return nil, err
	}

	events, err := queryEvents(ctx, tx, run.ID)
	if err != nil {
		return nil, err
	}

	latestCkpt, err := queryLatestCheckpoint(ctx, tx, run.ID)
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return &store.LeaseAcquisition{
		Run:          run,
		Events:       events,
		LatestCkpt:   latestCkpt,
		FencingToken: run.FencingToken,
	}, nil
}

func (s *Store) RenewLease(ctx context.Context, runID, workerID string, fencingToken int64, leaseTTL time.Duration) error {
	ttlMillis := leaseTTL.Milliseconds()
	if ttlMillis <= 0 {
		ttlMillis = 1000
	}

	res, err := s.db.ExecContext(ctx, `
		UPDATE runs
		SET lease_expires_at = NOW() + ($1 * INTERVAL '1 millisecond'),
		    updated_at = NOW()
		WHERE id = $2
		  AND status = 'running'
		  AND lease_owner = $3
		  AND fencing_token = $4
	`, ttlMillis, runID, workerID, fencingToken)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return domain.ErrLeaseLost
	}
	return nil
}

func (s *Store) ClaimOrLoadToolCall(ctx context.Context, req store.ClaimToolCallRequest) (*store.ToolClaimResult, error) {
	if req.IdempotencyKey == "" {
		return nil, errors.New("tool claim requires non-empty idempotency_key")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	// Lock the run row and verify ownership before inspecting or claiming the tool operation.
	var status, owner string
	var token, lastSeq int64
	err = tx.QueryRowContext(ctx, `
		SELECT status, COALESCE(lease_owner, ''), fencing_token, last_event_seq
		FROM runs
		WHERE id = $1
		FOR UPDATE
	`, req.RunID).Scan(&status, &owner, &token, &lastSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if domain.RunStatus(status) != domain.RunStatusRunning || owner != req.WorkerID || token != req.FencingToken {
		return nil, domain.ErrLeaseLost
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT id, run_id::text, seq, event_type, COALESCE(step_name, ''),
		       COALESCE(worker_id, ''), fencing_token, COALESCE(idempotency_key, ''),
		       COALESCE(tool_capability, ''), payload, created_at
		FROM events
		WHERE run_id = $1
		  AND idempotency_key = $2
		  AND event_type IN ('tool_call_started', 'tool_call_completed')
		ORDER BY seq ASC
	`, req.RunID, req.IdempotencyKey)
	if err != nil {
		return nil, err
	}

	var startedEv, completedEv *domain.Event
	for rows.Next() {
		var ev domain.Event
		var capStr string
		if scanErr := rows.Scan(&ev.ID, &ev.RunID, &ev.Seq, &ev.EventType, &ev.StepName,
			&ev.WorkerID, &ev.FencingToken, &ev.IdempotencyKey, &capStr, &ev.Payload, &ev.CreatedAt); scanErr != nil {
			_ = rows.Close()
			return nil, scanErr
		}
		ev.ToolCapability = domain.ToolCapability(capStr)
		if ev.EventType == domain.EventToolCallStarted && startedEv == nil {
			c := ev
			startedEv = &c
		}
		if ev.EventType == domain.EventToolCallCompleted && completedEv == nil {
			c := ev
			completedEv = &c
		}
	}
	if closeErr := rows.Err(); closeErr != nil {
		_ = rows.Close()
		return nil, closeErr
	}
	_ = rows.Close()

	if completedEv != nil {
		return &store.ToolClaimResult{
			Status:       store.ToolClaimCompleted,
			StartedEvent: startedEv,
			Receipt:      extractReceipt(completedEv.Payload),
			LastEventSeq: lastSeq,
		}, nil
	}
	if startedEv != nil {
		return &store.ToolClaimResult{
			Status:       store.ToolClaimAlreadyStarted,
			StartedEvent: startedEv,
			LastEventSeq: lastSeq,
		}, nil
	}

	nextSeq := lastSeq + 1
	sanitizedPayload := domain.SanitizeEventPayload(domain.EventToolCallStarted, req.Payload)
	var evID int64
	var createdAt time.Time
	err = tx.QueryRowContext(ctx, `
		INSERT INTO events (
			run_id, seq, event_type, step_name, worker_id,
			fencing_token, idempotency_key, tool_capability, payload
		)
		VALUES ($1, $2, 'tool_call_started', NULLIF($3, ''), $4, $5, $6, NULLIF($7, ''), $8::jsonb)
		RETURNING id, created_at
	`, req.RunID, nextSeq, req.StepName, req.WorkerID, req.FencingToken,
		req.IdempotencyKey, string(req.Capability), string(sanitizedPayload)).Scan(&evID, &createdAt)
	if err != nil {
		return nil, err
	}

	ttlMillis := req.LeaseTTL.Milliseconds()
	res, err := tx.ExecContext(ctx, `
		UPDATE runs
		SET last_event_seq = $1,
		    lease_expires_at = CASE
		        WHEN $2 > 0 THEN NOW() + ($2 * INTERVAL '1 millisecond')
		        ELSE lease_expires_at
		    END,
		    updated_at = NOW()
		WHERE id = $3
		  AND status = 'running'
		  AND lease_owner = $4
		  AND fencing_token = $5
	`, nextSeq, ttlMillis, req.RunID, req.WorkerID, req.FencingToken)
	if err != nil {
		return nil, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return nil, err
	}
	if affected == 0 {
		return nil, domain.ErrLeaseLost
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return &store.ToolClaimResult{
		Status: store.ToolClaimAcquired,
		StartedEvent: &domain.Event{
			ID:             evID,
			RunID:          req.RunID,
			Seq:            nextSeq,
			EventType:      domain.EventToolCallStarted,
			StepName:       req.StepName,
			WorkerID:       req.WorkerID,
			FencingToken:   req.FencingToken,
			IdempotencyKey: req.IdempotencyKey,
			ToolCapability: req.Capability,
			Payload:        sanitizedPayload,
			CreatedAt:      createdAt,
		},
		LastEventSeq: nextSeq,
	}, nil
}

func (s *Store) CommitTransaction(ctx context.Context, req store.CommitRequest) (*store.CommitResult, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var status, owner string
	var token, lastSeq int64
	var threadID string
	err = tx.QueryRowContext(ctx, `
		SELECT status, COALESCE(lease_owner, ''), fencing_token, last_event_seq, thread_id
		FROM runs
		WHERE id = $1
		FOR UPDATE
	`, req.RunID).Scan(&status, &owner, &token, &lastSeq, &threadID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	if domain.RunStatus(status) != domain.RunStatusRunning || owner != req.WorkerID || token != req.FencingToken {
		return nil, domain.ErrLeaseLost
	}

	nextSeq := lastSeq
	appended := make([]domain.Event, 0, len(req.Events))
	for _, evIn := range req.Events {
		nextSeq++
		sanitizedPayload := domain.SanitizeEventPayload(evIn.EventType, evIn.Payload)
		var evID int64
		var createdAt time.Time
		err := tx.QueryRowContext(ctx, `
			INSERT INTO events (
				run_id, seq, event_type, step_name, worker_id,
				fencing_token, idempotency_key, tool_capability, payload
			)
			VALUES ($1, $2, $3, NULLIF($4, ''), $5, $6, NULLIF($7, ''), NULLIF($8, ''), $9::jsonb)
			RETURNING id, created_at
		`, req.RunID, nextSeq, string(evIn.EventType), evIn.StepName, req.WorkerID,
			req.FencingToken, evIn.IdempotencyKey, string(evIn.ToolCapability), string(sanitizedPayload),
		).Scan(&evID, &createdAt)
		if err != nil {
			return nil, err
		}
		appended = append(appended, domain.Event{
			ID:             evID,
			RunID:          req.RunID,
			Seq:            nextSeq,
			EventType:      evIn.EventType,
			StepName:       evIn.StepName,
			WorkerID:       req.WorkerID,
			FencingToken:   req.FencingToken,
			IdempotencyKey: evIn.IdempotencyKey,
			ToolCapability: evIn.ToolCapability,
			Payload:        sanitizedPayload,
			CreatedAt:      createdAt,
		})
	}

	var savedCkpt *domain.Checkpoint
	if req.Checkpoint != nil {
		sanitizedSnapshot := domain.SanitizeJSONObject(req.Checkpoint.StateSnapshot)
		sanitizedPW := domain.SanitizePendingWrites(req.Checkpoint.PendingWrites)
		var ckptID string
		var createdAt time.Time
		err := tx.QueryRowContext(ctx, `
			INSERT INTO checkpoints (
				run_id, thread_id, step_name, covered_event_seq,
				state_snapshot, pending_writes, parent_checkpoint_id
			)
			VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb, NULLIF($7, '')::uuid)
			RETURNING id::text, created_at
		`, req.RunID, threadID, req.Checkpoint.StepName, nextSeq,
			string(sanitizedSnapshot), string(sanitizedPW), req.Checkpoint.ParentCheckpointID,
		).Scan(&ckptID, &createdAt)
		if err != nil {
			return nil, err
		}
		savedCkpt = &domain.Checkpoint{
			ID:                 ckptID,
			RunID:              req.RunID,
			ThreadID:           threadID,
			StepName:           req.Checkpoint.StepName,
			CoveredEventSeq:    nextSeq,
			StateSnapshot:      sanitizedSnapshot,
			PendingWrites:      sanitizedPW,
			ParentCheckpointID: req.Checkpoint.ParentCheckpointID,
			CreatedAt:          createdAt,
		}
	}

	nextStatus := status
	clearLease := false
	markCompleted := false
	if req.NextStatus != nil {
		nextStatus = string(*req.NextStatus)
		if *req.NextStatus != domain.RunStatusRunning {
			clearLease = true
		}
		if *req.NextStatus == domain.RunStatusCompleted || *req.NextStatus == domain.RunStatusFailed || *req.NextStatus == domain.RunStatusCancelled {
			markCompleted = true
		}
	}

	var outPayloadParam any
	if len(req.OutputPayload) > 0 {
		outPayloadParam = string(domain.SanitizeJSONObject(req.OutputPayload))
	}
	var errMsgParam any
	if req.ErrorMessage != "" {
		errMsgParam = domain.SanitizeErrorMessage(req.ErrorMessage)
	}
	ttlMillis := req.LeaseTTL.Milliseconds()

	res, err := tx.ExecContext(ctx, `
		UPDATE runs
		SET last_event_seq = $1,
		    status = $2,
		    lease_owner = CASE WHEN $3 THEN NULL ELSE lease_owner END,
		    lease_expires_at = CASE
		        WHEN $3 THEN NULL
		        WHEN $4 > 0 THEN NOW() + ($4 * INTERVAL '1 millisecond')
		        ELSE lease_expires_at
		    END,
		    output_payload = COALESCE($5::jsonb, output_payload),
		    error_message = COALESCE($6, error_message),
		    completed_at = CASE WHEN $7 THEN NOW() ELSE completed_at END,
		    updated_at = NOW()
		WHERE id = $8
		  AND status = 'running'
		  AND lease_owner = $9
		  AND fencing_token = $10
	`, nextSeq, nextStatus, clearLease, ttlMillis, outPayloadParam, errMsgParam, markCompleted,
		req.RunID, req.WorkerID, req.FencingToken)
	if err != nil {
		return nil, err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return nil, err
	}
	if rows == 0 {
		return nil, domain.ErrLeaseLost
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return &store.CommitResult{
		LastEventSeq: nextSeq,
		Events:       appended,
		Checkpoint:   savedCkpt,
	}, nil
}

func (s *Store) GetRun(ctx context.Context, runID string) (domain.Run, error) {
	run, err := scanRun(s.db.QueryRowContext(ctx, `
		SELECT id, tenant_id, thread_id, trace_id, COALESCE(idempotency_key, ''),
		       status, COALESCE(lease_owner, ''), lease_expires_at, fencing_token,
		       last_event_seq, COALESCE(parent_run_id::text, ''), COALESCE(forked_from_checkpoint_id::text, ''),
		       COALESCE(model_id, ''), COALESCE(prompt_version, ''), COALESCE(pricing_version, ''),
		       input_payload, output_payload, COALESCE(error_message, ''),
		       created_at, updated_at, completed_at
		FROM runs
		WHERE id = $1
	`, runID))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Run{}, domain.ErrNotFound
	}
	return run, err
}

func (s *Store) ListEvents(ctx context.Context, runID string) ([]domain.Event, error) {
	return queryEvents(ctx, s.db, runID)
}

func (s *Store) ListCheckpoints(ctx context.Context, runID string) ([]domain.Checkpoint, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id::text, run_id::text, thread_id, step_name, covered_event_seq,
		       state_snapshot, pending_writes, COALESCE(parent_checkpoint_id::text, ''), created_at
		FROM checkpoints
		WHERE run_id = $1
		ORDER BY covered_event_seq ASC
	`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []domain.Checkpoint
	for rows.Next() {
		var c domain.Checkpoint
		if err := rows.Scan(&c.ID, &c.RunID, &c.ThreadID, &c.StepName, &c.CoveredEventSeq,
			&c.StateSnapshot, &c.PendingWrites, &c.ParentCheckpointID, &c.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

type rowQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func queryEvents(ctx context.Context, q rowQuerier, runID string) ([]domain.Event, error) {
	rows, err := q.QueryContext(ctx, `
		SELECT id, run_id::text, seq, event_type, COALESCE(step_name, ''),
		       COALESCE(worker_id, ''), fencing_token, COALESCE(idempotency_key, ''),
		       COALESCE(tool_capability, ''), payload, created_at
		FROM events
		WHERE run_id = $1
		ORDER BY seq ASC
	`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []domain.Event
	for rows.Next() {
		var ev domain.Event
		var capStr string
		if err := rows.Scan(&ev.ID, &ev.RunID, &ev.Seq, &ev.EventType, &ev.StepName,
			&ev.WorkerID, &ev.FencingToken, &ev.IdempotencyKey, &capStr, &ev.Payload, &ev.CreatedAt); err != nil {
			return nil, err
		}
		ev.ToolCapability = domain.ToolCapability(capStr)
		out = append(out, ev)
	}
	return out, rows.Err()
}

func queryLatestCheckpoint(ctx context.Context, q interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}, runID string) (*domain.Checkpoint, error) {
	var c domain.Checkpoint
	err := q.QueryRowContext(ctx, `
		SELECT id::text, run_id::text, thread_id, step_name, covered_event_seq,
		       state_snapshot, pending_writes, COALESCE(parent_checkpoint_id::text, ''), created_at
		FROM checkpoints
		WHERE run_id = $1
		ORDER BY covered_event_seq DESC
		LIMIT 1
	`, runID).Scan(&c.ID, &c.RunID, &c.ThreadID, &c.StepName, &c.CoveredEventSeq,
		&c.StateSnapshot, &c.PendingWrites, &c.ParentCheckpointID, &c.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &c, nil
}

func extractReceipt(payload json.RawMessage) map[string]any {
	var wrapper struct {
		Receipt map[string]any `json:"receipt"`
	}
	if err := json.Unmarshal(payload, &wrapper); err == nil {
		return wrapper.Receipt
	}
	return nil
}

func scanRun(row *sql.Row) (domain.Run, error) {
	var r domain.Run
	var status string
	var outPayload []byte
	var leaseExpires, completedAt sql.NullTime
	err := row.Scan(
		&r.ID, &r.TenantID, &r.ThreadID, &r.TraceID, &r.IdempotencyKey,
		&status, &r.LeaseOwner, &leaseExpires, &r.FencingToken,
		&r.LastEventSeq, &r.ParentRunID, &r.ForkedFromCheckpointID,
		&r.ModelID, &r.PromptVersion, &r.PricingVersion,
		&r.InputPayload, &outPayload, &r.ErrorMessage,
		&r.CreatedAt, &r.UpdatedAt, &completedAt,
	)
	if err != nil {
		return domain.Run{}, fmt.Errorf("scan run: %w", err)
	}
	r.Status = domain.RunStatus(status)
	if leaseExpires.Valid {
		t := leaseExpires.Time
		r.LeaseExpiresAt = &t
	}
	if completedAt.Valid {
		t := completedAt.Time
		r.CompletedAt = &t
	}
	if len(outPayload) > 0 {
		r.OutputPayload = json.RawMessage(outPayload)
	}
	return r, nil
}
