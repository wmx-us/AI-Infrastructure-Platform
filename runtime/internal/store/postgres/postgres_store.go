// Package postgres implements store.RunStore using database/sql against PostgreSQL 16,
// enforcing atomic lease takeover, atomic tool claiming, boundary sanitization, and
// in-transaction ownership locking per ADR-0003, ADR-0005, and ADR-0007.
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

const runSelectCols = `id, tenant_id, thread_id, trace_id, task_type, COALESCE(idempotency_key, ''),
       status, COALESCE(lease_owner, ''), lease_expires_at, fencing_token,
       last_event_seq, COALESCE(parent_run_id::text, ''), COALESCE(forked_from_checkpoint_id::text, ''),
       COALESCE(fork_source_step_name, ''), fork_side_effect_mode, fork_overrides,
       COALESCE(model_id, ''), COALESCE(prompt_version, ''), COALESCE(pricing_version, ''),
       input_payload, output_payload, COALESCE(error_message, ''),
       created_at, updated_at, completed_at`

// Store implements store.RunStore backed by PostgreSQL.
type Store struct {
	db *sql.DB
}

// New constructs a PostgreSQL-backed RunStore using an opened *sql.DB connection pool.
func New(db *sql.DB) *Store {
	return &Store{db: db}
}

func (s *Store) CreateRun(ctx context.Context, in store.CreateRunInput) (domain.Run, bool, error) {
	sanitizedInput, err := domain.SanitizeJSONObject(in.InputPayload)
	if err != nil {
		return domain.Run{}, false, fmt.Errorf("input_payload: %w", err)
	}
	forkMode, err := store.ValidateForkMode(in.ForkSideEffectMode)
	if err != nil {
		return domain.Run{}, false, err
	}
	sanitizedOverrides, err := domain.SanitizeJSONObject(in.ForkOverrides)
	if err != nil {
		return domain.Run{}, false, fmt.Errorf("fork_overrides: %w", err)
	}

	taskType := in.TaskType
	if taskType == "" {
		taskType = "default"
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.Run{}, false, err
	}
	defer func() { _ = tx.Rollback() }()

	if in.IdempotencyKey != "" {
		existing, err := scanRun(tx.QueryRowContext(ctx, `
			SELECT `+runSelectCols+`
			FROM runs
			WHERE tenant_id = $1 AND idempotency_key = $2
		`, in.TenantID, in.IdempotencyKey))
		if err == nil {
			checkIn := in
			checkIn.TaskType = taskType
			if matchErr := store.ValidateIdempotentMatch(existing, checkIn); matchErr != nil {
				return domain.Run{}, false, matchErr
			}
			return existing, false, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return domain.Run{}, false, err
		}
	}

	run, err := scanRun(tx.QueryRowContext(ctx, `
		INSERT INTO runs (
			tenant_id, thread_id, trace_id, task_type, idempotency_key, status,
			fencing_token, last_event_seq, parent_run_id, forked_from_checkpoint_id,
			fork_source_step_name, fork_side_effect_mode, fork_overrides,
			model_id, prompt_version, pricing_version, input_payload
		)
		VALUES (
			$1, $2, $3, $4, NULLIF($5, ''), 'queued',
			0, 1, NULLIF($6, '')::uuid, NULLIF($7, '')::uuid,
			NULLIF($8, ''), $9, $10::jsonb,
			NULLIF($11, ''), NULLIF($12, ''), NULLIF($13, ''), $14::jsonb
		)
		ON CONFLICT (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL
		DO NOTHING
		RETURNING `+runSelectCols,
		in.TenantID, in.ThreadID, in.TraceID, taskType, in.IdempotencyKey,
		in.ParentRunID, in.ForkedFromCheckpointID,
		in.ForkSourceStepName, string(forkMode), string(sanitizedOverrides),
		in.ModelID, in.PromptVersion, in.PricingVersion, string(sanitizedInput)))
	if errors.Is(err, sql.ErrNoRows) && in.IdempotencyKey != "" {
		existing, fetchErr := scanRun(tx.QueryRowContext(ctx, `
			SELECT `+runSelectCols+`
			FROM runs
			WHERE tenant_id = $1 AND idempotency_key = $2
		`, in.TenantID, in.IdempotencyKey))
		if fetchErr != nil {
			return domain.Run{}, false, fetchErr
		}
		checkIn := in
		checkIn.TaskType = taskType
		if matchErr := store.ValidateIdempotentMatch(existing, checkIn); matchErr != nil {
			return domain.Run{}, false, matchErr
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

func (s *Store) AcquireOrTakeoverLease(ctx context.Context, workerID string, leaseTTL time.Duration, taskTypes ...string) (*store.LeaseAcquisition, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var candidateID string
	var expectedToken int64
	if len(taskTypes) == 0 {
		err = tx.QueryRowContext(ctx, `
			SELECT id, fencing_token
			FROM runs
			WHERE status = 'queued'
			   OR (status = 'running' AND lease_expires_at < NOW())
			ORDER BY created_at ASC
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		`).Scan(&candidateID, &expectedToken)
	} else {
		err = tx.QueryRowContext(ctx, `
			SELECT id, fencing_token
			FROM runs
			WHERE task_type = ANY($1::text[])
			  AND (
			    status = 'queued'
			    OR (status = 'running' AND lease_expires_at < NOW())
			  )
			ORDER BY created_at ASC
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		`, taskTypes).Scan(&candidateID, &expectedToken)
	}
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
		RETURNING `+runSelectCols,
		workerID, ttlMillis, candidateID, expectedToken))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrNoRunnableWork
	}
	if err != nil {
		return nil, err
	}

	payload, err := domain.SanitizeEventPayload(
		domain.EventLeaseAcquired,
		domain.RedactPayload(map[string]any{"lease_ttl_ms": ttlMillis}),
	)
	if err != nil {
		return nil, err
	}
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
	sanitizedPayload, err := domain.SanitizeEventPayload(domain.EventToolCallStarted, req.Payload)
	if err != nil {
		return nil, fmt.Errorf("tool_call_started payload: %w", err)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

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
		  AND event_type IN ('tool_call_started', 'tool_takeover_claimed', 'tool_call_completed')
		ORDER BY seq ASC
	`, req.RunID, req.IdempotencyKey)
	if err != nil {
		return nil, err
	}

	var startedEv, takeoverClaimedEv, completedEv *domain.Event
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
		if ev.EventType == domain.EventToolTakeoverClaimed && ev.FencingToken == req.FencingToken && takeoverClaimedEv == nil {
			c := ev
			takeoverClaimedEv = &c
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
			Receipt:      domain.ExtractReceipt(completedEv.Payload),
			LastEventSeq: lastSeq,
		}, nil
	}
	if startedEv != nil {
		if startedEv.FencingToken == req.FencingToken {
			return &store.ToolClaimResult{
				Status:       store.ToolClaimAlreadyStarted,
				StartedEvent: startedEv,
				LastEventSeq: lastSeq,
			}, nil
		}
		if takeoverClaimedEv != nil {
			return &store.ToolClaimResult{
				Status:       store.ToolClaimRecoveryInFlight,
				StartedEvent: startedEv,
				LastEventSeq: lastSeq,
			}, nil
		}

		nextSeq := lastSeq + 1
		claimPayload, err := domain.SanitizeEventPayload(
			domain.EventToolTakeoverClaimed,
			domain.RedactPayload(map[string]any{
				"strategy":           "takeover_claim",
				"from_fencing_token": startedEv.FencingToken,
			}),
		)
		if err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO events (
				run_id, seq, event_type, step_name, worker_id,
				fencing_token, idempotency_key, tool_capability, payload
			)
			VALUES ($1, $2, 'tool_takeover_claimed', NULLIF($3, ''), $4, $5, $6, NULLIF($7, ''), $8::jsonb)
		`, req.RunID, nextSeq, startedEv.StepName, req.WorkerID, req.FencingToken,
			req.IdempotencyKey, string(startedEv.ToolCapability), string(claimPayload)); err != nil {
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
			Status:       store.ToolClaimRecoveryAcquired,
			StartedEvent: startedEv,
			LastEventSeq: nextSeq,
		}, nil
	}

	nextSeq := lastSeq + 1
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
	sanitizedPayloads := make([]json.RawMessage, len(req.Events))
	for i, evIn := range req.Events {
		p, err := domain.SanitizeEventPayload(evIn.EventType, evIn.Payload)
		if err != nil {
			return nil, fmt.Errorf("event[%d] payload: %w", i, err)
		}
		sanitizedPayloads[i] = p
	}

	var sanitizedSnap, sanitizedPW json.RawMessage
	if req.Checkpoint != nil {
		var err error
		sanitizedSnap, err = domain.SanitizeJSONObject(req.Checkpoint.StateSnapshot)
		if err != nil {
			return nil, fmt.Errorf("checkpoint state_snapshot: %w", err)
		}
		sanitizedPW, err = domain.SanitizePendingWrites(req.Checkpoint.PendingWrites)
		if err != nil {
			return nil, fmt.Errorf("checkpoint pending_writes: %w", err)
		}
	}

	var sanitizedOut json.RawMessage
	if len(req.OutputPayload) > 0 {
		var err error
		sanitizedOut, err = domain.SanitizeJSONObject(req.OutputPayload)
		if err != nil {
			return nil, fmt.Errorf("output_payload: %w", err)
		}
	}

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
	for i, evIn := range req.Events {
		nextSeq++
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
			req.FencingToken, evIn.IdempotencyKey, string(evIn.ToolCapability), string(sanitizedPayloads[i]),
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
			Payload:        sanitizedPayloads[i],
			CreatedAt:      createdAt,
		})
	}

	var savedCkpt *domain.Checkpoint
	if req.Checkpoint != nil {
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
			string(sanitizedSnap), string(sanitizedPW), req.Checkpoint.ParentCheckpointID,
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
			StateSnapshot:      sanitizedSnap,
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
	if len(sanitizedOut) > 0 {
		outPayloadParam = string(sanitizedOut)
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
		SELECT `+runSelectCols+`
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

	out := make([]domain.Checkpoint, 0)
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

func (s *Store) ListRuns(ctx context.Context, tenantID string, limit int) ([]domain.Run, error) {
	return s.ListRunsByTrace(ctx, tenantID, "", limit)
}

func (s *Store) ListRunsByTrace(ctx context.Context, tenantID, traceID string, limit int) ([]domain.Run, error) {
	if limit <= 0 {
		limit = 50
	}
	var rows *sql.Rows
	var err error
	switch {
	case tenantID != "" && traceID != "":
		rows, err = s.db.QueryContext(ctx, `
			SELECT `+runSelectCols+`
			FROM runs
			WHERE tenant_id = $1 AND trace_id = $2
			ORDER BY created_at DESC
			LIMIT $3
		`, tenantID, traceID, limit)
	case tenantID != "":
		rows, err = s.db.QueryContext(ctx, `
			SELECT `+runSelectCols+`
			FROM runs
			WHERE tenant_id = $1
			ORDER BY created_at DESC
			LIMIT $2
		`, tenantID, limit)
	case traceID != "":
		rows, err = s.db.QueryContext(ctx, `
			SELECT `+runSelectCols+`
			FROM runs
			WHERE trace_id = $1
			ORDER BY created_at DESC
			LIMIT $2
		`, traceID, limit)
	default:
		rows, err = s.db.QueryContext(ctx, `
			SELECT `+runSelectCols+`
			FROM runs
			ORDER BY created_at DESC
			LIMIT $1
		`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]domain.Run, 0)
	for rows.Next() {
		r, scanErr := scanRun(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) GetCheckpoint(ctx context.Context, runID, checkpointID string) (domain.Checkpoint, error) {
	var c domain.Checkpoint
	err := s.db.QueryRowContext(ctx, `
		SELECT id::text, run_id::text, thread_id, step_name, covered_event_seq,
		       state_snapshot, pending_writes, COALESCE(parent_checkpoint_id::text, ''), created_at
		FROM checkpoints
		WHERE run_id = $1 AND id = $2::uuid
	`, runID, checkpointID).Scan(&c.ID, &c.RunID, &c.ThreadID, &c.StepName, &c.CoveredEventSeq,
		&c.StateSnapshot, &c.PendingWrites, &c.ParentCheckpointID, &c.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Checkpoint{}, domain.ErrInvalidCheckpoint
	}
	return c, err
}

func (s *Store) RecordSpan(ctx context.Context, span domain.Span) error {
	attrs, err := domain.SanitizeJSONObject(span.Attributes)
	if err != nil {
		return fmt.Errorf("span attributes: %w", err)
	}
	safeErr := domain.SanitizeErrorMessage(span.ErrorMessage)

	_, err = s.db.ExecContext(ctx, `
		INSERT INTO spans (
			run_id, tenant_id, trace_id, span_id, parent_span_id, name, span_kind,
			step_name, status, gen_ai_system, model_id, prompt_version, pricing_version,
			input_tokens, output_tokens, cost_micros, error_message, attributes,
			started_at, ended_at, duration_ms
		)
		VALUES (
			$1::uuid, $2, $3, $4, NULLIF($5, ''), $6, $7,
			NULLIF($8, ''), $9, NULLIF($10, ''), NULLIF($11, ''), NULLIF($12, ''), NULLIF($13, ''),
			$14, $15, $16, NULLIF($17, ''), $18::jsonb,
			$19, $20, $21
		)
		ON CONFLICT (run_id, span_id) DO NOTHING
	`, span.RunID, span.TenantID, span.TraceID, span.SpanID, span.ParentSpanID, span.Name, string(span.SpanKind),
		span.StepName, string(span.Status), span.GenAISystem, span.ModelID, span.PromptVersion, span.PricingVersion,
		span.InputTokens, span.OutputTokens, span.CostMicros, safeErr, string(attrs),
		span.StartedAt, span.EndedAt, span.DurationMs)
	return err
}

func (s *Store) ListSpans(ctx context.Context, runID string) ([]domain.Span, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id::text, run_id::text, tenant_id, trace_id, span_id, COALESCE(parent_span_id, ''),
		       name, span_kind, COALESCE(step_name, ''), status,
		       COALESCE(gen_ai_system, ''), COALESCE(model_id, ''), COALESCE(prompt_version, ''), COALESCE(pricing_version, ''),
		       input_tokens, output_tokens, cost_micros, COALESCE(error_message, ''),
		       attributes, started_at, ended_at, duration_ms, created_at
		FROM spans
		WHERE run_id = $1::uuid
		ORDER BY started_at ASC
	`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []domain.Span
	for rows.Next() {
		var sp domain.Span
		var kindStr, statusStr string
		if scanErr := rows.Scan(
			&sp.ID, &sp.RunID, &sp.TenantID, &sp.TraceID, &sp.SpanID, &sp.ParentSpanID,
			&sp.Name, &kindStr, &sp.StepName, &statusStr,
			&sp.GenAISystem, &sp.ModelID, &sp.PromptVersion, &sp.PricingVersion,
			&sp.InputTokens, &sp.OutputTokens, &sp.CostMicros, &sp.ErrorMessage,
			&sp.Attributes, &sp.StartedAt, &sp.EndedAt, &sp.DurationMs, &sp.CreatedAt,
		); scanErr != nil {
			return nil, scanErr
		}
		sp.SpanKind = domain.SpanKind(kindStr)
		sp.Status = domain.SpanStatus(statusStr)
		out = append(out, sp)
	}
	return out, rows.Err()
}

func (s *Store) ForkPreview(ctx context.Context, runID, checkpointID string) (store.ForkPreviewResult, error) {
	parent, err := s.GetRun(ctx, runID)
	if err != nil {
		return store.ForkPreviewResult{}, err
	}
	ckpt, err := s.GetCheckpoint(ctx, runID, checkpointID)
	if err != nil {
		return store.ForkPreviewResult{}, err
	}
	evs, err := s.ListEvents(ctx, runID)
	if err != nil {
		return store.ForkPreviewResult{}, err
	}
	return store.BuildForkPreview(parent, ckpt, evs), nil
}

func (s *Store) ForkRun(ctx context.Context, in store.ForkRunInput) (domain.Run, bool, error) {
	mode, err := store.ValidateForkMode(in.ForkSideEffectMode)
	if err != nil {
		return domain.Run{}, false, err
	}
	parent, err := s.GetRun(ctx, in.ParentRunID)
	if err != nil {
		return domain.Run{}, false, err
	}
	ckpt, err := s.GetCheckpoint(ctx, in.ParentRunID, in.CheckpointID)
	if err != nil {
		return domain.Run{}, false, err
	}
	if in.IdempotencyKey != "" {
		existing, fetchErr := scanRun(s.db.QueryRowContext(ctx, `
			SELECT `+runSelectCols+`
			FROM runs
			WHERE tenant_id = $1 AND idempotency_key = $2
		`, parent.TenantID, in.IdempotencyKey))
		if fetchErr == nil {
			if matchErr := store.ValidateIdempotentMatch(existing, store.CreateRunInput{
				TaskType:               parent.TaskType,
				ParentRunID:            parent.ID,
				ForkedFromCheckpointID: ckpt.ID,
				ForkSideEffectMode:     mode,
				ModelID:                in.ModelID,
				PromptVersion:          in.PromptVersion,
			}); matchErr != nil {
				return domain.Run{}, false, matchErr
			}
		} else if !errors.Is(fetchErr, sql.ErrNoRows) {
			return domain.Run{}, false, fetchErr
		}
	}
	parentEvents, err := s.ListEvents(ctx, in.ParentRunID)
	if err != nil {
		return domain.Run{}, false, err
	}
	mergedInput, storedOverrides, err := store.BuildForkMetadataWithStore(ctx, s, ckpt.StateSnapshot, in.InputOverrides, parent, parentEvents, ckpt, mode)
	if err != nil {
		return domain.Run{}, false, err
	}

	modelID := in.ModelID
	if modelID == "" {
		modelID = parent.ModelID
	}
	promptVer := in.PromptVersion
	if promptVer == "" {
		promptVer = parent.PromptVersion
	}
	pricingVer := in.PricingVersion
	if pricingVer == "" {
		pricingVer = parent.PricingVersion
	}

	return s.CreateRun(ctx, store.CreateRunInput{
		TenantID:               parent.TenantID,
		ThreadID:               parent.ThreadID,
		TraceID:                fmt.Sprintf("trace-fork-%d", time.Now().UTC().UnixNano()),
		TaskType:               parent.TaskType,
		IdempotencyKey:         in.IdempotencyKey,
		ParentRunID:            parent.ID,
		ForkedFromCheckpointID: ckpt.ID,
		ForkSourceStepName:     ckpt.StepName,
		ForkSideEffectMode:     mode,
		ForkOverrides:          storedOverrides,
		ModelID:                modelID,
		PromptVersion:          promptVer,
		PricingVersion:         pricingVer,
		InputPayload:           mergedInput,
	})
}

func (s *Store) DiffRuns(ctx context.Context, baseRunID, compareRunID string) (store.RunDiffResult, error) {
	return store.ComputeRunDiffFromStore(ctx, s, baseRunID, compareRunID)
}

func (s *Store) ResolveApproval(ctx context.Context, in store.ResolveApprovalInput) (domain.Run, bool, error) {
	if in.IdempotencyKey == "" {
		return domain.Run{}, false, errors.New("approval resolution requires non-empty idempotency_key")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.Run{}, false, err
	}
	defer func() { _ = tx.Rollback() }()

	run, err := scanRun(tx.QueryRowContext(ctx, `
		SELECT `+runSelectCols+`
		FROM runs
		WHERE id = $1::uuid
		FOR UPDATE
	`, in.RunID))
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Run{}, false, domain.ErrNotFound
	}
	if err != nil {
		return domain.Run{}, false, err
	}

	var existingID int64
	err = tx.QueryRowContext(ctx, `
		SELECT id
		FROM events
		WHERE run_id = $1::uuid
		  AND event_type = 'approval_resolved'
		  AND idempotency_key = $2
	`, in.RunID, in.IdempotencyKey).Scan(&existingID)
	if err == nil {
		return run, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return domain.Run{}, false, err
	}

	if run.Status != domain.RunStatusWaitingApproval {
		return domain.Run{}, false, domain.ErrInvalidApprovalState
	}

	events, err := queryEvents(ctx, tx, in.RunID)
	if err != nil {
		return domain.Run{}, false, err
	}
	requiredRole := store.ExtractRequiredApprovalRole(events)
	if err := store.ValidateApprovalRole(requiredRole, in.ApproverRole); err != nil {
		return domain.Run{}, false, err
	}

	payload, err := domain.SanitizeEventPayload(
		domain.EventApprovalResolved,
		domain.RedactPayload(map[string]any{
			"approver_role":   in.ApproverRole,
			"required_role":   requiredRole,
			"actual_role":     in.ApproverRole,
			"actual_approver": in.ApproverSubject,
			"decision":        in.Decision,
			"reason":          in.Reason,
		}),
	)
	if err != nil {
		return domain.Run{}, false, err
	}

	nextStatus := domain.RunStatusQueued
	markCompleted := false
	var rejectedOut any
	if in.Decision == "rejected" {
		nextStatus = domain.RunStatusCancelled
		markCompleted = true
		rejectedOut = string(domain.RedactPayload(map[string]any{
			"approval_decision": "rejected",
			"decision":          "rejected",
		}))
	}
	nextSeq := run.LastEventSeq + 1

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO events (run_id, seq, event_type, fencing_token, idempotency_key, payload)
		VALUES ($1::uuid, $2, 'approval_resolved', $3, $4, $5::jsonb)
	`, in.RunID, nextSeq, run.FencingToken, in.IdempotencyKey, string(payload)); err != nil {
		return domain.Run{}, false, err
	}

	updated, err := scanRun(tx.QueryRowContext(ctx, `
		UPDATE runs
		SET status = $1,
		    last_event_seq = $2,
		    lease_owner = NULL,
		    lease_expires_at = NULL,
		    output_payload = COALESCE($5::jsonb, output_payload),
		    completed_at = CASE WHEN $3 THEN NOW() ELSE completed_at END,
		    updated_at = NOW()
		WHERE id = $4::uuid
		RETURNING `+runSelectCols,
		string(nextStatus), nextSeq, markCompleted, in.RunID, rejectedOut))
	if err != nil {
		return domain.Run{}, false, err
	}

	if err := tx.Commit(); err != nil {
		return domain.Run{}, false, err
	}
	return updated, true, nil
}

func (s *Store) SaveEvalReport(ctx context.Context, report domain.EvalReport) (domain.EvalReport, error) {
	summary, err := domain.SanitizeJSONObject(report.SummaryPayload)
	if err != nil {
		return domain.EvalReport{}, fmt.Errorf("eval summary_payload: %w", err)
	}

	err = s.db.QueryRowContext(ctx, `
		INSERT INTO eval_reports (
			tenant_id, dataset_version, comparison_mode, base_label, compare_label,
			base_model_id, compare_model_id, base_prompt_ver, compare_prompt_ver,
			pricing_version, case_count, base_accuracy, compare_accuracy, summary_payload
		)
		VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), NULLIF($7, ''), NULLIF($8, ''), NULLIF($9, ''), NULLIF($10, ''), $11, $12, $13, $14::jsonb)
		RETURNING id::text, created_at
	`, report.TenantID, report.DatasetVersion, report.ComparisonMode, report.BaseLabel, report.CompareLabel,
		report.BaseModelID, report.CompareModelID, report.BasePromptVer, report.ComparePromptVer,
		report.PricingVersion, report.CaseCount, report.BaseAccuracy, report.CompareAccuracy, string(summary),
	).Scan(&report.ID, &report.CreatedAt)
	if err != nil {
		return domain.EvalReport{}, err
	}
	report.SummaryPayload = summary
	return report, nil
}

func (s *Store) ListEvalReports(ctx context.Context, tenantID string, limit int) ([]domain.EvalReport, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id::text, tenant_id, dataset_version, comparison_mode, base_label, compare_label,
		       COALESCE(base_model_id, ''), COALESCE(compare_model_id, ''),
		       COALESCE(base_prompt_ver, ''), COALESCE(compare_prompt_ver, ''),
		       COALESCE(pricing_version, ''), case_count, base_accuracy, compare_accuracy,
		       summary_payload, created_at
		FROM eval_reports
		WHERE tenant_id = $1
		ORDER BY created_at DESC
		LIMIT $2
	`, tenantID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []domain.EvalReport
	for rows.Next() {
		var r domain.EvalReport
		if err := rows.Scan(
			&r.ID, &r.TenantID, &r.DatasetVersion, &r.ComparisonMode, &r.BaseLabel, &r.CompareLabel,
			&r.BaseModelID, &r.CompareModelID, &r.BasePromptVer, &r.ComparePromptVer,
			&r.PricingVersion, &r.CaseCount, &r.BaseAccuracy, &r.CompareAccuracy,
			&r.SummaryPayload, &r.CreatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, r)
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

type rowScanner interface {
	Scan(dest ...any) error
}

func scanRun(row rowScanner) (domain.Run, error) {
	var r domain.Run
	var status, forkMode string
	var outPayload []byte
	var leaseExpires, completedAt sql.NullTime
	err := row.Scan(
		&r.ID, &r.TenantID, &r.ThreadID, &r.TraceID, &r.TaskType, &r.IdempotencyKey,
		&status, &r.LeaseOwner, &leaseExpires, &r.FencingToken,
		&r.LastEventSeq, &r.ParentRunID, &r.ForkedFromCheckpointID,
		&r.ForkSourceStepName, &forkMode, &r.ForkOverrides,
		&r.ModelID, &r.PromptVersion, &r.PricingVersion,
		&r.InputPayload, &outPayload, &r.ErrorMessage,
		&r.CreatedAt, &r.UpdatedAt, &completedAt,
	)
	if err != nil {
		return domain.Run{}, fmt.Errorf("scan run: %w", err)
	}
	r.Status = domain.RunStatus(status)
	r.ForkSideEffectMode = domain.ForkSideEffectMode(forkMode)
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
