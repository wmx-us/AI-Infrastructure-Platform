// Package memory provides a strict transactional in-memory RunStore for fast,
// deterministic unit and Phase 1 fault-injection tests without requiring PostgreSQL.
package memory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
)

// Store implements store.RunStore with mutex-serialized transactions and injectable time.
type Store struct {
	mu          sync.Mutex
	now         func() time.Time
	seqGen      atomic.Int64
	runs        map[string]domain.Run
	runOrder    []string
	idempotency map[string]string // tenant_id + "\x00" + idempotency_key -> run_id
	events      map[string][]domain.Event
	checkpoints map[string][]domain.Checkpoint
	spans       map[string][]domain.Span
	evalReports []domain.EvalReport
}

// New creates a transactional memory store. If nowFn is nil, time.Now is used.
func New(nowFn func() time.Time) *Store {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Store{
		now:         nowFn,
		runs:        make(map[string]domain.Run),
		idempotency: make(map[string]string),
		events:      make(map[string][]domain.Event),
		checkpoints: make(map[string][]domain.Checkpoint),
		spans:       make(map[string][]domain.Span),
	}
}

func (s *Store) nextID(prefix string) string {
	n := s.seqGen.Add(1)
	return fmt.Sprintf("%s-%06d", prefix, n)
}

func (s *Store) CreateRun(_ context.Context, in store.CreateRunInput) (domain.Run, bool, error) {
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

	s.mu.Lock()
	defer s.mu.Unlock()

	if in.IdempotencyKey != "" {
		idemKey := in.TenantID + "\x00" + in.IdempotencyKey
		if existingID, ok := s.idempotency[idemKey]; ok {
			existing := cloneRun(s.runs[existingID])
			checkIn := in
			checkIn.TaskType = taskType
			if err := store.ValidateIdempotentMatch(existing, checkIn); err != nil {
				return domain.Run{}, false, err
			}
			return existing, false, nil
		}
	}

	now := s.now()
	runID := s.nextID("run")

	run := domain.Run{
		ID:                     runID,
		TenantID:               in.TenantID,
		ThreadID:               in.ThreadID,
		TraceID:                in.TraceID,
		TaskType:               taskType,
		IdempotencyKey:         in.IdempotencyKey,
		Status:                 domain.RunStatusQueued,
		FencingToken:           0,
		LastEventSeq:           1,
		ParentRunID:            in.ParentRunID,
		ForkedFromCheckpointID: in.ForkedFromCheckpointID,
		ForkSourceStepName:     in.ForkSourceStepName,
		ForkSideEffectMode:     forkMode,
		ForkOverrides:          sanitizedOverrides,
		ModelID:                in.ModelID,
		PromptVersion:          in.PromptVersion,
		PricingVersion:         in.PricingVersion,
		InputPayload:           sanitizedInput,
		CreatedAt:              now,
		UpdatedAt:              now,
	}

	s.runs[runID] = run
	s.runOrder = append(s.runOrder, runID)
	if in.IdempotencyKey != "" {
		s.idempotency[in.TenantID+"\x00"+in.IdempotencyKey] = runID
	}

	s.events[runID] = []domain.Event{
		{
			ID:           s.seqGen.Add(1),
			RunID:        runID,
			Seq:          1,
			EventType:    domain.EventRunQueued,
			FencingToken: 0,
			Payload:      json.RawMessage(`{}`),
			CreatedAt:    now,
		},
	}
	return cloneRun(run), true, nil
}

func (s *Store) AcquireOrTakeoverLease(_ context.Context, workerID string, leaseTTL time.Duration, taskTypes ...string) (*store.LeaseAcquisition, error) {
	var allowedTypes map[string]struct{}
	if len(taskTypes) > 0 {
		allowedTypes = make(map[string]struct{}, len(taskTypes))
		for _, tt := range taskTypes {
			allowedTypes[tt] = struct{}{}
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	for _, runID := range s.runOrder {
		run := s.runs[runID]
		if allowedTypes != nil {
			if _, ok := allowedTypes[run.TaskType]; !ok {
				continue
			}
		}
		eligible := run.Status == domain.RunStatusQueued ||
			(run.Status == domain.RunStatusRunning && run.LeaseExpiresAt != nil && run.LeaseExpiresAt.Before(now))
		if !eligible {
			continue
		}

		expectedToken := run.FencingToken
		expiresAt := now.Add(leaseTTL)
		run.LeaseOwner = workerID
		run.LeaseExpiresAt = &expiresAt
		run.FencingToken = expectedToken + 1
		run.Status = domain.RunStatusRunning
		run.LastEventSeq++
		run.UpdatedAt = now
		s.runs[runID] = run

		payload, _ := domain.SanitizeEventPayload(
			domain.EventLeaseAcquired,
			domain.RedactPayload(map[string]any{"lease_expires_at": expiresAt.UTC().Format(time.RFC3339Nano)}),
		)
		ev := domain.Event{
			ID:           s.seqGen.Add(1),
			RunID:        runID,
			Seq:          run.LastEventSeq,
			EventType:    domain.EventLeaseAcquired,
			WorkerID:     workerID,
			FencingToken: run.FencingToken,
			Payload:      payload,
			CreatedAt:    now,
		}
		s.events[runID] = append(s.events[runID], ev)

		evs := make([]domain.Event, len(s.events[runID]))
		copy(evs, s.events[runID])

		var latestCkpt *domain.Checkpoint
		ckpts := s.checkpoints[runID]
		if len(ckpts) > 0 {
			c := ckpts[len(ckpts)-1]
			latestCkpt = &c
		}

		return &store.LeaseAcquisition{
			Run:          cloneRun(run),
			Events:       evs,
			LatestCkpt:   latestCkpt,
			FencingToken: run.FencingToken,
		}, nil
	}

	return nil, domain.ErrNoRunnableWork
}

func (s *Store) RenewLease(_ context.Context, runID, workerID string, fencingToken int64, leaseTTL time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	run, ok := s.runs[runID]
	if !ok {
		return domain.ErrNotFound
	}
	if run.Status != domain.RunStatusRunning || run.LeaseOwner != workerID || run.FencingToken != fencingToken {
		return domain.ErrLeaseLost
	}

	now := s.now()
	expiresAt := now.Add(leaseTTL)
	run.LeaseExpiresAt = &expiresAt
	run.UpdatedAt = now
	s.runs[runID] = run
	return nil
}

func (s *Store) ClaimOrLoadToolCall(_ context.Context, req store.ClaimToolCallRequest) (*store.ToolClaimResult, error) {
	if req.IdempotencyKey == "" {
		return nil, errors.New("tool claim requires non-empty idempotency_key")
	}
	sanitizedPayload, err := domain.SanitizeEventPayload(domain.EventToolCallStarted, req.Payload)
	if err != nil {
		return nil, fmt.Errorf("tool_call_started payload: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	run, ok := s.runs[req.RunID]
	if !ok {
		return nil, domain.ErrNotFound
	}
	if run.Status != domain.RunStatusRunning || run.LeaseOwner != req.WorkerID || run.FencingToken != req.FencingToken {
		return nil, domain.ErrLeaseLost
	}

	var startedEv, takeoverClaimedEv *domain.Event
	for i := range s.events[req.RunID] {
		ev := s.events[req.RunID][i]
		if ev.IdempotencyKey != req.IdempotencyKey {
			continue
		}
		if ev.EventType == domain.EventToolCallCompleted {
			return &store.ToolClaimResult{
				Status:       store.ToolClaimCompleted,
				StartedEvent: startedEv,
				Receipt:      domain.ExtractReceipt(ev.Payload),
				LastEventSeq: run.LastEventSeq,
			}, nil
		}
		if ev.EventType == domain.EventToolCallStarted && startedEv == nil {
			evCopy := ev
			startedEv = &evCopy
		}
		if ev.EventType == domain.EventToolTakeoverClaimed && ev.FencingToken == req.FencingToken && takeoverClaimedEv == nil {
			evCopy := ev
			takeoverClaimedEv = &evCopy
		}
	}

	if startedEv != nil {
		if startedEv.FencingToken == req.FencingToken {
			return &store.ToolClaimResult{
				Status:       store.ToolClaimAlreadyStarted,
				StartedEvent: startedEv,
				LastEventSeq: run.LastEventSeq,
			}, nil
		}
		if takeoverClaimedEv != nil {
			return &store.ToolClaimResult{
				Status:       store.ToolClaimRecoveryInFlight,
				StartedEvent: startedEv,
				LastEventSeq: run.LastEventSeq,
			}, nil
		}

		now := s.now()
		nextSeq := run.LastEventSeq + 1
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
		claimEv := domain.Event{
			ID:             s.seqGen.Add(1),
			RunID:          req.RunID,
			Seq:            nextSeq,
			EventType:      domain.EventToolTakeoverClaimed,
			StepName:       startedEv.StepName,
			WorkerID:       req.WorkerID,
			FencingToken:   req.FencingToken,
			IdempotencyKey: req.IdempotencyKey,
			ToolCapability: startedEv.ToolCapability,
			Payload:        claimPayload,
			CreatedAt:      now,
		}
		s.events[req.RunID] = append(s.events[req.RunID], claimEv)
		run.LastEventSeq = nextSeq
		run.UpdatedAt = now
		if req.LeaseTTL > 0 {
			exp := now.Add(req.LeaseTTL)
			run.LeaseExpiresAt = &exp
		}
		s.runs[req.RunID] = run
		return &store.ToolClaimResult{
			Status:       store.ToolClaimRecoveryAcquired,
			StartedEvent: startedEv,
			LastEventSeq: nextSeq,
		}, nil
	}

	now := s.now()
	nextSeq := run.LastEventSeq + 1
	ev := domain.Event{
		ID:             s.seqGen.Add(1),
		RunID:          req.RunID,
		Seq:            nextSeq,
		EventType:      domain.EventToolCallStarted,
		StepName:       req.StepName,
		WorkerID:       req.WorkerID,
		FencingToken:   req.FencingToken,
		IdempotencyKey: req.IdempotencyKey,
		ToolCapability: req.Capability,
		Payload:        sanitizedPayload,
		CreatedAt:      now,
	}

	s.events[req.RunID] = append(s.events[req.RunID], ev)
	run.LastEventSeq = nextSeq
	run.UpdatedAt = now
	if req.LeaseTTL > 0 {
		exp := now.Add(req.LeaseTTL)
		run.LeaseExpiresAt = &exp
	}
	s.runs[req.RunID] = run

	return &store.ToolClaimResult{
		Status:       store.ToolClaimAcquired,
		StartedEvent: &ev,
		LastEventSeq: nextSeq,
	}, nil
}

func (s *Store) CommitTransaction(_ context.Context, req store.CommitRequest) (*store.CommitResult, error) {
	// Sanitize and validate all payloads before entering commit lock.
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

	s.mu.Lock()
	defer s.mu.Unlock()

	run, ok := s.runs[req.RunID]
	if !ok {
		return nil, domain.ErrNotFound
	}

	if run.Status != domain.RunStatusRunning || run.LeaseOwner != req.WorkerID || run.FencingToken != req.FencingToken {
		return nil, domain.ErrLeaseLost
	}

	now := s.now()
	nextSeq := run.LastEventSeq
	appended := make([]domain.Event, 0, len(req.Events))
	for i, evIn := range req.Events {
		if evIn.IdempotencyKey != "" && (evIn.EventType == domain.EventToolCallStarted || evIn.EventType == domain.EventToolCallCompleted) {
			if hasToolEvent(s.events[req.RunID], evIn.IdempotencyKey, evIn.EventType) || hasToolEvent(appended, evIn.IdempotencyKey, evIn.EventType) {
				return nil, fmt.Errorf("duplicate %s for idempotency_key %q", evIn.EventType, evIn.IdempotencyKey)
			}
		}

		nextSeq++
		ev := domain.Event{
			ID:             s.seqGen.Add(1),
			RunID:          req.RunID,
			Seq:            nextSeq,
			EventType:      evIn.EventType,
			StepName:       evIn.StepName,
			WorkerID:       req.WorkerID,
			FencingToken:   req.FencingToken,
			IdempotencyKey: evIn.IdempotencyKey,
			ToolCapability: evIn.ToolCapability,
			Payload:        sanitizedPayloads[i],
			CreatedAt:      now,
		}
		appended = append(appended, ev)
	}

	var savedCkpt *domain.Checkpoint
	if req.Checkpoint != nil {
		ckptID := req.Checkpoint.ID
		if ckptID == "" {
			ckptID = s.nextID("ckpt")
		}
		ckpt := domain.Checkpoint{
			ID:                 ckptID,
			RunID:              req.RunID,
			ThreadID:           run.ThreadID,
			StepName:           req.Checkpoint.StepName,
			CoveredEventSeq:    nextSeq,
			StateSnapshot:      sanitizedSnap,
			PendingWrites:      sanitizedPW,
			ParentCheckpointID: req.Checkpoint.ParentCheckpointID,
			CreatedAt:          now,
		}
		for _, existing := range s.checkpoints[req.RunID] {
			if existing.CoveredEventSeq == ckpt.CoveredEventSeq {
				return nil, fmt.Errorf("duplicate checkpoint covered_event_seq %d", ckpt.CoveredEventSeq)
			}
		}
		savedCkpt = &ckpt
	}

	s.events[req.RunID] = append(s.events[req.RunID], appended...)
	if savedCkpt != nil {
		s.checkpoints[req.RunID] = append(s.checkpoints[req.RunID], *savedCkpt)
	}

	run.LastEventSeq = nextSeq
	run.UpdatedAt = now
	if req.LeaseTTL > 0 {
		exp := now.Add(req.LeaseTTL)
		run.LeaseExpiresAt = &exp
	}
	if len(sanitizedOut) > 0 {
		run.OutputPayload = sanitizedOut
	}
	if req.ErrorMessage != "" {
		run.ErrorMessage = domain.SanitizeErrorMessage(req.ErrorMessage)
	}
	if req.NextStatus != nil {
		run.Status = *req.NextStatus
		if *req.NextStatus != domain.RunStatusRunning {
			run.LeaseOwner = ""
			run.LeaseExpiresAt = nil
		}
		if *req.NextStatus == domain.RunStatusCompleted || *req.NextStatus == domain.RunStatusFailed || *req.NextStatus == domain.RunStatusCancelled {
			t := now
			run.CompletedAt = &t
		}
	}
	s.runs[req.RunID] = run

	return &store.CommitResult{
		LastEventSeq: nextSeq,
		Events:       appended,
		Checkpoint:   savedCkpt,
	}, nil
}

func (s *Store) GetRun(_ context.Context, runID string) (domain.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	run, ok := s.runs[runID]
	if !ok {
		return domain.Run{}, domain.ErrNotFound
	}
	return cloneRun(run), nil
}

func (s *Store) ListEvents(_ context.Context, runID string) ([]domain.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.runs[runID]; !ok {
		return nil, domain.ErrNotFound
	}
	evs := s.events[runID]
	out := make([]domain.Event, len(evs))
	copy(out, evs)
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out, nil
}

func (s *Store) ListCheckpoints(_ context.Context, runID string) ([]domain.Checkpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.runs[runID]; !ok {
		return nil, domain.ErrNotFound
	}
	ckpts := s.checkpoints[runID]
	out := make([]domain.Checkpoint, len(ckpts))
	copy(out, ckpts)
	sort.Slice(out, func(i, j int) bool { return out[i].CoveredEventSeq < out[j].CoveredEventSeq })
	return out, nil
}

func (s *Store) ListRuns(ctx context.Context, tenantID string, limit int) ([]domain.Run, error) {
	return s.ListRunsByTrace(ctx, tenantID, "", limit)
}

func (s *Store) ListRunsByTrace(_ context.Context, tenantID, traceID string, limit int) ([]domain.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if limit <= 0 {
		limit = 50
	}
	out := make([]domain.Run, 0)
	for i := len(s.runOrder) - 1; i >= 0 && len(out) < limit; i-- {
		r := s.runs[s.runOrder[i]]
		if tenantID != "" && r.TenantID != tenantID {
			continue
		}
		if traceID != "" && r.TraceID != traceID {
			continue
		}
		out = append(out, cloneRun(r))
	}
	return out, nil
}

func (s *Store) GetCheckpoint(_ context.Context, runID, checkpointID string) (domain.Checkpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.runs[runID]; !ok {
		return domain.Checkpoint{}, domain.ErrNotFound
	}
	for _, c := range s.checkpoints[runID] {
		if c.ID == checkpointID {
			return c, nil
		}
	}
	return domain.Checkpoint{}, domain.ErrInvalidCheckpoint
}

func (s *Store) RecordSpan(_ context.Context, span domain.Span) error {
	attrs, err := domain.SanitizeJSONObject(span.Attributes)
	if err != nil {
		return fmt.Errorf("span attributes: %w", err)
	}
	span.Attributes = attrs
	span.ErrorMessage = domain.SanitizeErrorMessage(span.ErrorMessage)

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.runs[span.RunID]; !ok {
		return domain.ErrNotFound
	}
	if span.SpanID != "" {
		for _, existing := range s.spans[span.RunID] {
			if existing.SpanID == span.SpanID {
				return nil
			}
		}
	}
	if span.ID == "" {
		span.ID = s.nextID("span")
	}
	if span.CreatedAt.IsZero() {
		span.CreatedAt = s.now()
	}
	s.spans[span.RunID] = append(s.spans[span.RunID], span)
	return nil
}

func (s *Store) ListSpans(_ context.Context, runID string) ([]domain.Span, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.runs[runID]; !ok {
		return nil, domain.ErrNotFound
	}
	sps := s.spans[runID]
	out := make([]domain.Span, len(sps))
	copy(out, sps)
	sort.Slice(out, func(i, j int) bool { return out[i].StartedAt.Before(out[j].StartedAt) })
	return out, nil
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
		s.mu.Lock()
		existingID, exists := s.idempotency[parent.TenantID+"\x00"+in.IdempotencyKey]
		var existing domain.Run
		if exists {
			existing = cloneRun(s.runs[existingID])
		}
		s.mu.Unlock()
		if exists {
			if err := store.ValidateIdempotentMatch(existing, store.CreateRunInput{
				TaskType:               parent.TaskType,
				ParentRunID:            parent.ID,
				ForkedFromCheckpointID: ckpt.ID,
				ForkSideEffectMode:     mode,
				ModelID:                in.ModelID,
				PromptVersion:          in.PromptVersion,
			}); err != nil {
				return domain.Run{}, false, err
			}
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
		TraceID:                fmt.Sprintf("trace-fork-%d", s.seqGen.Add(1)),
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

func (s *Store) ResolveApproval(_ context.Context, in store.ResolveApprovalInput) (domain.Run, bool, error) {
	if in.IdempotencyKey == "" {
		return domain.Run{}, false, errors.New("approval resolution requires non-empty idempotency_key")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	run, ok := s.runs[in.RunID]
	if !ok {
		return domain.Run{}, false, domain.ErrNotFound
	}
	for _, ev := range s.events[in.RunID] {
		if ev.EventType == domain.EventApprovalResolved && ev.IdempotencyKey == in.IdempotencyKey {
			return cloneRun(run), false, nil
		}
	}
	if run.Status != domain.RunStatusWaitingApproval {
		return domain.Run{}, false, domain.ErrInvalidApprovalState
	}

	requiredRole := store.ExtractRequiredApprovalRole(s.events[in.RunID])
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

	now := s.now()
	nextSeq := run.LastEventSeq + 1
	nextStatus := domain.RunStatusQueued
	if in.Decision == "rejected" {
		nextStatus = domain.RunStatusCancelled
		t := now
		run.CompletedAt = &t
		run.OutputPayload = domain.RedactPayload(map[string]any{
			"approval_decision": "rejected",
			"decision":          "rejected",
		})
	}
	run.Status = nextStatus
	run.LastEventSeq = nextSeq
	run.UpdatedAt = now
	run.LeaseOwner = ""
	run.LeaseExpiresAt = nil
	s.runs[in.RunID] = run

	s.events[in.RunID] = append(s.events[in.RunID], domain.Event{
		ID:             s.seqGen.Add(1),
		RunID:          in.RunID,
		Seq:            nextSeq,
		EventType:      domain.EventApprovalResolved,
		IdempotencyKey: in.IdempotencyKey,
		FencingToken:   run.FencingToken,
		Payload:        payload,
		CreatedAt:      now,
	})
	return cloneRun(run), true, nil
}

func (s *Store) SaveEvalReport(_ context.Context, report domain.EvalReport) (domain.EvalReport, error) {
	summary, err := domain.SanitizeJSONObject(report.SummaryPayload)
	if err != nil {
		return domain.EvalReport{}, fmt.Errorf("eval summary_payload: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if report.ID == "" {
		report.ID = s.nextID("eval")
	}
	if report.CreatedAt.IsZero() {
		report.CreatedAt = s.now()
	}
	report.SummaryPayload = summary
	s.evalReports = append(s.evalReports, report)
	return report, nil
}

func (s *Store) ListEvalReports(_ context.Context, tenantID string, limit int) ([]domain.EvalReport, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 {
		limit = 20
	}
	var out []domain.EvalReport
	for i := len(s.evalReports) - 1; i >= 0 && len(out) < limit; i-- {
		r := s.evalReports[i]
		if tenantID != "" && r.TenantID != tenantID {
			continue
		}
		out = append(out, r)
	}
	return out, nil
}

func hasToolEvent(evs []domain.Event, key string, evType domain.EventType) bool {
	for _, ev := range evs {
		if ev.IdempotencyKey == key && ev.EventType == evType {
			return true
		}
	}
	return false
}

func cloneRun(r domain.Run) domain.Run {
	if r.LeaseExpiresAt != nil {
		t := *r.LeaseExpiresAt
		r.LeaseExpiresAt = &t
	}
	if r.CompletedAt != nil {
		t := *r.CompletedAt
		r.CompletedAt = &t
	}
	r.InputPayload = append(json.RawMessage(nil), r.InputPayload...)
	if len(r.OutputPayload) > 0 {
		r.OutputPayload = append(json.RawMessage(nil), r.OutputPayload...)
	}
	return r
}
