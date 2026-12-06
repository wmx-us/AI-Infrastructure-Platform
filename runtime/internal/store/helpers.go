package store

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
)

// ValidateForkMode validates and normalizes fork_side_effect_mode.
func ValidateForkMode(mode domain.ForkSideEffectMode) (domain.ForkSideEffectMode, error) {
	if mode == "" {
		return domain.ForkSideEffectNewOperation, nil
	}
	if mode == domain.ForkSideEffectNewOperation || mode == domain.ForkSideEffectContinueSameOperation {
		return mode, nil
	}
	return "", fmt.Errorf("%w: %q", domain.ErrInvalidForkMode, mode)
}

// BuildForkMetadata merges a checkpoint's pre-step snapshot with sanitized fork overrides
// and preserves inherited business operation idempotency keys across multi-generation forks.
func BuildForkMetadata(
	snapshot json.RawMessage,
	overrides json.RawMessage,
	parent domain.Run,
	parentEvents []domain.Event,
	coveredSeq int64,
) (mergedInput json.RawMessage, storedOverrides json.RawMessage, err error) {
	cleanSnap, err := domain.SanitizeJSONObject(snapshot)
	if err != nil {
		return nil, nil, fmt.Errorf("checkpoint snapshot: %w", err)
	}
	cleanOverrides, err := domain.SanitizeJSONObject(overrides)
	if err != nil {
		return nil, nil, fmt.Errorf("fork_overrides: %w", err)
	}

	baseMap, err := decodeObjectUseNumber(cleanSnap)
	if err != nil {
		return nil, nil, err
	}
	overMap, err := decodeObjectUseNumber(cleanOverrides)
	if err != nil {
		return nil, nil, err
	}

	// Never let caller override internal inherited key tracking directly.
	delete(overMap, "_inherited_tool_keys")
	for k, v := range overMap {
		baseMap[k] = v
	}

	// Collect inherited tool keys from ancestor fork_overrides plus parent's persisted tool_call_started events.
	inherited := ExtractInheritedToolKeys(parent.ForkOverrides)
	for _, ev := range parentEvents {
		if ev.Seq > coveredSeq && ev.EventType == domain.EventToolCallStarted && ev.StepName != "" && ev.IdempotencyKey != "" {
			inherited[ev.StepName] = ev.IdempotencyKey
		}
	}
	if len(inherited) > 0 {
		overMap["_inherited_tool_keys"] = inherited
	}

	mergedInput, err = json.Marshal(baseMap)
	if err != nil {
		return nil, nil, err
	}
	storedOverrides, err = json.Marshal(overMap)
	if err != nil {
		return nil, nil, err
	}
	return mergedInput, storedOverrides, nil
}

// ExtractInheritedToolKeys extracts the step->idempotency_key map stored in fork_overrides.
func ExtractInheritedToolKeys(forkOverrides json.RawMessage) map[string]string {
	out := make(map[string]string)
	if len(bytes.TrimSpace(forkOverrides)) == 0 {
		return out
	}
	var wrapper struct {
		Inherited map[string]string `json:"_inherited_tool_keys"`
	}
	if err := json.Unmarshal(forkOverrides, &wrapper); err == nil && wrapper.Inherited != nil {
		for k, v := range wrapper.Inherited {
			out[k] = v
		}
	}
	return out
}

// ResolveToolIdempotencyKey selects the deterministic operation key for a step in run:
//   - Under continue_same_operation, preserves the original ancestor key across arbitrarily many fork generations.
//   - Under new_operation (or non-forked run), derives a fresh key scoped to run.ID.
func ResolveToolIdempotencyKey(run domain.Run, stepName string) string {
	if run.ForkSideEffectMode == domain.ForkSideEffectContinueSameOperation {
		inherited := ExtractInheritedToolKeys(run.ForkOverrides)
		if key, ok := inherited[stepName]; ok && key != "" {
			return key
		}
	}
	return fmt.Sprintf("%s:%s", run.ID, stepName)
}

// ExtractRequiredApprovalRole returns the approver_role from the latest approval_requested event, if any.
func ExtractRequiredApprovalRole(events []domain.Event) string {
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].EventType != domain.EventApprovalRequested {
			continue
		}
		var meta struct {
			ApproverRole string `json:"approver_role"`
		}
		if err := json.Unmarshal(events[i].Payload, &meta); err == nil {
			return meta.ApproverRole
		}
		return ""
	}
	return ""
}

// ValidateApprovalRole enforces that callerRole satisfies requiredRole.
func ValidateApprovalRole(requiredRole, callerRole string) error {
	if requiredRole == "" {
		return nil
	}
	if requiredRole == string(domain.RoleAdmin) && callerRole != string(domain.RoleAdmin) {
		return fmt.Errorf("%w: pending approval requires role %q, got %q", domain.ErrForbidden, requiredRole, callerRole)
	}
	if requiredRole != string(domain.RoleAdmin) && callerRole != requiredRole && callerRole != string(domain.RoleAdmin) {
		return fmt.Errorf("%w: pending approval requires role %q, got %q", domain.ErrForbidden, requiredRole, callerRole)
	}
	return nil
}

func decodeObjectUseNumber(raw json.RawMessage) (map[string]any, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return map[string]any{}, nil
	}
	var m map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("%w: %v", domain.ErrInvalidJSON, err)
	}
	if m == nil {
		return map[string]any{}, nil
	}
	return m, nil
}

// BuildForkPreview collects side-effect tool_call_started events occurring after ckpt.CoveredEventSeq.
func BuildForkPreview(runID string, ckpt domain.Checkpoint, events []domain.Event) ForkPreviewResult {
	preview := ForkPreviewResult{
		ParentRunID:               runID,
		CheckpointID:              ckpt.ID,
		StepName:                  ckpt.StepName,
		CoveredEventSeq:           ckpt.CoveredEventSeq,
		ReexecutedSideEffectSteps: []SideEffectStepPreview{},
	}
	for _, ev := range events {
		if ev.Seq <= ckpt.CoveredEventSeq || ev.EventType != domain.EventToolCallStarted {
			continue
		}
		var meta struct {
			ToolName string `json:"tool_name"`
		}
		_ = json.Unmarshal(ev.Payload, &meta)
		preview.ReexecutedSideEffectSteps = append(preview.ReexecutedSideEffectSteps, SideEffectStepPreview{
			Seq:            ev.Seq,
			StepName:       ev.StepName,
			ToolName:       meta.ToolName,
			Capability:     ev.ToolCapability,
			IdempotencyKey: ev.IdempotencyKey,
		})
	}
	return preview
}

// ComputeRunDiff computes fair Post-Fork Delta vs Effective Total (or paired full-run diff).
// Supports both parent-vs-fork AND sibling-vs-sibling comparisons using ancestorSpans for the shared prefix.
func ComputeRunDiff(
	base domain.Run,
	baseSpans []domain.Span,
	compare domain.Run,
	compareSpans []domain.Span,
	sharedCkpt *domain.Checkpoint,
	ancestorSpans []domain.Span,
) RunDiffResult {
	res := RunDiffResult{
		Mode: "full_run_paired",
		Base: RunVersionMetadata{
			RunID:                  base.ID,
			Status:                 string(base.Status),
			ModelID:                base.ModelID,
			PromptVersion:          base.PromptVersion,
			PricingVersion:         base.PricingVersion,
			ForkedFromCheckpointID: base.ForkedFromCheckpointID,
		},
		Compare: RunVersionMetadata{
			RunID:                  compare.ID,
			Status:                 string(compare.Status),
			ModelID:                compare.ModelID,
			PromptVersion:          compare.PromptVersion,
			PricingVersion:         compare.PricingVersion,
			ForkedFromCheckpointID: compare.ForkedFromCheckpointID,
		},
	}

	isParentToFork := sharedCkpt != nil && compare.ForkedFromCheckpointID == sharedCkpt.ID && compare.ParentRunID == base.ID
	isSiblingPair := sharedCkpt != nil &&
		base.ForkedFromCheckpointID != "" &&
		base.ForkedFromCheckpointID == compare.ForkedFromCheckpointID &&
		base.ParentRunID != "" &&
		base.ParentRunID == compare.ParentRunID

	if isParentToFork || isSiblingPair {
		res.Mode = "fork_aligned"
		res.SharedCkptID = sharedCkpt.ID

		if isParentToFork {
			res.BasePrefix, res.BasePostFork = splitSpansAtCheckpoint(baseSpans, sharedCkpt.CreatedAt)
		} else {
			res.BasePrefix, _ = splitSpansAtCheckpoint(ancestorSpans, sharedCkpt.CreatedAt)
			res.BasePostFork = sumWorkSpans(baseSpans)
		}
		res.ComparePostFork = sumWorkSpans(compareSpans)
		res.EffectiveTotal = SpanTotals{
			DurationMs:   res.BasePrefix.DurationMs + res.ComparePostFork.DurationMs,
			InputTokens:  res.BasePrefix.InputTokens + res.ComparePostFork.InputTokens,
			OutputTokens: res.BasePrefix.OutputTokens + res.ComparePostFork.OutputTokens,
			CostMicros:   res.BasePrefix.CostMicros + res.ComparePostFork.CostMicros,
			SpanCount:    res.BasePrefix.SpanCount + res.ComparePostFork.SpanCount,
		}
	} else {
		res.BasePostFork = sumWorkSpans(baseSpans)
		res.ComparePostFork = sumWorkSpans(compareSpans)
		res.EffectiveTotal = res.ComparePostFork
	}

	res.DeltaPostFork = SpanTotals{
		DurationMs:   res.ComparePostFork.DurationMs - res.BasePostFork.DurationMs,
		InputTokens:  res.ComparePostFork.InputTokens - res.BasePostFork.InputTokens,
		OutputTokens: res.ComparePostFork.OutputTokens - res.BasePostFork.OutputTokens,
		CostMicros:   res.ComparePostFork.CostMicros - res.BasePostFork.CostMicros,
		SpanCount:    res.ComparePostFork.SpanCount - res.BasePostFork.SpanCount,
	}
	return res
}

func splitSpansAtCheckpoint(spans []domain.Span, ckptTime time.Time) (prefix SpanTotals, post SpanTotals) {
	for _, sp := range spans {
		if sp.SpanKind == domain.SpanKindRun || sp.SpanKind == domain.SpanKindCheckpoint {
			continue
		}
		if !sp.StartedAt.After(ckptTime) {
			addSpan(&prefix, sp)
		} else {
			addSpan(&post, sp)
		}
	}
	return prefix, post
}

func sumWorkSpans(spans []domain.Span) SpanTotals {
	var total SpanTotals
	for _, sp := range spans {
		if sp.SpanKind == domain.SpanKindRun || sp.SpanKind == domain.SpanKindCheckpoint {
			continue
		}
		addSpan(&total, sp)
	}
	return total
}

func addSpan(t *SpanTotals, sp domain.Span) {
	t.DurationMs += sp.DurationMs
	t.InputTokens += sp.InputTokens
	t.OutputTokens += sp.OutputTokens
	t.CostMicros += sp.CostMicros
	t.SpanCount++
}
