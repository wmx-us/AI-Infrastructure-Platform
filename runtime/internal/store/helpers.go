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

// BuildForkInputPayload merges a checkpoint's pre-step snapshot with sanitized fork overrides
// using json.Decoder.UseNumber() so 64-bit integer IDs remain exact.
func BuildForkInputPayload(snapshot json.RawMessage, overrides json.RawMessage) (json.RawMessage, json.RawMessage, error) {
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

	for k, v := range overMap {
		baseMap[k] = v
	}

	merged, err := json.Marshal(baseMap)
	if err != nil {
		return nil, nil, err
	}
	return merged, cleanOverrides, nil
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
func ComputeRunDiff(
	base domain.Run,
	baseSpans []domain.Span,
	compare domain.Run,
	compareSpans []domain.Span,
	sharedCkpt *domain.Checkpoint,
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

	if sharedCkpt != nil && compare.ForkedFromCheckpointID == sharedCkpt.ID &&
		(compare.ParentRunID == base.ID || base.ForkedFromCheckpointID == sharedCkpt.ID) {
		res.Mode = "fork_aligned"
		res.SharedCkptID = sharedCkpt.ID

		if compare.ParentRunID == base.ID {
			res.BasePrefix, res.BasePostFork = splitSpansAtCheckpoint(baseSpans, sharedCkpt.CreatedAt)
		} else {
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
