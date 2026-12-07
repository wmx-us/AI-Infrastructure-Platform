package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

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

// ValidateIdempotentMatch verifies that reusing an existing idempotency_key matches
// the original run's parent lineage, checkpoint, fork mode, task type, model, and prompt.
func ValidateIdempotentMatch(existing domain.Run, in CreateRunInput) error {
	mode, err := ValidateForkMode(in.ForkSideEffectMode)
	if err != nil {
		return err
	}
	if existing.ParentRunID != in.ParentRunID ||
		existing.ForkedFromCheckpointID != in.ForkedFromCheckpointID ||
		existing.ForkSideEffectMode != mode {
		return fmt.Errorf("%w: idempotency_key reused across different parent, checkpoint, or fork mode", domain.ErrIdempotencyConflict)
	}
	if in.TaskType != "" && existing.TaskType != in.TaskType {
		return fmt.Errorf("%w: idempotency_key reused with different task_type", domain.ErrIdempotencyConflict)
	}
	if in.ModelID != "" && existing.ModelID != "" && existing.ModelID != in.ModelID {
		return fmt.Errorf("%w: idempotency_key reused with different model_id", domain.ErrIdempotencyConflict)
	}
	if in.PromptVersion != "" && existing.PromptVersion != "" && existing.PromptVersion != in.PromptVersion {
		return fmt.Errorf("%w: idempotency_key reused with different prompt_version", domain.ErrIdempotencyConflict)
	}
	if in.ParentRunID != "" && len(in.ForkOverrides) > 0 && len(existing.ForkOverrides) > 0 {
		sanNew, err1 := domain.SanitizeJSONObject(in.ForkOverrides)
		sanOld, err2 := domain.SanitizeJSONObject(existing.ForkOverrides)
		if err1 == nil && err2 == nil && !bytes.Equal(sanNew, sanOld) {
			return fmt.Errorf("%w: idempotency_key reused with different fork_overrides", domain.ErrIdempotencyConflict)
		}
	}
	return nil
}

// ResolveParentStepKey returns the logical or recorded idempotency key for stepName on parent,
// handling pre-intent boundaries where tool_call_started has not yet been persisted.
func ResolveParentStepKey(parent domain.Run, parentEvents []domain.Event, stepName string) string {
	for _, ev := range parentEvents {
		if ev.EventType == domain.EventToolCallStarted && ev.StepName == stepName && ev.IdempotencyKey != "" {
			return ev.IdempotencyKey
		}
	}
	if parent.ForkSideEffectMode == domain.ForkSideEffectContinueSameOperation {
		if key, ok := ExtractInheritedToolKeys(parent.ForkOverrides)[stepName]; ok && key != "" {
			return key
		}
	}
	return fmt.Sprintf("%s:%s", parent.ID, stepName)
}

// BuildForkMetadata merges a checkpoint's pre-step snapshot with sanitized fork overrides
// and preserves inherited business operation idempotency keys strictly according to targetMode.
func BuildForkMetadata(
	snapshot json.RawMessage,
	overrides json.RawMessage,
	parent domain.Run,
	parentEvents []domain.Event,
	ckpt domain.Checkpoint,
	targetMode domain.ForkSideEffectMode,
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

	// Never let caller override internal inherited key tracking directly;
	// new_operation forks intentionally start with a clean slate.
	delete(overMap, "_inherited_tool_keys")
	for k, v := range overMap {
		baseMap[k] = v
	}

	if targetMode == domain.ForkSideEffectContinueSameOperation {
		inherited := make(map[string]string)
		if parent.ForkSideEffectMode == domain.ForkSideEffectContinueSameOperation {
			for k, v := range ExtractInheritedToolKeys(parent.ForkOverrides) {
				inherited[k] = v
			}
		}
		if ckpt.StepName == "plan_step" || ckpt.StepName == "tool_step" {
			inherited["tool_step"] = ResolveParentStepKey(parent, parentEvents, "tool_step")
		}
		for _, ev := range parentEvents {
			if ev.Seq > ckpt.CoveredEventSeq && ev.EventType == domain.EventToolCallStarted && ev.StepName != "" && ev.IdempotencyKey != "" {
				inherited[ev.StepName] = ev.IdempotencyKey
			}
		}
		if len(inherited) > 0 {
			overMap["_inherited_tool_keys"] = inherited
		}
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

// ResolveEffectiveToolKey resolves the operation key for stepName on run, always honoring
// an already-persisted tool_call_started event on run itself first, then walking live lineage
// so legacy 0005/0006 upgrades never mutate an in-flight operation or leak stale ancestor keys.
func ResolveEffectiveToolKey(ctx context.Context, st RunStore, run domain.Run, stepName string) string {
	if st != nil && run.ID != "" {
		if ownEvs, err := st.ListEvents(ctx, run.ID); err == nil {
			for _, ev := range ownEvs {
				if ev.EventType == domain.EventToolCallStarted && ev.StepName == stepName && ev.IdempotencyKey != "" {
					return ev.IdempotencyKey
				}
			}
		}
	}
	if run.ForkSideEffectMode != domain.ForkSideEffectContinueSameOperation || run.ParentRunID == "" {
		return fmt.Sprintf("%s:%s", run.ID, stepName)
	}
	if st != nil {
		cur := run
		visited := map[string]bool{cur.ID: true}
		for cur.ForkSideEffectMode == domain.ForkSideEffectContinueSameOperation && cur.ParentRunID != "" && !visited[cur.ParentRunID] {
			visited[cur.ParentRunID] = true
			parent, err := st.GetRun(ctx, cur.ParentRunID)
			if err != nil {
				break
			}
			parentEvs, _ := st.ListEvents(ctx, parent.ID)
			for _, ev := range parentEvs {
				if ev.EventType == domain.EventToolCallStarted && ev.StepName == stepName && ev.IdempotencyKey != "" {
					return ev.IdempotencyKey
				}
			}
			if parent.ParentRunID == "" || parent.ForkSideEffectMode == domain.ForkSideEffectNewOperation {
				return fmt.Sprintf("%s:%s", parent.ID, stepName)
			}
			cur = parent
		}
	}
	if key := ResolveToolIdempotencyKey(run, stepName); key != "" {
		return key
	}
	return fmt.Sprintf("%s:%s", run.ID, stepName)
}

// BuildForkPreview collects side-effect tool_call_started events occurring after ckpt.CoveredEventSeq,
// or predicts pending side-effect execution whenever tool_step has not yet completed before ckpt.
func BuildForkPreview(parent domain.Run, ckpt domain.Checkpoint, events []domain.Event) ForkPreviewResult {
	preview := ForkPreviewResult{
		ParentRunID:               parent.ID,
		ParentStatus:              string(parent.Status),
		CheckpointID:              ckpt.ID,
		StepName:                  ckpt.StepName,
		CoveredEventSeq:           ckpt.CoveredEventSeq,
		ReexecutedSideEffectSteps: []SideEffectStepPreview{},
	}
	toolCompletedBeforeCkpt := false
	for _, ev := range events {
		if ev.Seq <= ckpt.CoveredEventSeq {
			if ev.EventType == domain.EventToolCallCompleted && ev.StepName == "tool_step" {
				toolCompletedBeforeCkpt = true
			}
			continue
		}
		if ev.EventType != domain.EventToolCallStarted {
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
	if len(preview.ReexecutedSideEffectSteps) == 0 &&
		!toolCompletedBeforeCkpt &&
		(ckpt.StepName == "plan_step" || ckpt.StepName == "tool_step") {
		preview.ReexecutedSideEffectSteps = append(preview.ReexecutedSideEffectSteps, SideEffectStepPreview{
			Seq:            0,
			StepName:       "tool_step",
			ToolName:       "echo_tool",
			Capability:     domain.ToolCapabilityIdempotent,
			IdempotencyKey: ResolveParentStepKey(parent, events, "tool_step"),
			Predicted:      true,
		})
	}
	return preview
}

// ComputeAncestorPrefix walks a run's fork ancestors and sums all reused pre-fork spans.
func ComputeAncestorPrefix(ctx context.Context, st RunStore, run domain.Run) (SpanTotals, error) {
	const maxAncestorDepth = 4096
	var total SpanTotals
	visited := map[string]bool{run.ID: true}
	cur := run
	for cur.ParentRunID != "" && cur.ForkedFromCheckpointID != "" {
		if len(visited) >= maxAncestorDepth {
			return SpanTotals{}, fmt.Errorf("fork lineage depth exceeded %d hops", maxAncestorDepth)
		}
		if visited[cur.ParentRunID] {
			return SpanTotals{}, fmt.Errorf("cycle detected in fork lineage at run %s", cur.ParentRunID)
		}
		visited[cur.ParentRunID] = true
		parent, err := st.GetRun(ctx, cur.ParentRunID)
		if err != nil {
			return SpanTotals{}, fmt.Errorf("load ancestor run %s: %w", cur.ParentRunID, err)
		}
		ckpt, err := st.GetCheckpoint(ctx, parent.ID, cur.ForkedFromCheckpointID)
		if err != nil {
			return SpanTotals{}, fmt.Errorf("load ancestor checkpoint %s on %s: %w", cur.ForkedFromCheckpointID, parent.ID, err)
		}
		parentSpans, err := st.ListSpans(ctx, parent.ID)
		if err != nil {
			return SpanTotals{}, fmt.Errorf("load ancestor spans on %s: %w", parent.ID, err)
		}
		localPrefix, _ := SplitSpansAtCheckpoint(parentSpans, ckpt)
		total = AddSpanTotals(total, localPrefix)
		cur = parent
	}
	finalizePricingStatus(&total)
	return total, nil
}

// ComputeRunDiffFromStore resolves full ancestor lineage (including cross-boundary siblings)
// and computes aligned run diffs without swallowing ancestor lookup errors.
func ComputeRunDiffFromStore(ctx context.Context, st RunStore, baseRunID, compareRunID string) (RunDiffResult, error) {
	base, err := st.GetRun(ctx, baseRunID)
	if err != nil {
		return RunDiffResult{}, err
	}
	compare, err := st.GetRun(ctx, compareRunID)
	if err != nil {
		return RunDiffResult{}, err
	}
	baseSpans, err := st.ListSpans(ctx, baseRunID)
	if err != nil {
		return RunDiffResult{}, err
	}
	compareSpans, err := st.ListSpans(ctx, compareRunID)
	if err != nil {
		return RunDiffResult{}, err
	}

	if compare.ForkedFromCheckpointID != "" && compare.ParentRunID == base.ID {
		ck, err := st.GetCheckpoint(ctx, base.ID, compare.ForkedFromCheckpointID)
		if err != nil {
			return RunDiffResult{}, err
		}
		baseAnc, err := ComputeAncestorPrefix(ctx, st, base)
		if err != nil {
			return RunDiffResult{}, err
		}
		return ComputeRunDiffWithPrefixes(base, baseSpans, compare, compareSpans, &ck, nil, baseAnc, SpanTotals{}), nil
	}

	if base.ParentRunID != "" && base.ParentRunID == compare.ParentRunID &&
		base.ForkedFromCheckpointID != "" && compare.ForkedFromCheckpointID != "" {
		parentRun, err := st.GetRun(ctx, base.ParentRunID)
		if err != nil {
			return RunDiffResult{}, err
		}
		parentAnc, err := ComputeAncestorPrefix(ctx, st, parentRun)
		if err != nil {
			return RunDiffResult{}, err
		}
		parentSpans, err := st.ListSpans(ctx, parentRun.ID)
		if err != nil {
			return RunDiffResult{}, err
		}
		ckBase, err := st.GetCheckpoint(ctx, parentRun.ID, base.ForkedFromCheckpointID)
		if err != nil {
			return RunDiffResult{}, err
		}
		if base.ForkedFromCheckpointID == compare.ForkedFromCheckpointID {
			return ComputeRunDiffWithPrefixes(base, baseSpans, compare, compareSpans, &ckBase, parentSpans, SpanTotals{}, parentAnc), nil
		}
		ckCmp, err := st.GetCheckpoint(ctx, parentRun.ID, compare.ForkedFromCheckpointID)
		if err != nil {
			return RunDiffResult{}, err
		}
		return ComputeCrossBoundarySiblingDiff(base, baseSpans, ckBase, compare, compareSpans, ckCmp, parentSpans, parentAnc), nil
	}

	return ComputeRunDiffWithPrefixes(base, baseSpans, compare, compareSpans, nil, nil, SpanTotals{}, SpanTotals{}), nil
}

// ComputeCrossBoundarySiblingDiff aligns two sibling branches forked from the same parent
// at different checkpoints by folding each branch's inherited parent-segment spans into post-shared work.
func ComputeCrossBoundarySiblingDiff(
	base domain.Run,
	baseSpans []domain.Span,
	ckBase domain.Checkpoint,
	compare domain.Run,
	compareSpans []domain.Span,
	ckCmp domain.Checkpoint,
	parentSpans []domain.Span,
	parentAncestor SpanTotals,
) RunDiffResult {
	baseLocalPref, _ := SplitSpansAtCheckpoint(parentSpans, ckBase)
	cmpLocalPref, _ := SplitSpansAtCheckpoint(parentSpans, ckCmp)

	sharedCkpt := ckBase
	sharedLocal := baseLocalPref
	if ckCmp.CoveredEventSeq < ckBase.CoveredEventSeq || pipelineStepRank(ckCmp.StepName) < pipelineStepRank(ckBase.StepName) {
		sharedCkpt = ckCmp
		sharedLocal = cmpLocalPref
	}

	sharedPrefix := AddSpanTotals(parentAncestor, sharedLocal)
	baseExtra := subtractSpanTotals(baseLocalPref, sharedLocal)
	cmpExtra := subtractSpanTotals(cmpLocalPref, sharedLocal)

	basePost := AddSpanTotals(baseExtra, sumWorkSpans(baseSpans))
	cmpPost := AddSpanTotals(cmpExtra, sumWorkSpans(compareSpans))
	effTotal := AddSpanTotals(sharedPrefix, cmpCmpOrPost(cmpPost))

	res := RunDiffResult{
		Mode:           "fork_aligned",
		SharedCkptID:   sharedCkpt.ID,
		AncestorPrefix: parentAncestor,
		BasePrefix:     sharedPrefix,
		Base: RunVersionMetadata{
			RunID: base.ID, Status: string(base.Status), ModelID: base.ModelID,
			PromptVersion: base.PromptVersion, PricingVersion: base.PricingVersion, ForkedFromCheckpointID: base.ForkedFromCheckpointID,
		},
		Compare: RunVersionMetadata{
			RunID: compare.ID, Status: string(compare.Status), ModelID: compare.ModelID,
			PromptVersion: compare.PromptVersion, PricingVersion: compare.PricingVersion, ForkedFromCheckpointID: compare.ForkedFromCheckpointID,
		},
		BasePostFork:    basePost,
		ComparePostFork: cmpPost,
		EffectiveTotal:  effTotal,
		DeltaPostFork: SpanTotals{
			DurationMs:          cmpPost.DurationMs - basePost.DurationMs,
			InputTokens:         cmpPost.InputTokens - basePost.InputTokens,
			OutputTokens:        cmpPost.OutputTokens - basePost.OutputTokens,
			CostMicros:          cmpPost.CostMicros - basePost.CostMicros,
			SpanCount:           cmpPost.SpanCount - basePost.SpanCount,
			UnknownPricingSpans: cmpPost.UnknownPricingSpans - basePost.UnknownPricingSpans,
		},
	}
	res.PricingStatus = combinePricingStatus(basePost, effTotal)
	return res
}

func cmpCmpOrPost(t SpanTotals) SpanTotals { return t }

func subtractSpanTotals(a, b SpanTotals) SpanTotals {
	out := SpanTotals{
		DurationMs:          maxZero(a.DurationMs - b.DurationMs),
		InputTokens:         maxZero(a.InputTokens - b.InputTokens),
		OutputTokens:        maxZero(a.OutputTokens - b.OutputTokens),
		CostMicros:          maxZero(a.CostMicros - b.CostMicros),
		SpanCount:           maxZeroInt(a.SpanCount - b.SpanCount),
		UnknownPricingSpans: maxZeroInt(a.UnknownPricingSpans - b.UnknownPricingSpans),
	}
	finalizePricingStatus(&out)
	return out
}

func maxZero(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}

func maxZeroInt(v int) int {
	if v < 0 {
		return 0
	}
	return v
}

// ComputeRunDiff computes fair Post-Fork Delta vs Effective Total (or paired full-run diff).
// Preserved for unit/direct callers without multi-generation ancestor prefixes.
func ComputeRunDiff(
	base domain.Run,
	baseSpans []domain.Span,
	compare domain.Run,
	compareSpans []domain.Span,
	sharedCkpt *domain.Checkpoint,
	ancestorSpans []domain.Span,
) RunDiffResult {
	return ComputeRunDiffWithPrefixes(base, baseSpans, compare, compareSpans, sharedCkpt, ancestorSpans, SpanTotals{}, SpanTotals{})
}

// ComputeRunDiffWithPrefixes computes aligned Post-Fork Delta and Effective Total including
// multi-generation ancestor prefixes.
func ComputeRunDiffWithPrefixes(
	base domain.Run,
	baseSpans []domain.Span,
	compare domain.Run,
	compareSpans []domain.Span,
	sharedCkpt *domain.Checkpoint,
	parentSpans []domain.Span,
	baseAncestorPrefix SpanTotals,
	parentAncestorPrefix SpanTotals,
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
			localPrefix, postFork := SplitSpansAtCheckpoint(baseSpans, *sharedCkpt)
			res.AncestorPrefix = baseAncestorPrefix
			res.BasePrefix = AddSpanTotals(baseAncestorPrefix, localPrefix)
			res.BasePostFork = postFork
		} else {
			parentLocalPrefix, _ := SplitSpansAtCheckpoint(parentSpans, *sharedCkpt)
			res.AncestorPrefix = parentAncestorPrefix
			res.BasePrefix = AddSpanTotals(parentAncestorPrefix, parentLocalPrefix)
			res.BasePostFork = sumWorkSpans(baseSpans)
		}
		res.ComparePostFork = sumWorkSpans(compareSpans)
		res.EffectiveTotal = AddSpanTotals(res.BasePrefix, res.ComparePostFork)
	} else {
		res.BasePostFork = sumWorkSpans(baseSpans)
		res.ComparePostFork = sumWorkSpans(compareSpans)
		res.EffectiveTotal = res.ComparePostFork
	}

	res.DeltaPostFork = SpanTotals{
		DurationMs:          res.ComparePostFork.DurationMs - res.BasePostFork.DurationMs,
		InputTokens:         res.ComparePostFork.InputTokens - res.BasePostFork.InputTokens,
		OutputTokens:        res.ComparePostFork.OutputTokens - res.BasePostFork.OutputTokens,
		CostMicros:          res.ComparePostFork.CostMicros - res.BasePostFork.CostMicros,
		SpanCount:           res.ComparePostFork.SpanCount - res.BasePostFork.SpanCount,
		UnknownPricingSpans: res.ComparePostFork.UnknownPricingSpans - res.BasePostFork.UnknownPricingSpans,
	}
	res.PricingStatus = combinePricingStatus(res.BasePostFork, res.EffectiveTotal)
	return res
}

// SplitSpansAtCheckpoint partitions spans into pre-checkpoint prefix and post-checkpoint work,
// preferring deterministic pipeline step ordering when standard steps match.
func SplitSpansAtCheckpoint(spans []domain.Span, ckpt domain.Checkpoint) (prefix SpanTotals, post SpanTotals) {
	ckptRank := pipelineStepRank(ckpt.StepName)
	for _, sp := range spans {
		if sp.SpanKind == domain.SpanKindRun || sp.SpanKind == domain.SpanKindCheckpoint {
			continue
		}
		spRank := pipelineStepRank(sp.StepName)
		if ckptRank > 0 && spRank > 0 {
			if spRank < ckptRank {
				addSpan(&prefix, sp)
			} else {
				addSpan(&post, sp)
			}
			continue
		}
		if !sp.StartedAt.After(ckpt.CreatedAt) {
			addSpan(&prefix, sp)
		} else {
			addSpan(&post, sp)
		}
	}
	finalizePricingStatus(&prefix)
	finalizePricingStatus(&post)
	return prefix, post
}

func pipelineStepRank(step string) int {
	switch step {
	case "plan_step":
		return 1
	case "tool_step":
		return 2
	case "synthesize_step":
		return 3
	default:
		return 0
	}
}

// AddSpanTotals returns the component-wise sum of two SpanTotals.
func AddSpanTotals(a, b SpanTotals) SpanTotals {
	out := SpanTotals{
		DurationMs:          a.DurationMs + b.DurationMs,
		InputTokens:         a.InputTokens + b.InputTokens,
		OutputTokens:        a.OutputTokens + b.OutputTokens,
		CostMicros:          a.CostMicros + b.CostMicros,
		SpanCount:           a.SpanCount + b.SpanCount,
		UnknownPricingSpans: a.UnknownPricingSpans + b.UnknownPricingSpans,
	}
	finalizePricingStatus(&out)
	return out
}

func sumWorkSpans(spans []domain.Span) SpanTotals {
	var total SpanTotals
	for _, sp := range spans {
		if sp.SpanKind == domain.SpanKindRun || sp.SpanKind == domain.SpanKindCheckpoint {
			continue
		}
		addSpan(&total, sp)
	}
	finalizePricingStatus(&total)
	return total
}

func addSpan(t *SpanTotals, sp domain.Span) {
	t.DurationMs += sp.DurationMs
	t.InputTokens += sp.InputTokens
	t.OutputTokens += sp.OutputTokens
	t.CostMicros += sp.CostMicros
	t.SpanCount++
	if isUnknownPricingSpan(sp) {
		t.UnknownPricingSpans++
	}
}

func isUnknownPricingSpan(sp domain.Span) bool {
	if len(sp.Attributes) == 0 {
		return false
	}
	var attrs map[string]any
	if err := json.Unmarshal(sp.Attributes, &attrs); err != nil {
		return false
	}
	status, _ := attrs["cost_status"].(string)
	return status == "unknown_pricing" || status == "unknown_usage"
}

func finalizePricingStatus(t *SpanTotals) {
	if t.UnknownPricingSpans == 0 {
		t.PricingStatus = "complete"
	} else if t.UnknownPricingSpans >= t.SpanCount && t.SpanCount > 0 {
		t.PricingStatus = "unknown_pricing"
	} else {
		t.PricingStatus = "partial_unknown_pricing"
	}
}

func combinePricingStatus(a, b SpanTotals) string {
	if a.UnknownPricingSpans > 0 || b.UnknownPricingSpans > 0 {
		return "partial_unknown_pricing"
	}
	return "complete"
}

// ComputeExportCheckpointPrefixes computes ancestor_prefix and per-checkpoint local prefix
// totals for eval export consumption across arbitrary fork generations.
func ComputeExportCheckpointPrefixes(ctx context.Context, st RunStore, run domain.Run, spans []domain.Span) (SpanTotals, map[string]SpanTotals, error) {
	ancestorPrefix, err := ComputeAncestorPrefix(ctx, st, run)
	if err != nil {
		return SpanTotals{}, nil, err
	}
	ckpts, err := st.ListCheckpoints(ctx, run.ID)
	if err != nil {
		return SpanTotals{}, nil, err
	}
	out := make(map[string]SpanTotals, len(ckpts))
	for _, ck := range ckpts {
		localPrefix, _ := SplitSpansAtCheckpoint(spans, ck)
		out[ck.ID] = localPrefix
	}
	return ancestorPrefix, out, nil
}
