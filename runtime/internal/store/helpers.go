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
// the original run's parent lineage, checkpoint, fork mode, task type, model, prompt,
// pricing_version, and canonical input/override payloads.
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
	if in.PricingVersion != "" && existing.PricingVersion != "" && existing.PricingVersion != in.PricingVersion {
		return fmt.Errorf("%w: idempotency_key reused with different pricing_version", domain.ErrIdempotencyConflict)
	}
	if in.ParentRunID == "" && (len(bytes.TrimSpace(in.InputPayload)) > 0 || len(bytes.TrimSpace(existing.InputPayload)) > 0) {
		canonNew, err1 := canonicalJSONObject(in.InputPayload)
		canonOld, err2 := canonicalJSONObject(existing.InputPayload)
		if err1 == nil && err2 == nil && !bytes.Equal(canonNew, canonOld) {
			return fmt.Errorf("%w: idempotency_key reused with different input_payload", domain.ErrIdempotencyConflict)
		}
	}
	if in.ParentRunID != "" && len(in.ForkOverrides) > 0 && len(existing.ForkOverrides) > 0 {
		canonNew, err1 := canonicalJSONObject(in.ForkOverrides)
		canonOld, err2 := canonicalJSONObject(existing.ForkOverrides)
		if err1 == nil && err2 == nil && !bytes.Equal(canonNew, canonOld) {
			return fmt.Errorf("%w: idempotency_key reused with different fork_overrides", domain.ErrIdempotencyConflict)
		}
	}
	return nil
}

func canonicalJSONObject(raw json.RawMessage) ([]byte, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return []byte("{}"), nil
	}
	sanitized, err := domain.SanitizeJSONObject(raw)
	if err != nil {
		return nil, err
	}
	m, err := decodeObjectUseNumber(sanitized)
	if err != nil {
		return nil, err
	}
	return json.Marshal(m)
}

func resolveStepKeyFromEvents(runID string, events []domain.Event, stepName string) (string, bool, error) {
	completedKeys := make(map[string]struct{})
	var lastCompleted string
	startedKeys := make(map[string]struct{})
	var firstStarted string
	for _, ev := range events {
		if ev.StepName != stepName || ev.IdempotencyKey == "" {
			continue
		}
		switch ev.EventType {
		case domain.EventToolCallCompleted:
			completedKeys[ev.IdempotencyKey] = struct{}{}
			lastCompleted = ev.IdempotencyKey
		case domain.EventToolCallStarted:
			if _, seen := startedKeys[ev.IdempotencyKey]; !seen {
				startedKeys[ev.IdempotencyKey] = struct{}{}
				if firstStarted == "" {
					firstStarted = ev.IdempotencyKey
				}
			}
		}
	}
	if len(completedKeys) > 1 {
		return "", false, fmt.Errorf("%w: conflicting completed keys for run %s step %s", domain.ErrAmbiguousToolKey, runID, stepName)
	}
	if len(completedKeys) == 1 {
		return lastCompleted, true, nil
	}
	if len(startedKeys) > 1 {
		return "", false, fmt.Errorf("%w: multiple unconfirmed started keys for run %s step %s", domain.ErrAmbiguousToolKey, runID, stepName)
	}
	if len(startedKeys) == 1 {
		return firstStarted, true, nil
	}
	return "", false, nil
}

// ResolveParentStepKey returns the confirmed or unambiguous recorded idempotency key for stepName
// on parent, preferring a confirmed tool_call_completed receipt over earlier unconfirmed intents.
func ResolveParentStepKey(parent domain.Run, parentEvents []domain.Event, stepName string) (string, error) {
	if key, found, err := resolveStepKeyFromEvents(parent.ID, parentEvents, stepName); err != nil {
		return "", err
	} else if found {
		return key, nil
	}
	if parent.ForkSideEffectMode == domain.ForkSideEffectContinueSameOperation {
		if key, ok := ExtractInheritedToolKeys(parent.ForkOverrides)[stepName]; ok && key != "" {
			return key, nil
		}
	}
	return fmt.Sprintf("%s:%s", parent.ID, stepName), nil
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
	return BuildForkMetadataWithStore(context.Background(), nil, snapshot, overrides, parent, parentEvents, ckpt, targetMode)
}

// BuildForkMetadataWithStore resolves inherited tool keys across the full ancestor chain when
// st != nil, rejecting continue_same_operation forks whenever any ancestor has ambiguous keys.
func BuildForkMetadataWithStore(
	ctx context.Context,
	st RunStore,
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

	// Never let caller override internal inherited/ambiguity key tracking directly;
	// new_operation forks intentionally start with a clean slate.
	delete(overMap, "_inherited_tool_keys")
	delete(overMap, "_ambiguous_tool_keys")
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
			var stepKey string
			var kErr error
			if st != nil {
				stepKey, kErr = ResolveEffectiveToolKey(ctx, st, parent, "tool_step")
			} else {
				stepKey, kErr = ResolveParentStepKey(parent, parentEvents, "tool_step")
			}
			if kErr != nil {
				return nil, nil, kErr
			}
			inherited["tool_step"] = stepKey
		}
		postCkptCompleted := make(map[string]string)
		for _, ev := range parentEvents {
			if ev.Seq > ckpt.CoveredEventSeq && ev.EventType == domain.EventToolCallCompleted && ev.StepName != "" && ev.IdempotencyKey != "" {
				postCkptCompleted[ev.StepName] = ev.IdempotencyKey
			}
		}
		for _, ev := range parentEvents {
			if ev.Seq > ckpt.CoveredEventSeq && ev.EventType == domain.EventToolCallStarted && ev.StepName != "" && ev.IdempotencyKey != "" {
				if compKey, ok := postCkptCompleted[ev.StepName]; ok {
					inherited[ev.StepName] = compKey
				} else {
					inherited[ev.StepName] = ev.IdempotencyKey
				}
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

func hasAmbiguousToolKeyFlag(run domain.Run) bool {
	if len(run.ForkOverrides) == 0 {
		return false
	}
	var m map[string]any
	if err := json.Unmarshal(run.ForkOverrides, &m); err != nil {
		return false
	}
	v, _ := m["_ambiguous_tool_keys"].(bool)
	return v
}

// ResolveEffectiveToolKey resolves the unambiguous operation key for stepName on run,
// prioritizing confirmed completions and refusing to swallow store errors or ambiguous intents
// anywhere along a continue_same_operation lineage chain.
func ResolveEffectiveToolKey(ctx context.Context, st RunStore, run domain.Run, stepName string) (string, error) {
	if hasAmbiguousToolKeyFlag(run) {
		return "", fmt.Errorf("%w: run %s inherits ambiguous tool keys", domain.ErrAmbiguousToolKey, run.ID)
	}
	ownKey := ""
	ownFound := false
	if st != nil && run.ID != "" {
		ownEvs, err := st.ListEvents(ctx, run.ID)
		if err != nil {
			return "", fmt.Errorf("list own events for %s: %w", run.ID, err)
		}
		if key, found, kErr := resolveStepKeyFromEvents(run.ID, ownEvs, stepName); kErr != nil {
			return "", kErr
		} else if found {
			ownKey = key
			ownFound = true
		}
	}
	if run.ForkSideEffectMode != domain.ForkSideEffectContinueSameOperation || run.ParentRunID == "" {
		if ownFound {
			return ownKey, nil
		}
		return fmt.Sprintf("%s:%s", run.ID, stepName), nil
	}
	ancKey := ""
	ancFound := false
	if st != nil {
		cur := run
		visited := map[string]bool{cur.ID: true}
		for cur.ForkSideEffectMode == domain.ForkSideEffectContinueSameOperation && cur.ParentRunID != "" && !visited[cur.ParentRunID] {
			visited[cur.ParentRunID] = true
			parent, err := st.GetRun(ctx, cur.ParentRunID)
			if err != nil {
				return "", fmt.Errorf("load ancestor run %s: %w", cur.ParentRunID, err)
			}
			if hasAmbiguousToolKeyFlag(parent) {
				return "", fmt.Errorf("%w: ancestor run %s has ambiguous tool keys", domain.ErrAmbiguousToolKey, parent.ID)
			}
			parentEvs, err := st.ListEvents(ctx, parent.ID)
			if err != nil {
				return "", fmt.Errorf("list ancestor events %s: %w", parent.ID, err)
			}
			if key, found, kErr := resolveStepKeyFromEvents(parent.ID, parentEvs, stepName); kErr != nil {
				return "", kErr
			} else if found && !ancFound {
				ancKey = key
				ancFound = true
			}
			if parent.ParentRunID == "" || parent.ForkSideEffectMode == domain.ForkSideEffectNewOperation {
				if !ancFound && !ownFound {
					return fmt.Sprintf("%s:%s", parent.ID, stepName), nil
				}
				break
			}
			cur = parent
		}
	}
	if ownFound {
		return ownKey, nil
	}
	if ancFound {
		return ancKey, nil
	}
	if key := ResolveToolIdempotencyKey(run, stepName); key != "" {
		return key, nil
	}
	return fmt.Sprintf("%s:%s", run.ID, stepName), nil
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
		predKey, err := ResolveParentStepKey(parent, events, "tool_step")
		if err != nil {
			predKey = fmt.Sprintf("%s:tool_step", parent.ID)
		}
		preview.ReexecutedSideEffectSteps = append(preview.ReexecutedSideEffectSteps, SideEffectStepPreview{
			Seq:            0,
			StepName:       "tool_step",
			ToolName:       "echo_tool",
			Capability:     domain.ToolCapabilityIdempotent,
			IdempotencyKey: predKey,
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

type lineageHop struct {
	Run      domain.Run
	Spans    []domain.Span
	Events   []domain.Event
	ForkCkpt domain.Checkpoint
}

func buildLineageChain(ctx context.Context, st RunStore, leaf domain.Run, leafSpans []domain.Span) ([]lineageHop, error) {
	const maxAncestorDepth = 4096
	leafEvs, err := st.ListEvents(ctx, leaf.ID)
	if err != nil {
		return nil, fmt.Errorf("load events on %s: %w", leaf.ID, err)
	}
	rev := []lineageHop{{Run: leaf, Spans: leafSpans, Events: leafEvs}}
	visited := map[string]bool{leaf.ID: true}
	cur := leaf
	for cur.ParentRunID != "" && cur.ForkedFromCheckpointID != "" {
		if len(visited) >= maxAncestorDepth {
			return nil, fmt.Errorf("fork lineage depth exceeded %d hops", maxAncestorDepth)
		}
		if visited[cur.ParentRunID] {
			return nil, fmt.Errorf("cycle detected in fork lineage at run %s", cur.ParentRunID)
		}
		visited[cur.ParentRunID] = true
		parent, pErr := st.GetRun(ctx, cur.ParentRunID)
		if pErr != nil {
			return nil, fmt.Errorf("load ancestor run %s: %w", cur.ParentRunID, pErr)
		}
		ckpt, cErr := st.GetCheckpoint(ctx, parent.ID, cur.ForkedFromCheckpointID)
		if cErr != nil {
			return nil, fmt.Errorf("load ancestor checkpoint %s on %s: %w", cur.ForkedFromCheckpointID, parent.ID, cErr)
		}
		parentSpans, sErr := st.ListSpans(ctx, parent.ID)
		if sErr != nil {
			return nil, fmt.Errorf("load ancestor spans on %s: %w", parent.ID, sErr)
		}
		parentEvs, eErr := st.ListEvents(ctx, parent.ID)
		if eErr != nil {
			return nil, fmt.Errorf("load ancestor events on %s: %w", parent.ID, eErr)
		}
		rev[len(rev)-1].ForkCkpt = ckpt
		rev = append(rev, lineageHop{Run: parent, Spans: parentSpans, Events: parentEvs})
		cur = parent
	}
	chain := make([]lineageHop, len(rev))
	for i := range rev {
		chain[i] = rev[len(rev)-1-i]
	}
	return chain, nil
}

func isEventReusedByChild(ev domain.Event, childCkpt domain.Checkpoint) bool {
	if ev.Seq <= childCkpt.CoveredEventSeq {
		return true
	}
	ckptRank := pipelineStepRank(childCkpt.StepName)
	evRank := pipelineStepRank(ev.StepName)
	return ckptRank > 0 && evRank > 0 && evRank < ckptRank
}

func hasMissingSpanForCompletedSteps(chain []lineageHop) bool {
	for i, hop := range chain {
		isLeaf := i == len(chain)-1
		var childCkpt domain.Checkpoint
		if !isLeaf {
			childCkpt = chain[i+1].ForkCkpt
		}

		llmCompTotal := 0
		llmCompStepCounts := make(map[string]int)
		var llmRequiredWorkKeys []string
		var llmRequiredSpanIDs []string
		hasOwnToolStart := false
		hasOwnToolComp := false
		toolCompTotal := 0
		toolCompStepCounts := make(map[string]int)

		for _, ev := range hop.Events {
			if !isLeaf && !isEventReusedByChild(ev, childCkpt) {
				continue
			}
			switch ev.EventType {
			case domain.EventLLMCallCompleted:
				llmCompTotal++
				if ev.StepName != "" {
					llmCompStepCounts[ev.StepName]++
				}
				if obj, decErr := decodeObjectUseNumber(ev.Payload); decErr == nil {
					if wk, ok := obj["work_key"].(string); ok && wk != "" {
						llmRequiredWorkKeys = append(llmRequiredWorkKeys, wk)
					}
					if sid, ok := obj["span_id"].(string); ok && sid != "" {
						llmRequiredSpanIDs = append(llmRequiredSpanIDs, sid)
					}
				}
			case domain.EventToolCallStarted:
				hasOwnToolStart = true
			case domain.EventToolCallCompleted:
				hasOwnToolComp = true
				toolCompTotal++
				if ev.StepName != "" {
					toolCompStepCounts[ev.StepName]++
				}
			}
		}

		okLLMTotal := 0
		okLLMStepCounts := make(map[string]int)
		okLLMWorkKeys := make(map[string]bool)
		okLLMSpanIDs := make(map[string]bool)
		okToolTotal := 0
		okToolStepCounts := make(map[string]int)
		for _, sp := range hop.Spans {
			if sp.Status != domain.SpanStatusOK {
				continue
			}
			switch sp.SpanKind {
			case domain.SpanKindLLM:
				okLLMTotal++
				if sp.StepName != "" {
					okLLMStepCounts[sp.StepName]++
				}
				if sp.SpanID != "" {
					okLLMSpanIDs[sp.SpanID] = true
				}
				if attrs, decErr := decodeObjectUseNumber(sp.Attributes); decErr == nil {
					if wk, ok := attrs["work_key"].(string); ok && wk != "" {
						okLLMWorkKeys[wk] = true
					}
				}
			case domain.SpanKindTool:
				okToolTotal++
				if sp.StepName != "" {
					okToolStepCounts[sp.StepName]++
				}
			}
		}

		if llmCompTotal > okLLMTotal {
			return true
		}
		for step, cnt := range llmCompStepCounts {
			if okLLMStepCounts[step] < cnt {
				return true
			}
		}
		for _, wk := range llmRequiredWorkKeys {
			if !okLLMWorkKeys[wk] {
				return true
			}
		}
		for _, sid := range llmRequiredSpanIDs {
			if !okLLMSpanIDs[sid] {
				return true
			}
		}
		if hasOwnToolStart && hasOwnToolComp {
			if okToolTotal < toolCompTotal || okToolTotal == 0 {
				return true
			}
			for step, cnt := range toolCompStepCounts {
				if okToolStepCounts[step] < cnt {
					return true
				}
			}
		}
	}
	return false
}

func sumHopChainPrefix(chain []lineageHop, endExclusive int) SpanTotals {
	var total SpanTotals
	for i := 0; i < endExclusive; i++ {
		pref, _ := SplitSpansAtCheckpoint(chain[i].Spans, chain[i+1].ForkCkpt)
		total = AddSpanTotals(total, pref)
	}
	finalizePricingStatus(&total)
	return total
}

func sumBranchRemainder(chain []lineageHop, startIdx int) SpanTotals {
	var total SpanTotals
	for i := startIdx; i < len(chain)-1; i++ {
		pref, _ := SplitSpansAtCheckpoint(chain[i].Spans, chain[i+1].ForkCkpt)
		total = AddSpanTotals(total, pref)
	}
	total = AddSpanTotals(total, sumWorkSpans(chain[len(chain)-1].Spans))
	finalizePricingStatus(&total)
	return total
}

// ComputeRunDiffFromStore resolves full multi-hop ancestor lineage (direct multi-gen, reverse,
// same-parent cross-boundary siblings, and cross-parent LCA cousins) and surfaces missing spans.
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

	baseChain, err := buildLineageChain(ctx, st, base, baseSpans)
	if err != nil {
		return RunDiffResult{}, err
	}
	cmpChain, err := buildLineageChain(ctx, st, compare, compareSpans)
	if err != nil {
		return RunDiffResult{}, err
	}

	commonLen := 0
	for commonLen < len(baseChain) && commonLen < len(cmpChain) && baseChain[commonLen].Run.ID == cmpChain[commonLen].Run.ID {
		commonLen++
	}

	var res RunDiffResult
	makeMeta := func(r domain.Run) RunVersionMetadata {
		return RunVersionMetadata{
			RunID: r.ID, Status: string(r.Status), ModelID: r.ModelID,
			PromptVersion: r.PromptVersion, PricingVersion: r.PricingVersion, ForkedFromCheckpointID: r.ForkedFromCheckpointID,
		}
	}

	switch {
	case commonLen > 0 && commonLen == len(baseChain) && commonLen < len(cmpChain):
		// base is an ancestor of compare (1+ generations: root->child, root->grandchild, ...).
		sharedCkpt := cmpChain[commonLen].ForkCkpt
		ancPrefix := sumHopChainPrefix(baseChain, len(baseChain)-1)
		localPrefix, basePost := SplitSpansAtCheckpoint(baseSpans, sharedCkpt)
		sharedPrefix := AddSpanTotals(ancPrefix, localPrefix)
		cmpPost := sumBranchRemainder(cmpChain, commonLen)
		effTotal := AddSpanTotals(sharedPrefix, cmpPost)
		res = RunDiffResult{
			Mode: "fork_aligned", SharedCkptID: sharedCkpt.ID,
			Base: makeMeta(base), Compare: makeMeta(compare),
			AncestorPrefix: ancPrefix, BasePrefix: sharedPrefix,
			BasePostFork: basePost, ComparePostFork: cmpPost, EffectiveTotal: effTotal,
		}
	case commonLen > 0 && commonLen == len(cmpChain) && commonLen < len(baseChain):
		// compare is an ancestor of base (child->root, grandchild->root, ...).
		sharedCkpt := baseChain[commonLen].ForkCkpt
		ancPrefix := sumHopChainPrefix(cmpChain, len(cmpChain)-1)
		localPrefix, cmpPost := SplitSpansAtCheckpoint(compareSpans, sharedCkpt)
		sharedPrefix := AddSpanTotals(ancPrefix, localPrefix)
		basePost := sumBranchRemainder(baseChain, commonLen)
		effTotal := AddSpanTotals(sharedPrefix, cmpPost)
		res = RunDiffResult{
			Mode: "fork_aligned", SharedCkptID: sharedCkpt.ID,
			Base: makeMeta(base), Compare: makeMeta(compare),
			AncestorPrefix: ancPrefix, BasePrefix: sharedPrefix,
			BasePostFork: basePost, ComparePostFork: cmpPost, EffectiveTotal: effTotal,
		}
	case commonLen > 0 && commonLen < len(baseChain) && commonLen < len(cmpChain):
		// Lowest common ancestor LCA at commonLen-1 (siblings, cross-boundary siblings, and cross-parent cousins).
		lca := baseChain[commonLen-1]
		ckBase := baseChain[commonLen].ForkCkpt
		ckCmp := cmpChain[commonLen].ForkCkpt
		lcaAnc := sumHopChainPrefix(baseChain, commonLen-1)
		baseLcaPref, _ := SplitSpansAtCheckpoint(lca.Spans, ckBase)
		cmpLcaPref, _ := SplitSpansAtCheckpoint(lca.Spans, ckCmp)
		sharedCkpt := ckBase
		sharedLocal := baseLcaPref
		if ckCmp.CoveredEventSeq < ckBase.CoveredEventSeq || pipelineStepRank(ckCmp.StepName) < pipelineStepRank(ckBase.StepName) {
			sharedCkpt = ckCmp
			sharedLocal = cmpLcaPref
		}
		sharedPrefix := AddSpanTotals(lcaAnc, sharedLocal)
		basePost := AddSpanTotals(subtractSpanTotals(baseLcaPref, sharedLocal), sumBranchRemainder(baseChain, commonLen))
		cmpPost := AddSpanTotals(subtractSpanTotals(cmpLcaPref, sharedLocal), sumBranchRemainder(cmpChain, commonLen))
		effTotal := AddSpanTotals(sharedPrefix, cmpPost)
		res = RunDiffResult{
			Mode: "fork_aligned", SharedCkptID: sharedCkpt.ID,
			Base: makeMeta(base), Compare: makeMeta(compare),
			AncestorPrefix: lcaAnc, BasePrefix: sharedPrefix,
			BasePostFork: basePost, ComparePostFork: cmpPost, EffectiveTotal: effTotal,
		}
	default:
		// Paired full runs (or identical run); fold each side's ancestor prefix so forked runs stay comparable.
		baseFull := sumBranchRemainder(baseChain, 0)
		cmpFull := sumBranchRemainder(cmpChain, 0)
		res = RunDiffResult{
			Mode: "full_run_paired",
			Base: makeMeta(base), Compare: makeMeta(compare),
			BasePostFork: baseFull, ComparePostFork: cmpFull, EffectiveTotal: cmpFull,
		}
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
	if hasMissingSpanForCompletedSteps(baseChain) || hasMissingSpanForCompletedSteps(cmpChain) {
		res.PricingStatus = "incomplete_spans"
	}
	return res, nil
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

// AncestorChainNode summarizes one ancestor hop above an exported run for multi-generation
// offline lineage alignment in Python eval.
type AncestorChainNode struct {
	RunID                  string     `json:"run_id"`
	ParentRunID            string     `json:"parent_run_id,omitempty"`
	ForkedFromCheckpointID string     `json:"forked_from_checkpoint_id,omitempty"`
	ForkSideEffectMode     string     `json:"fork_side_effect_mode,omitempty"`
	ChildCheckpointID      string     `json:"child_checkpoint_id"`
	ChildCheckpointStep    string     `json:"child_checkpoint_step,omitempty"`
	PrefixUpToChild        SpanTotals `json:"prefix_up_to_child"`
}

// ComputeExportLineageChain builds root->parent hops above run for eval export alignment.
func ComputeExportLineageChain(ctx context.Context, st RunStore, run domain.Run, spans []domain.Span) ([]AncestorChainNode, bool, error) {
	chain, err := buildLineageChain(ctx, st, run, spans)
	if err != nil {
		return nil, false, err
	}
	incomplete := hasMissingSpanForCompletedSteps(chain)
	if len(chain) <= 1 {
		return nil, incomplete, nil
	}
	nodes := make([]AncestorChainNode, 0, len(chain)-1)
	for i := 0; i < len(chain)-1; i++ {
		hop := chain[i]
		childCkpt := chain[i+1].ForkCkpt
		pref, _ := SplitSpansAtCheckpoint(hop.Spans, childCkpt)
		nodes = append(nodes, AncestorChainNode{
			RunID:                  hop.Run.ID,
			ParentRunID:            hop.Run.ParentRunID,
			ForkedFromCheckpointID: hop.Run.ForkedFromCheckpointID,
			ForkSideEffectMode:     string(hop.Run.ForkSideEffectMode),
			ChildCheckpointID:      childCkpt.ID,
			ChildCheckpointStep:    childCkpt.StepName,
			PrefixUpToChild:        pref,
		})
	}
	return nodes, incomplete, nil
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
