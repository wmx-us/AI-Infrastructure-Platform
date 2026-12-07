// Package telemetry emits OpenTelemetry GenAI semantic spans into RunStore
// so runtime execution, LLM calls, tool invocations, and checkpoints share a single TraceID.
package telemetry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
)

// SpanInput captures GenAI attributes for a recorded execution span.
type SpanInput struct {
	RunID          string
	TenantID       string
	TraceID        string
	ParentSpanID   string
	Name           string
	Kind           domain.SpanKind
	StepName       string
	GenAISystem    string
	ModelID        string
	PromptVersion  string
	PricingVersion string
	InputTokens    int64
	OutputTokens   int64
	CostMicros       int64
	StartedAt        time.Time
	DurationOverride *int64
	Attributes       map[string]any
}

// Recorder records OTel GenAI spans into a durable RunStore.
type Recorder struct {
	store store.RunStore
	now   func() time.Time
}

// NewRecorder creates a span recorder backed by RunStore.
func NewRecorder(s store.RunStore, nowFn func() time.Time) *Recorder {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Recorder{store: s, now: nowFn}
}

// ActiveSpan represents an in-progress OTel span awaiting Finish.
type ActiveSpan struct {
	rec              *Recorder
	span             domain.Span
	durationOverride *int64
}

// Start opens a new OTel GenAI span and returns an ActiveSpan handle.
func (r *Recorder) Start(in SpanInput) *ActiveSpan {
	started := in.StartedAt.UTC()
	if started.IsZero() {
		started = r.now().UTC()
	}
	attrs := domain.RedactPayload(in.Attributes)
	return &ActiveSpan{
		rec:              r,
		durationOverride: in.DurationOverride,
		span: domain.Span{
			RunID:          in.RunID,
			TenantID:       in.TenantID,
			TraceID:        in.TraceID,
			SpanID:         newHexID(8),
			ParentSpanID:   in.ParentSpanID,
			Name:           in.Name,
			SpanKind:       in.Kind,
			StepName:       in.StepName,
			Status:         domain.SpanStatusOK,
			GenAISystem:    in.GenAISystem,
			ModelID:        in.ModelID,
			PromptVersion:  in.PromptVersion,
			PricingVersion: in.PricingVersion,
			InputTokens:    in.InputTokens,
			OutputTokens:   in.OutputTokens,
			CostMicros:     in.CostMicros,
			Attributes:     attrs,
			StartedAt:      started,
		},
	}
}

// SpanID returns the generated OTel 16-hex span identifier.
func (a *ActiveSpan) SpanID() string {
	return a.span.SpanID
}

// Finish closes the span, computes duration, applies optional error/token updates, and persists it.
func (a *ActiveSpan) Finish(ctx context.Context, inputTokens, outputTokens, costMicros int64, spanErr error, extraAttrs map[string]any) (domain.Span, error) {
	ended := a.rec.now().UTC()
	if inputTokens > 0 {
		a.span.InputTokens = inputTokens
	}
	if outputTokens > 0 {
		a.span.OutputTokens = outputTokens
	}
	if costMicros > 0 {
		a.span.CostMicros = costMicros
	}
	if spanErr != nil {
		a.span.Status = domain.SpanStatusError
		a.span.ErrorMessage = domain.SanitizeErrorMessage(spanErr.Error())
	}
	if len(extraAttrs) > 0 {
		merged := map[string]any{}
		_ = json.Unmarshal(a.span.Attributes, &merged)
		for k, v := range extraAttrs {
			merged[k] = v
		}
		a.span.Attributes = domain.RedactPayload(merged)
	}
	a.span.EndedAt = ended
	dur := ended.Sub(a.span.StartedAt).Milliseconds()
	if a.durationOverride != nil && *a.durationOverride >= 0 {
		dur = *a.durationOverride
		a.span.EndedAt = a.span.StartedAt.Add(time.Duration(dur) * time.Millisecond)
	}
	if dur < 0 {
		dur = 0
	}
	a.span.DurationMs = dur

	if err := a.rec.store.RecordSpan(ctx, a.span); err != nil {
		return domain.Span{}, err
	}
	return a.span, nil
}

func newHexID(numBytes int) string {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		return time.Now().UTC().Format("150405000000")
	}
	return hex.EncodeToString(b)
}
