package telemetry

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
)

// SpanExporter forwards finished OTel spans to an external telemetry sink.
type SpanExporter interface {
	ExportSpan(ctx context.Context, span domain.Span)
	Shutdown(ctx context.Context) error
}

// OTLPConfig configures the OTLP/HTTP JSON trace exporter.
type OTLPConfig struct {
	Endpoint    string
	ServiceName string
	Headers     map[string]string
	HTTPClient  *http.Client
	BatchSize   int
	QueueSize   int
}

// OTLPExporter batches finished spans asynchronously and posts OTLP/HTTP JSON payloads
// to an OpenTelemetry Collector without ever blocking durable database persistence.
type OTLPExporter struct {
	endpoint    string
	serviceName string
	headers     map[string]string
	client      *http.Client
	batchSize   int
	ch          chan domain.Span
	done        chan struct{}
	closeOnce   sync.Once
}

// NewOTLPExporter starts a non-blocking OTLP/HTTP JSON exporter targeting <endpoint>/v1/traces.
func NewOTLPExporter(cfg OTLPConfig) *OTLPExporter {
	ep := strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	if !strings.HasSuffix(ep, "/v1/traces") {
		ep += "/v1/traces"
	}
	svc := strings.TrimSpace(cfg.ServiceName)
	if svc == "" {
		svc = "ai-infra-runtime"
	}
	batch := cfg.BatchSize
	if batch <= 0 {
		batch = 32
	}
	qsize := cfg.QueueSize
	if qsize <= 0 {
		qsize = 512
	}
	cli := cfg.HTTPClient
	if cli == nil {
		cli = &http.Client{Timeout: 5 * time.Second}
	}
	hdrs := make(map[string]string, len(cfg.Headers))
	for k, v := range cfg.Headers {
		hdrs[k] = v
	}
	exp := &OTLPExporter{
		endpoint:    ep,
		serviceName: svc,
		headers:     hdrs,
		client:      cli,
		batchSize:   batch,
		ch:          make(chan domain.Span, qsize),
		done:        make(chan struct{}),
	}
	go exp.loop()
	return exp
}

// ParseOTLPHeaders parses comma-separated "k=v" OTLP header definitions.
func ParseOTLPHeaders(raw string) map[string]string {
	out := make(map[string]string)
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		if k != "" {
			out[k] = strings.TrimSpace(v)
		}
	}
	return out
}

// ExportSpan queues a finished span for asynchronous OTLP/HTTP export.
func (e *OTLPExporter) ExportSpan(_ context.Context, sp domain.Span) {
	select {
	case e.ch <- sp:
	default:
	}
}

// Shutdown drains pending spans and waits up to ctx deadline for flush completion.
func (e *OTLPExporter) Shutdown(ctx context.Context) error {
	e.closeOnce.Do(func() {
		close(e.ch)
	})
	select {
	case <-e.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *OTLPExporter) loop() {
	defer close(e.done)
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	buf := make([]domain.Span, 0, e.batchSize)
	flush := func() {
		if len(buf) == 0 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = e.sendBatch(ctx, buf)
		cancel()
		buf = buf[:0]
	}

	for {
		select {
		case sp, ok := <-e.ch:
			if !ok {
				flush()
				return
			}
			buf = append(buf, sp)
			if len(buf) >= e.batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (e *OTLPExporter) sendBatch(ctx context.Context, spans []domain.Span) error {
	body, err := BuildOTLPExportPayload(e.serviceName, spans)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range e.headers {
		req.Header.Set(k, v)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("otlp collector returned HTTP %d", resp.StatusCode)
	}
	return nil
}

type otlpAnyValue struct {
	StringValue *string `json:"stringValue,omitempty"`
	IntValue    *string `json:"intValue,omitempty"`
}

type otlpKeyValue struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

func otlpStrAttr(k, v string) otlpKeyValue {
	return otlpKeyValue{Key: k, Value: otlpAnyValue{StringValue: &v}}
}

func otlpIntAttr(k string, v int64) otlpKeyValue {
	s := strconv.FormatInt(v, 10)
	return otlpKeyValue{Key: k, Value: otlpAnyValue{IntValue: &s}}
}

func normalizeOTelTraceID(traceID string) string {
	cleaned := strings.ReplaceAll(strings.TrimSpace(traceID), "-", "")
	if len(cleaned) == 32 {
		if _, err := hex.DecodeString(cleaned); err == nil {
			return strings.ToLower(cleaned)
		}
	}
	sum := sha256.Sum256([]byte(traceID))
	return hex.EncodeToString(sum[:16])
}

// BuildOTLPExportPayload serializes spans into an OpenTelemetry OTLP/HTTP JSON ExportTraceServiceRequest.
func BuildOTLPExportPayload(serviceName string, spans []domain.Span) ([]byte, error) {
	otlpSpans := make([]map[string]any, 0, len(spans))
	for _, sp := range spans {
		attrs := []otlpKeyValue{
			otlpStrAttr("ai_infra.run_id", sp.RunID),
			otlpStrAttr("ai_infra.tenant_id", sp.TenantID),
			otlpStrAttr("ai_infra.span_kind", string(sp.SpanKind)),
			otlpIntAttr("ai_infra.cost_micros", sp.CostMicros),
		}
		if sp.StepName != "" {
			attrs = append(attrs, otlpStrAttr("ai_infra.step_name", sp.StepName))
		}
		if sp.GenAISystem != "" {
			attrs = append(attrs, otlpStrAttr("gen_ai.system", sp.GenAISystem))
		}
		if sp.ModelID != "" {
			attrs = append(attrs, otlpStrAttr("gen_ai.request.model", sp.ModelID))
		}
		if sp.InputTokens > 0 {
			attrs = append(attrs, otlpIntAttr("gen_ai.usage.input_tokens", sp.InputTokens))
		}
		if sp.OutputTokens > 0 {
			attrs = append(attrs, otlpIntAttr("gen_ai.usage.output_tokens", sp.OutputTokens))
		}
		if len(sp.Attributes) > 0 {
			var extra map[string]any
			if err := json.Unmarshal(sp.Attributes, &extra); err == nil {
				for _, key := range []string{"cost_status", "work_key", "execution_mode"} {
					if val, ok := extra[key].(string); ok && val != "" {
						attrs = append(attrs, otlpStrAttr("ai_infra."+key, val))
					}
				}
			}
		}
		statusCode := 1 // STATUS_CODE_OK
		if sp.Status == domain.SpanStatusError {
			statusCode = 2 // STATUS_CODE_ERROR
		}
		spanMap := map[string]any{
			"traceId":           normalizeOTelTraceID(sp.TraceID),
			"spanId":            sp.SpanID,
			"name":              sp.Name,
			"kind":              1, // SPAN_KIND_INTERNAL
			"startTimeUnixNano": strconv.FormatInt(sp.StartedAt.UnixNano(), 10),
			"endTimeUnixNano":   strconv.FormatInt(sp.EndedAt.UnixNano(), 10),
			"attributes":        attrs,
			"status": map[string]any{
				"code":    statusCode,
				"message": sp.ErrorMessage,
			},
		}
		if sp.ParentSpanID != "" {
			spanMap["parentSpanId"] = sp.ParentSpanID
		}
		otlpSpans = append(otlpSpans, spanMap)
	}

	payload := map[string]any{
		"resourceSpans": []map[string]any{
			{
				"resource": map[string]any{
					"attributes": []otlpKeyValue{
						otlpStrAttr("service.name", serviceName),
					},
				},
				"scopeSpans": []map[string]any{
					{
						"scope": map[string]any{
							"name":    "ai-infrastructure-platform/runtime",
							"version": "phase4",
						},
						"spans": otlpSpans,
					},
				},
			},
		},
	}
	return json.Marshal(payload)
}
