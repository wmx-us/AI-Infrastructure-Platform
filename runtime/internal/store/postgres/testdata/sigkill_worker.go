// Helper subprocess used exclusively by TestPostgresIntegration_RealSubprocessSIGKILLCrashRecovery.
// It acquires a run lease, claims tool_call_started, invokes the downstream HTTP ticket API once,
// prints READY_FOR_SIGKILL, and blocks waiting to be killed with SIGKILL before persisting completion.
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store/postgres"
)

func main() {
	dsn := os.Getenv("TEST_DB_DSN")
	ticketURL := os.Getenv("TEST_TICKET_URL")
	idemKey := os.Getenv("TEST_IDEM_KEY")
	if dsn == "" || ticketURL == "" || idemKey == "" {
		log.Fatal("missing required TEST_DB_DSN, TEST_TICKET_URL, or TEST_IDEM_KEY")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	st := postgres.New(db)
	acq, err := st.AcquireOrTakeoverLease(ctx, "sigkill-worker-1", 400*time.Millisecond, "ticket_agent")
	if err != nil {
		log.Fatalf("acquire lease: %v", err)
	}

	claim, err := st.ClaimOrLoadToolCall(ctx, store.ClaimToolCallRequest{
		RunID:          acq.Run.ID,
		WorkerID:       "sigkill-worker-1",
		FencingToken:   acq.FencingToken,
		StepName:       "create_ticket",
		ToolName:       "ticket_api",
		Capability:     domain.ToolCapabilityIdempotent,
		IdempotencyKey: idemKey,
		Payload:        json.RawMessage(`{"tool_name":"ticket_api"}`),
		LeaseTTL:       400 * time.Millisecond,
	})
	if err != nil || claim.Status != store.ToolClaimAcquired {
		log.Fatalf("claim tool: status=%v err=%v", claim, err)
	}

	body, _ := json.Marshal(map[string]string{"idempotency_key": idemKey})
	resp, err := http.Post(ticketURL+"/tickets", "application/json", bytes.NewReader(body))
	if err != nil || resp.StatusCode != http.StatusCreated {
		log.Fatalf("create ticket failed: resp=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// Signal parent test to send SIGKILL before persisting tool_call_completed.
	fmt.Println("READY_FOR_SIGKILL")
	select {}
}
