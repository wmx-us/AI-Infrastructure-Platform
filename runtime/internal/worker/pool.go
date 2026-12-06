// Package worker implements the leased Worker Pool with heartbeat renewal,
// atomic takeover, and graceful shutdown.
package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
)

// RunHandler executes a leased run using the provided acquisition context and store.
// Handlers are expected to commit progress/completion through store.CommitTransaction
// using acq.FencingToken.
type RunHandler func(ctx context.Context, workerID string, acq *store.LeaseAcquisition, s store.RunStore) error

// Config configures worker concurrency, polling, and lease heartbeat timings.
type Config struct {
	WorkerPrefix   string
	Concurrency    int
	LeaseTTL       time.Duration
	RenewInterval  time.Duration
	PollInterval   time.Duration
}

// DefaultConfig returns sensible production defaults for the worker pool.
func DefaultConfig() Config {
	return Config{
		WorkerPrefix:  "worker",
		Concurrency:   4,
		LeaseTTL:      30 * time.Second,
		RenewInterval: 10 * time.Second,
		PollInterval:  100 * time.Millisecond,
	}
}

// Pool manages a set of concurrent workers polling and executing leased runs.
type Pool struct {
	store   store.RunStore
	handler RunHandler
	cfg     Config
}

// NewPool constructs a Worker Pool.
func NewPool(s store.RunStore, handler RunHandler, cfg Config) *Pool {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.WorkerPrefix == "" {
		cfg.WorkerPrefix = "worker"
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 30 * time.Second
	}
	if cfg.RenewInterval <= 0 {
		cfg.RenewInterval = cfg.LeaseTTL / 3
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 100 * time.Millisecond
	}
	return &Pool{
		store:   s,
		handler: handler,
		cfg:     cfg,
	}
}

// Run starts the worker goroutines and blocks until ctx is cancelled and all in-flight
// handlers finish cleanly (graceful shutdown).
func (p *Pool) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	for i := 0; i < p.cfg.Concurrency; i++ {
		workerID := fmt.Sprintf("%s-%d", p.cfg.WorkerPrefix, i+1)
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			p.runLoop(ctx, id)
		}(workerID)
	}
	wg.Wait()
	return nil
}

// StepOnce attempts a single lease acquisition and execution for one workerID.
// Useful for deterministic tests and synchronous worker stepping.
func (p *Pool) StepOnce(ctx context.Context, workerID string) (bool, error) {
	acq, err := p.store.AcquireOrTakeoverLease(ctx, workerID, p.cfg.LeaseTTL)
	if errors.Is(err, domain.ErrNoRunnableWork) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	hbCtx, stopHB := context.WithCancel(ctx)
	var hbWG sync.WaitGroup
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		ticker := time.NewTicker(p.cfg.RenewInterval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				if renewErr := p.store.RenewLease(hbCtx, acq.Run.ID, workerID, acq.FencingToken, p.cfg.LeaseTTL); errors.Is(renewErr, domain.ErrLeaseLost) {
					return
				}
			}
		}
	}()

	err = p.handler(ctx, workerID, acq, p.store)
	stopHB()
	hbWG.Wait()
	return true, err
}

func (p *Pool) runLoop(ctx context.Context, workerID string) {
	for {
		if ctx.Err() != nil {
			return
		}
		worked, err := p.StepOnce(ctx, workerID)
		if ctx.Err() != nil {
			return
		}
		if err != nil || !worked {
			timer := time.NewTimer(p.cfg.PollInterval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}
}
