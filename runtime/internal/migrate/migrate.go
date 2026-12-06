// Package migrate provides serialized, transactional PostgreSQL SQL migrations
// backed by schema_migrations and PostgreSQL advisory locks (ADR-0010).
package migrate

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const migrationLockID int64 = 728391045

// Up applies unapplied *.up.sql migrations in dir up to maxVersion (inclusive if non-empty),
// executing each migration's DDL and version insert atomically in the same transaction.
func Up(ctx context.Context, db *sql.DB, dir string, maxVersion string) ([]string, error) {
	return UpWithHook(ctx, db, dir, maxVersion, nil)
}

// UpWithHook behaves like Up and invokes beforeCommit inside the migration transaction
// right before committing (used to fault-test atomic rollback of DDL + schema_migrations).
func UpWithHook(
	ctx context.Context,
	db *sql.DB,
	dir string,
	maxVersion string,
	beforeCommit func(version string) error,
) ([]string, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire migration connection: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, migrationLockID); err != nil {
		return nil, fmt.Errorf("acquire migration advisory lock: %w", err)
	}
	defer func() {
		_, _ = conn.ExecContext(context.Background(), `SELECT pg_advisory_unlock($1)`, migrationLockID)
	}()

	if _, err := conn.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)
	`); err != nil {
		return nil, fmt.Errorf("ensure schema_migrations: %w", err)
	}

	applied, err := loadApplied(ctx, conn)
	if err != nil {
		return nil, err
	}

	// Adopt legacy untracked 0001 baseline if tables already exist without schema_migrations entry.
	const baseline = "0001_init_core_tables.up.sql"
	if !applied[baseline] {
		hasBaseline, checkErr := hasCoreTables(ctx, conn)
		if checkErr != nil {
			return nil, checkErr
		}
		if hasBaseline {
			if _, insErr := conn.ExecContext(ctx, `INSERT INTO schema_migrations (version) VALUES ($1) ON CONFLICT DO NOTHING`, baseline); insErr != nil {
				return nil, fmt.Errorf("record baseline %s: %w", baseline, insErr)
			}
			applied[baseline] = true
		}
	}

	files, err := filepath.Glob(filepath.Join(dir, "*.up.sql"))
	if err != nil {
		return nil, fmt.Errorf("glob up migrations: %w", err)
	}
	sort.Strings(files)
	if len(files) == 0 {
		return nil, fmt.Errorf("no *.up.sql migrations found in %s", dir)
	}

	var newlyApplied []string
	for _, f := range files {
		name := filepath.Base(f)
		if maxVersion != "" && strings.Compare(name, maxVersion) > 0 && !strings.HasPrefix(name, maxVersion) {
			continue
		}
		if applied[name] {
			continue
		}

		sqlBytes, readErr := os.ReadFile(f)
		if readErr != nil {
			return newlyApplied, fmt.Errorf("read %s: %w", name, readErr)
		}

		tx, txErr := conn.BeginTx(ctx, nil)
		if txErr != nil {
			return newlyApplied, fmt.Errorf("begin tx for %s: %w", name, txErr)
		}

		if _, execErr := tx.ExecContext(ctx, string(sqlBytes)); execErr != nil {
			_ = tx.Rollback()
			return newlyApplied, fmt.Errorf("apply %s: %w", name, execErr)
		}
		if _, insErr := tx.ExecContext(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, name); insErr != nil {
			_ = tx.Rollback()
			return newlyApplied, fmt.Errorf("record %s: %w", name, insErr)
		}
		if beforeCommit != nil {
			if hookErr := beforeCommit(name); hookErr != nil {
				_ = tx.Rollback()
				return newlyApplied, fmt.Errorf("hook abort before commit for %s: %w", name, hookErr)
			}
		}
		if commitErr := tx.Commit(); commitErr != nil {
			return newlyApplied, fmt.Errorf("commit %s: %w", name, commitErr)
		}

		newlyApplied = append(newlyApplied, name)
	}

	return newlyApplied, nil
}

// DownAll executes *.down.sql in reverse order (intended only for isolated test teardown).
func DownAll(ctx context.Context, db *sql.DB, dir string) error {
	files, err := filepath.Glob(filepath.Join(dir, "*.down.sql"))
	if err != nil {
		return fmt.Errorf("glob down migrations: %w", err)
	}
	sort.Sort(sort.Reverse(sort.StringSlice(files)))
	for _, f := range files {
		sqlBytes, readErr := os.ReadFile(f)
		if readErr != nil {
			return fmt.Errorf("read %s: %w", f, readErr)
		}
		if _, execErr := db.ExecContext(ctx, string(sqlBytes)); execErr != nil {
			return fmt.Errorf("apply down %s: %w", f, execErr)
		}
	}
	_, _ = db.ExecContext(ctx, `DROP TABLE IF EXISTS schema_migrations`)
	return nil
}

func loadApplied(ctx context.Context, conn *sql.Conn) (map[string]bool, error) {
	rows, err := conn.QueryContext(ctx, `SELECT version FROM schema_migrations`)
	if err != nil {
		return nil, fmt.Errorf("query schema_migrations: %w", err)
	}
	defer rows.Close()

	applied := make(map[string]bool)
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		applied[v] = true
	}
	return applied, rows.Err()
}

func hasCoreTables(ctx context.Context, conn *sql.Conn) (bool, error) {
	var runsReg, eventsReg, ckptsReg sql.NullString
	err := conn.QueryRowContext(ctx, `
		SELECT to_regclass('runs')::text,
		       to_regclass('events')::text,
		       to_regclass('checkpoints')::text
	`).Scan(&runsReg, &eventsReg, &ckptsReg)
	if err != nil {
		return false, err
	}
	return runsReg.Valid && eventsReg.Valid && ckptsReg.Valid, nil
}
