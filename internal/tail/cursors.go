package tail

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

type CursorStore struct {
	pool *pgxpool.Pool
}

type CursorKey struct {
	SourceKind string
	SourceName string
	Resource   string
	CursorKind string
}

type LockedCursorFunc func(context.Context, *gen.Queries, gen.ConnectorCursorState) error

func NewCursorStore(pool *pgxpool.Pool) *CursorStore {
	return &CursorStore{pool: pool}
}

// GetOrInitCursor ensures a cursor row exists and returns its current state
// without holding an open transaction or row lock. Tailers should call this
// before external HTTP requests and then commit the updated cursor via
// WithLockedCursor so database connections and locks are never held across
// network I/O.
func (s *CursorStore) GetOrInitCursor(ctx context.Context, key CursorKey) (gen.ConnectorCursorState, error) {
	if s == nil || s.pool == nil {
		return gen.ConnectorCursorState{}, errors.New("cursor store is not configured")
	}
	key = normalizeCursorKey(key)
	if err := validateCursorKey(key); err != nil {
		return gen.ConnectorCursorState{}, err
	}
	baseQ := gen.New(s.pool)
	state, err := baseQ.GetConnectorCursorState(ctx, gen.GetConnectorCursorStateParams{
		SourceKind: key.SourceKind,
		SourceName: key.SourceName,
		Resource:   key.Resource,
	})
	if err == nil {
		return state, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return gen.ConnectorCursorState{}, fmt.Errorf("get cursor state: %w", err)
	}
	if err := ensureCursorState(ctx, baseQ, key); err != nil {
		return gen.ConnectorCursorState{}, err
	}
	state, err = baseQ.GetConnectorCursorState(ctx, gen.GetConnectorCursorStateParams{
		SourceKind: key.SourceKind,
		SourceName: key.SourceName,
		Resource:   key.Resource,
	})
	if err != nil {
		return gen.ConnectorCursorState{}, fmt.Errorf("reload cursor state: %w", err)
	}
	return state, nil
}

func (s *CursorStore) WithLockedCursor(ctx context.Context, key CursorKey, fn LockedCursorFunc) error {
	if s == nil || s.pool == nil {
		return errors.New("cursor store is not configured")
	}
	if fn == nil {
		return errors.New("locked cursor callback is required")
	}
	key = normalizeCursorKey(key)
	if err := validateCursorKey(key); err != nil {
		return err
	}
	missing, err := s.tryLockedCursor(ctx, key, fn)
	if !missing {
		return err
	}

	// The first transaction has released its connection. Initialize outside
	// the retry so the row survives a callback rollback, even with a pool of one.
	if err := ensureCursorState(ctx, gen.New(s.pool), key); err != nil {
		return err
	}
	_, err = s.tryLockedCursor(ctx, key, fn)
	return err
}

// Only the locking read can report a missing cursor. Never replay the callback.
func (s *CursorStore) tryLockedCursor(ctx context.Context, key CursorKey, fn LockedCursorFunc) (missing bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin cursor lock: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()
	qtx := gen.New(tx)
	state, err := qtx.GetConnectorCursorStateForUpdate(ctx, gen.GetConnectorCursorStateForUpdateParams{
		SourceKind: key.SourceKind,
		SourceName: key.SourceName,
		Resource:   key.Resource,
	})
	if err != nil {
		return errors.Is(err, pgx.ErrNoRows), fmt.Errorf("lock cursor state: %w", err)
	}
	if err := fn(ctx, qtx, state); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit cursor lock: %w", err)
	}
	return false, nil
}

func ensureCursorState(ctx context.Context, q *gen.Queries, key CursorKey) error {
	if err := q.InitConnectorCursorState(ctx, gen.InitConnectorCursorStateParams{
		SourceKind: key.SourceKind,
		SourceName: key.SourceName,
		Resource:   key.Resource,
		CursorKind: key.CursorKind,
	}); err != nil {
		return fmt.Errorf("initialize cursor state: %w", err)
	}
	return nil
}

func normalizeCursorKey(key CursorKey) CursorKey {
	key.SourceKind = strings.ToLower(strings.TrimSpace(key.SourceKind))
	key.SourceName = strings.TrimSpace(key.SourceName)
	key.Resource = strings.TrimSpace(key.Resource)
	key.CursorKind = strings.TrimSpace(key.CursorKind)
	if key.CursorKind == "" {
		key.CursorKind = "unknown"
	}
	return key
}

func validateCursorKey(key CursorKey) error {
	if key.SourceKind == "" {
		return errors.New("cursor source kind is required")
	}
	if key.SourceName == "" {
		return errors.New("cursor source name is required")
	}
	if key.Resource == "" {
		return errors.New("cursor resource is required")
	}
	return nil
}

// NextWatermark returns the monotonic watermark to persist after a tail poll.
// When a batch returns events, it advances to the maximum event timestamp; on
// empty polls it advances to attemptedAt. In both cases, it never moves behind
// the previously persisted cursor watermark (e.g. for overlap-only delayed batches).
func NextWatermark(prev pgtype.Timestamptz, batchMax, attemptedAt time.Time) time.Time {
	watermark := batchMax.UTC()
	if batchMax.IsZero() {
		watermark = attemptedAt.UTC()
	}
	if prev.Valid && !prev.Time.IsZero() && prev.Time.UTC().After(watermark) {
		return prev.Time.UTC()
	}
	return watermark
}
