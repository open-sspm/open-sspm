package httpapp

import (
	"context"
	"crypto/sha256"
	"sync"
	"time"

	"github.com/alexedwards/scs/pgxstore"
)

const (
	sessionTouchInterval = 10 * time.Minute
	sessionCacheMaxItems = 10000
)

type sessionTouchEntry struct {
	dataHash  [32]byte
	lastWrite time.Time
	expiry    time.Time
}

type sessionBackingStore interface {
	FindCtx(ctx context.Context, token string) ([]byte, bool, error)
	CommitCtx(ctx context.Context, token string, b []byte, expiry time.Time) error
	DeleteCtx(ctx context.Context, token string) error
	StopCleanup()
}

// throttledSessionStore wraps a pgxstore.PostgresStore so read-only sliding
// IdleTimeout refreshes do not execute a row-locking PostgreSQL UPSERT on every
// GET request. Any payload mutation (login, flash toast, session key write),
// the first commit seen by a process (for example after restart or cache clear),
// and read-only activity every 10 minutes all write through to PostgreSQL so
// active sessions never expire prematurely while avoiding lock serialization
// across concurrent requests sharing a session token.
type throttledSessionStore struct {
	base          sessionBackingStore
	touchInterval time.Duration
	stopOnce      sync.Once

	mu      sync.RWMutex
	entries map[string]sessionTouchEntry
}

func newThrottledSessionStore(base *pgxstore.PostgresStore) *throttledSessionStore {
	if base == nil {
		return &throttledSessionStore{
			touchInterval: sessionTouchInterval,
			entries:       make(map[string]sessionTouchEntry, 128),
		}
	}
	return newThrottledSessionStoreWithBase(base, sessionTouchInterval)
}

func newThrottledSessionStoreWithBase(base sessionBackingStore, touchInterval time.Duration) *throttledSessionStore {
	return &throttledSessionStore{
		base:          base,
		touchInterval: touchInterval,
		entries:       make(map[string]sessionTouchEntry, 128),
	}
}

func (s *throttledSessionStore) StopCleanup() {
	if s == nil || s.base == nil {
		return
	}
	s.stopOnce.Do(func() {
		s.base.StopCleanup()
	})
}

func (s *throttledSessionStore) Find(token string) ([]byte, bool, error) {
	return s.FindCtx(context.Background(), token)
}

func (s *throttledSessionStore) FindCtx(ctx context.Context, token string) ([]byte, bool, error) {
	return s.base.FindCtx(ctx, token)
}

func (s *throttledSessionStore) Commit(token string, b []byte, expiry time.Time) error {
	return s.CommitCtx(context.Background(), token, b, expiry)
}

func (s *throttledSessionStore) CommitCtx(ctx context.Context, token string, b []byte, expiry time.Time) error {
	hash := sha256.Sum256(b)
	now := time.Now()

	s.mu.RLock()
	entry, ok := s.entries[token]
	s.mu.RUnlock()

	if ok &&
		entry.dataHash == hash &&
		!entry.expiry.IsZero() &&
		now.Sub(entry.lastWrite) < s.touchInterval &&
		expiry.Sub(entry.expiry) < s.touchInterval {
		// Unchanged session payload within touch interval: skip redundant UPSERT.
		return nil
	}

	if err := s.base.CommitCtx(ctx, token, b, expiry); err != nil {
		return err
	}

	s.mu.Lock()
	s.evictIfFullLocked(now)
	s.entries[token] = sessionTouchEntry{
		dataHash:  hash,
		lastWrite: now,
		expiry:    expiry,
	}
	s.mu.Unlock()
	return nil
}

func (s *throttledSessionStore) Delete(token string) error {
	return s.DeleteCtx(context.Background(), token)
}

func (s *throttledSessionStore) DeleteCtx(ctx context.Context, token string) error {
	s.mu.Lock()
	delete(s.entries, token)
	s.mu.Unlock()
	return s.base.DeleteCtx(ctx, token)
}

func (s *throttledSessionStore) evictIfFullLocked(now time.Time) {
	if len(s.entries) < sessionCacheMaxItems {
		return
	}
	for k, v := range s.entries {
		if now.Sub(v.lastWrite) >= s.touchInterval || (!v.expiry.IsZero() && now.After(v.expiry)) {
			delete(s.entries, k)
		}
	}
	if len(s.entries) >= sessionCacheMaxItems {
		clear(s.entries)
	}
}
