package registry

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

// ConnectorRegistry is the central registry for all connectors.
type ConnectorRegistry struct {
	definitions  map[string]ConnectorDefinition
	order        []string // Display order
	secretCipher *configstore.SecretCipher

	cacheMu        sync.RWMutex
	cacheTTL       time.Duration
	cacheGen       uint64
	cachedStates   []ConnectorState
	cachedStatesAt time.Time
}

// NewRegistry creates a new connector registry.
func NewRegistry() *ConnectorRegistry {
	return &ConnectorRegistry{
		definitions: make(map[string]ConnectorDefinition),
		order:       make([]string, 0),
	}
}

// Register adds a connector definition to the registry.
func (r *ConnectorRegistry) Register(def ConnectorDefinition) error {
	kind := strings.ToLower(strings.TrimSpace(def.Kind()))
	if kind == "" {
		return fmt.Errorf("connector kind cannot be empty")
	}
	if _, exists := r.definitions[kind]; exists {
		return fmt.Errorf("connector kind %q already registered", kind)
	}
	r.definitions[kind] = def
	r.order = append(r.order, kind)
	return nil
}

func (r *ConnectorRegistry) SetConnectorSecretKey(key []byte) {
	if len(key) == 0 {
		r.secretCipher = nil
	} else {
		r.secretCipher, _ = configstore.NewSecretCipher(key)
	}
	r.InvalidateStateCache()
}

// EnableStateCache turns on an in-process TTL cache for LoadStates.
// Call InvalidateStateCache whenever connector configs or secrets change.
func (r *ConnectorRegistry) EnableStateCache(ttl time.Duration) {
	if r == nil {
		return
	}
	r.cacheMu.Lock()
	r.cacheTTL = ttl
	r.cacheGen++
	r.cachedStates = nil
	r.cachedStatesAt = time.Time{}
	r.cacheMu.Unlock()
}

// InvalidateStateCache clears any cached connector states and advances the
// invalidation generation so in-flight loads cannot repopulate stale configs.
func (r *ConnectorRegistry) InvalidateStateCache() {
	if r == nil {
		return
	}
	r.cacheMu.Lock()
	r.cacheGen++
	r.cachedStates = nil
	r.cachedStatesAt = time.Time{}
	r.cacheMu.Unlock()
}

// Get retrieves a connector definition by kind.
func (r *ConnectorRegistry) Get(kind string) (ConnectorDefinition, bool) {
	def, ok := r.definitions[strings.ToLower(strings.TrimSpace(kind))]
	return def, ok
}

// LoadStates loads the state of all connectors from the database.
func (r *ConnectorRegistry) LoadStates(ctx context.Context, q *gen.Queries) ([]ConnectorState, error) {
	return r.loadStatesInternal(ctx, q, false)
}

// LoadStatesWithMetrics loads the state of all connectors including metrics.
func (r *ConnectorRegistry) LoadStatesWithMetrics(ctx context.Context, q *gen.Queries) ([]ConnectorState, error) {
	return r.loadStatesInternal(ctx, q, true)
}

func (r *ConnectorRegistry) loadStatesInternal(ctx context.Context, q *gen.Queries, withMetrics bool) ([]ConnectorState, error) {
	var (
		states   []ConnectorState
		startGen uint64
		cacheTTL time.Duration
	)
	r.cacheMu.RLock()
	cacheTTL = r.cacheTTL
	startGen = r.cacheGen
	if cacheTTL > 0 && len(r.cachedStates) > 0 && time.Since(r.cachedStatesAt) < cacheTTL {
		states = make([]ConnectorState, len(r.cachedStates))
		copy(states, r.cachedStates)
	}
	r.cacheMu.RUnlock()

	if states == nil {
		store := configstore.NewStoreWithCipher(nil, q, r.secretCipher)
		rows, secretRowsByKind, err := store.ListConnectorConfigsWithSecretRows(ctx)
		if err != nil {
			return nil, err
		}

		configRows := make(map[string]gen.ConnectorConfig, len(rows))
		typedConfigs := make(map[string]any, len(rows))
		rawConfigs := make(map[string][]byte, len(rows))
		configErrors := make(map[string]error)
		for _, row := range rows {
			kind := strings.ToLower(strings.TrimSpace(row.Kind))
			configRows[kind] = row

			typed, handled, err := store.ResolveTypedConfigRowWithSecretRows(row, secretRowsByKind[kind])
			if err != nil {
				configErrors[kind] = err
				continue
			}
			if handled {
				typedConfigs[kind] = typed
				continue
			}
			resolved, err := store.ResolveConnectorConfigRowWithSecretRows(row, secretRowsByKind[kind])
			if err != nil {
				configErrors[kind] = err
				continue
			}
			rawConfigs[kind] = resolved.ResolvedConfig
		}

		states = make([]ConnectorState, 0, len(r.order))
		for _, kind := range r.order {
			def := r.definitions[kind]
			state := ConnectorState{
				Definition: def,
			}

			if row, ok := configRows[kind]; ok {
				state.Enabled = row.Enabled
			}

			if err, ok := configErrors[kind]; ok {
				state.ConfigError = fmt.Sprintf("resolve config for %s: %v", kind, err)
				slog.Warn("connector config resolve failed", "kind", kind, "err", err)
				states = append(states, state)
				continue
			}

			if cfg, ok := typedConfigs[kind]; ok {
				state.Config = cfg
				state.Configured = def.IsConfigured(cfg)
				state.SourceName = def.SourceName(cfg)
			} else if raw, ok := rawConfigs[kind]; ok {
				cfg, err := def.DecodeConfig(raw)
				if err != nil {
					state.ConfigError = fmt.Sprintf("decode config for %s: %v", kind, err)
					slog.Warn("connector config decode failed", "kind", kind, "err", err)
					states = append(states, state)
					continue
				}
				state.Config = cfg
				state.Configured = def.IsConfigured(cfg)
				state.SourceName = def.SourceName(cfg)
			}

			states = append(states, state)
		}

		if cacheTTL > 0 {
			cached := make([]ConnectorState, len(states))
			copy(cached, states)
			r.cacheMu.Lock()
			if r.cacheTTL > 0 && r.cacheGen == startGen {
				r.cachedStates = cached
				r.cachedStatesAt = time.Now()
			}
			r.cacheMu.Unlock()
		}
	}

	if withMetrics {
		r.populateMetrics(ctx, q, states)
	}

	return states, nil
}

// ConfiguredSourcePairs returns deduplicated normalized (source_kind, source_name)
// slices for every enabled, configured connector in states.
func ConfiguredSourcePairs(states []ConnectorState) ([]string, []string) {
	type pair struct {
		kind string
		name string
	}
	seen := make(map[pair]struct{}, len(states))
	kinds := make([]string, 0, len(states))
	names := make([]string, 0, len(states))
	for _, state := range states {
		if !state.Enabled || !state.Configured || state.Definition == nil {
			continue
		}
		kind := configstore.NormalizeSourceKind(state.Definition.Kind())
		name := strings.TrimSpace(state.SourceName)
		if kind == "" || name == "" {
			continue
		}
		p := pair{kind: kind, name: name}
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		kinds = append(kinds, kind)
		names = append(names, name)
	}
	return kinds, names
}

func (r *ConnectorRegistry) populateMetrics(ctx context.Context, q *gen.Queries, states []ConnectorState) {
	configuredKinds, configuredNames := ConfiguredSourcePairs(states)
	type batchReq struct {
		stateIdx       int
		sourceKind     string
		sourceName     string
		entityCategory string
	}
	var batchReqs []batchReq
	for idx := range states {
		state := &states[idx]
		if !state.Configured || !state.Enabled {
			continue
		}
		provider := state.Definition.MetricsProvider()
		if provider == nil {
			continue
		}
		if smp, ok := provider.(sourceMetricsProvider); ok {
			batchReqs = append(batchReqs, batchReq{
				stateIdx:       idx,
				sourceKind:     smp.sourceKind,
				sourceName:     state.SourceName,
				entityCategory: smp.entityCategory,
			})
			continue
		}
		m, err := provider.FetchMetrics(ctx, q, state.SourceName, configuredKinds, configuredNames)
		if err != nil {
			slog.Warn("connector metrics fetch failed", "kind", state.Definition.Kind(), "name", state.SourceName, "err", err)
		} else {
			state.Metrics = &m
		}
	}

	if len(batchReqs) == 0 {
		return
	}
	kinds := make([]string, len(batchReqs))
	names := make([]string, len(batchReqs))
	cats := make([]string, len(batchReqs))
	for i, req := range batchReqs {
		kinds[i] = req.sourceKind
		names[i] = req.sourceName
		cats[i] = req.entityCategory
	}
	rows, err := q.ListSourceAccountMetricsBySources(ctx, gen.ListSourceAccountMetricsBySourcesParams{
		ConfiguredSourceKinds: configuredKinds,
		ConfiguredSourceNames: configuredNames,
		SourceKinds:           kinds,
		SourceNames:           names,
		EntityCategories:      cats,
	})
	if err != nil {
		// Fall back per source if bulk query fails.
		for _, req := range batchReqs {
			state := &states[req.stateIdx]
			m, ferr := state.Definition.MetricsProvider().FetchMetrics(ctx, q, state.SourceName, configuredKinds, configuredNames)
			if ferr != nil {
				slog.Warn("connector metrics fetch failed", "kind", state.Definition.Kind(), "name", state.SourceName, "err", ferr)
			} else {
				state.Metrics = &m
			}
		}
		return
	}
	type metricsKey struct {
		kind           string
		name           string
		entityCategory string
	}
	byKey := make(map[metricsKey]ConnectorMetrics, len(rows))
	for _, row := range rows {
		byKey[metricsKey{kind: row.SourceKind, name: row.SourceName, entityCategory: row.EntityCategory}] = ConnectorMetrics{
			Total:       row.Total,
			Anchored:    row.Anchored,
			NeedsAnchor: row.NeedsAnchor,
		}
	}
	for _, req := range batchReqs {
		m := byKey[metricsKey{kind: req.sourceKind, name: req.sourceName, entityCategory: req.entityCategory}]
		states[req.stateIdx].Metrics = &m
	}
}

func (r *ConnectorRegistry) DecodeConfigRow(ctx context.Context, q *gen.Queries, row gen.ConnectorConfig) (any, error) {
	kind := strings.ToLower(strings.TrimSpace(row.Kind))
	def, ok := r.Get(kind)
	if !ok {
		return nil, fmt.Errorf("connector kind %q is not registered", row.Kind)
	}
	store := configstore.NewStoreWithCipher(nil, q, r.secretCipher)
	resolved, err := store.ResolveConnectorConfigRow(ctx, row)
	if err != nil {
		return nil, err
	}
	return def.DecodeConfig(resolved.ResolvedConfig)
}
