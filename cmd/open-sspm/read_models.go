package main

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/config"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/readmodels"
)

func rebuildStoredReadModels(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, cfg config.Config) error {
	projector := readmodels.NewProjector(pool, q, readmodels.RefreshConfigFromConfig(cfg))

	switch cfg.StartupReadModelRebuildMode {
	case config.StartupReadModelRebuildAlways:
		slog.Info("rebuilding stored read models on startup", "reason", "forced")
		return projector.RebuildAllReadModels(ctx)
	case config.StartupReadModelRebuildAuto:
		needsRebuild, err := projector.StoredReadModelsNeedRebuild(ctx)
		if err != nil {
			return err
		}
		if needsRebuild {
			slog.Info("rebuilding stored read models on startup", "reason", "missing_projections")
			return projector.RebuildAllReadModels(ctx)
		}
		slog.Info("refreshing connector source state and policy-backed risk read models on startup")
		if err := projector.RefreshConnectorSourceState(ctx); err != nil {
			return err
		}
		if err := projector.RefreshAllSaaSAppRiskReadModels(ctx); err != nil {
			return err
		}
		if err := projector.RefreshAllCredentialArtifactRiskReadModels(ctx); err != nil {
			return err
		}
		return projector.RefreshAllNonHumanPrincipalReadModels(ctx)
	default:
		return fmt.Errorf("unsupported startup read model rebuild mode %q", cfg.StartupReadModelRebuildMode)
	}
}
