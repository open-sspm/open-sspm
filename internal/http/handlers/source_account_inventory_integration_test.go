package handlers

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

func TestSourceAccountInventoryPageQueries(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		const kind = configstore.KindEntra
		queries := h.sourceAccountInventoryQueries(sourceAccountInventoryQueryOptions{
			SourceKind: kind, EntityCategory: registry.EntityCategoryUser,
		})
		load := func(search string, wantCounts, wantLists int) sourceAccountInventoryResult {
			t.Helper()
			counts, lists := 0, 0
			c, _ := newTestContext(http.MethodGet, "/accounts/entra?page=99&q="+search)
			got, err := h.buildSourceAccountInventoryPage(c, sourceAccountInventoryOptions{
				BasePath: "/accounts/entra", ConnectorKind: kind,
				SyncedEmptyState: "No users synced", FilteredEmptyState: "No matches",
				UnavailableMessageFn: entraUnavailableMessage,
				Count: func(ctx context.Context, source, q string) (int64, error) {
					counts++
					return queries.Count(ctx, source, q)
				},
				List: func(ctx context.Context, source, q string, offset, limit int) ([]sourceAccountInventoryAccount, error) {
					lists++
					return queries.List(ctx, source, q, offset, limit)
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if counts != wantCounts || lists != wantLists {
				t.Errorf("q=%q: Count/List calls = %d/%d, want %d/%d", search, counts, lists, wantCounts, wantLists)
			}
			if query := got.PageData.Query; query.Q != search || query.Page != 99 || query.BasePath != "/accounts/entra" {
				t.Errorf("q=%q: unexpected query %+v", search, query)
			}
			return got
		}
		checkEmpty := func(got sourceAccountInventoryResult, message string) {
			t.Helper()
			p := got.PageData
			if p.EmptyStateMsg != message || p.HasAccounts || len(got.Accounts) != 0 || p.TotalCount != 0 ||
				p.Page != 1 || p.TotalPages != 1 || p.ShowingFrom != 0 || p.ShowingTo != 0 {
				t.Errorf("want empty page with %q, got %+v", message, got)
			}
		}

		checkEmpty(load("missing", 0, 0), entraUnavailableMessage(false, false))
		upsertCommandSearchConnectorConfig(t, ctx, pool, kind, true, configstore.EntraConfig{TenantID: "tenant-1"})
		checkEmpty(load("", 1, 0), "No users synced")

		runID := insertCommandSearchSyncRun(t, ctx, pool, kind, "tenant-1")
		for i := 0; i < 21; i++ {
			insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
				SourceKind: kind, SourceName: "tenant-1", ExternalID: fmt.Sprintf("user-%d", i),
				Status: "active", AccountKind: "human", EntityCategory: registry.EntityCategoryUser, RawJSON: "{}",
			})
		}
		checkEmpty(load("missing", 1, 0), "No matches")
		got := load("user", 1, 1)
		p := got.PageData
		if !p.HasAccounts || len(got.Accounts) != 1 || p.TotalCount != 21 || p.Page != 2 ||
			p.TotalPages != 2 || p.ShowingFrom != 21 || p.ShowingTo != 21 {
			t.Errorf("want last page showing account 21, got %+v", got)
		}
	})
}
