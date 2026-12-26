package googleworkspace

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/discovery"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

func TestGoogleWorkspaceClientExternalIDFallsBackToSynthetic(t *testing.T) {
	t.Parallel()

	grant := WorkspaceOAuthTokenGrant{
		UserKey:     "user-1",
		DisplayText: "Example App",
		Scopes:      []string{"scope.a", "scope.b"},
	}
	got := googleWorkspaceClientExternalID(grant)
	if !strings.HasPrefix(got, "google_oauth_client:") || len(got) <= len("google_oauth_client:") {
		t.Fatalf("googleWorkspaceClientExternalID() = %q, want non-empty google_oauth_client: prefix", got)
	}

	normalized := grant
	normalized.Scopes = []string{" SCOPE.A ", "scope.b", "scope.a"}
	if again := googleWorkspaceClientExternalID(normalized); again != got {
		t.Fatalf("normalized duplicate scopes changed synthetic client id: %q vs %q", again, got)
	}

	diffUser := grant
	diffUser.UserKey = "user-2"
	if other := googleWorkspaceClientExternalID(diffUser); other == got {
		t.Fatalf("different UserKey produced identical synthetic client id %q", other)
	}

	diffDisplay := grant
	diffDisplay.DisplayText = "Other App"
	if other := googleWorkspaceClientExternalID(diffDisplay); other == got {
		t.Fatalf("different DisplayText produced identical synthetic client id %q", other)
	}

	diffScopes := grant
	diffScopes.Scopes = []string{"scope.a", "scope.c"}
	if other := googleWorkspaceClientExternalID(diffScopes); other == got {
		t.Fatalf("different Scopes produced identical synthetic client id %q", other)
	}

	explicit := grant
	explicit.ClientID = " 12345.apps.googleusercontent.com "
	if gotExplicit := googleWorkspaceClientExternalID(explicit); gotExplicit != "12345.apps.googleusercontent.com" {
		t.Fatalf("explicit ClientID = %q, want trimmed client id", gotExplicit)
	}
}

func TestBuildGoogleWorkspaceAccountRowsMapsUsersAndGroups(t *testing.T) {
	t.Parallel()

	users := []WorkspaceUser{
		{
			ID:           "u-1",
			PrimaryEmail: "Alice@Example.com",
			Name: struct {
				FullName string `json:"fullName"`
			}{FullName: "Alice"},
		},
		{
			ID:           "u-2",
			PrimaryEmail: "svc@example.iam.gserviceaccount.com",
			Suspended:    true,
		},
	}
	groups := []WorkspaceGroup{
		{
			ID:    "g-1",
			Email: "team@example.com",
			Name:  "Team Group",
		},
	}

	rows := buildGoogleWorkspaceAccountRows(users, groups)
	if len(rows) != 3 {
		t.Fatalf("len(rows) = %d, want 3", len(rows))
	}

	rowByExternalID := make(map[string]registry.SourceAccountRow, len(rows))
	for _, row := range rows {
		rowByExternalID[row.ExternalID] = row
	}

	rawStatus := func(raw []byte) string {
		t.Helper()
		var payload map[string]any
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Fatalf("json.Unmarshal(raw): %v", err)
		}
		status, _ := payload["status"].(string)
		return status
	}

	userRow := rowByExternalID["u-1"]
	if userRow.Email != "alice@example.com" {
		t.Fatalf("user email = %q, want %q", userRow.Email, "alice@example.com")
	}
	if got := rawStatus(userRow.RawJSON); got != "active" {
		t.Fatalf("user status = %q, want %q", got, "active")
	}
	if userRow.AccountKind != registry.AccountKindHuman {
		t.Fatalf("user account kind = %q, want %q", userRow.AccountKind, registry.AccountKindHuman)
	}
	if userRow.EntityCategory != registry.EntityCategoryUser {
		t.Fatalf("user entity category = %q, want %q", userRow.EntityCategory, registry.EntityCategoryUser)
	}

	serviceRow := rowByExternalID["u-2"]
	if serviceRow.AccountKind != registry.AccountKindService {
		t.Fatalf("service account kind = %q, want %q", serviceRow.AccountKind, registry.AccountKindService)
	}
	if got := rawStatus(serviceRow.RawJSON); got != "suspended" {
		t.Fatalf("service status = %q, want %q", got, "suspended")
	}
	if serviceRow.EntityCategory != registry.EntityCategoryUser {
		t.Fatalf("service entity category = %q, want %q", serviceRow.EntityCategory, registry.EntityCategoryUser)
	}

	groupRow := rowByExternalID["g-1"]
	if groupRow.Email != "team@example.com" {
		t.Fatalf("group email = %q, want %q", groupRow.Email, "team@example.com")
	}
	if groupRow.AccountKind != registry.AccountKindUnknown {
		t.Fatalf("group account kind = %q, want %q", groupRow.AccountKind, registry.AccountKindUnknown)
	}
	if got := rawStatus(groupRow.RawJSON); got != "active" {
		t.Fatalf("group status = %q, want %q", got, "active")
	}
	if groupRow.EntityCategory != registry.EntityCategoryGroup {
		t.Fatalf("group entity category = %q, want %q", groupRow.EntityCategory, registry.EntityCategoryGroup)
	}
}

func TestBuildGoogleWorkspaceAdminRoleEntitlementsMapsAssignments(t *testing.T) {
	t.Parallel()

	roles := []WorkspaceAdminRole{
		{RoleID: "role-1", RoleName: "Security Admin"},
	}
	assignments := []WorkspaceAdminRoleAssignment{
		{
			RoleID:       "role-1",
			AssignedTo:   "user-1",
			AssigneeType: "USER",
			ScopeType:    "",
		},
	}

	rows := buildGoogleWorkspaceAdminRoleEntitlements(roles, assignments)
	if len(rows) != 1 {
		t.Fatalf("len(rows) = %d, want 1", len(rows))
	}

	row := rows[0]
	if row.AccountExternalID != "user-1" {
		t.Fatalf("account external id = %q, want %q", row.AccountExternalID, "user-1")
	}
	if row.Kind != "google_admin_role" {
		t.Fatalf("kind = %q, want %q", row.Kind, "google_admin_role")
	}
	if row.Resource != "google_admin_role:role-1" {
		t.Fatalf("resource = %q, want %q", row.Resource, "google_admin_role:role-1")
	}
	if row.Permission != "global" {
		t.Fatalf("permission = %q, want %q", row.Permission, "global")
	}
}

func TestBuildOAuthInventoryRowsMapsAssetsOwnersAndCredentials(t *testing.T) {
	t.Parallel()

	integration := NewGoogleWorkspaceIntegration(nil, "C0123", true)
	grants := []WorkspaceOAuthTokenGrant{
		{
			UserKey:     "u-1",
			ClientID:    "client-1",
			DisplayText: "App One",
			Scopes:      []string{"scope.b", "scope.a", "scope.a"},
		},
		{
			UserKey:     "u-2",
			ClientID:    "client-1",
			DisplayText: "App One",
			Scopes:      []string{"scope.a"},
		},
	}
	users := []WorkspaceUser{
		{
			ID:           "u-1",
			PrimaryEmail: "Owner@One.com",
			Name: struct {
				FullName string `json:"fullName"`
			}{FullName: "Owner One"},
		},
	}

	assets, owners, credentials := integration.buildOAuthInventoryRows(grants, users)
	if len(assets) != 1 {
		t.Fatalf("len(assets) = %d, want 1", len(assets))
	}
	if len(owners) != 2 {
		t.Fatalf("len(owners) = %d, want 2", len(owners))
	}
	if len(credentials) != 2 {
		t.Fatalf("len(credentials) = %d, want 2", len(credentials))
	}

	if assets[0].AssetKind != "google_oauth_client" || assets[0].ExternalID != "client-1" {
		t.Fatalf("unexpected asset row: %#v", assets[0])
	}

	ownerByExternalID := make(map[string]registry.AppAssetOwnerRow, len(owners))
	for _, owner := range owners {
		ownerByExternalID[owner.OwnerExternalID] = owner
	}
	if ownerByExternalID["u-1"].OwnerEmail != "owner@one.com" {
		t.Fatalf("owner email = %q, want %q", ownerByExternalID["u-1"].OwnerEmail, "owner@one.com")
	}
	if ownerByExternalID["u-1"].OwnerDisplayName != "Owner One" {
		t.Fatalf("owner display = %q, want %q", ownerByExternalID["u-1"].OwnerDisplayName, "Owner One")
	}
	if ownerByExternalID["u-2"].OwnerEmail != "u-2" {
		t.Fatalf("fallback owner email = %q, want %q", ownerByExternalID["u-2"].OwnerEmail, "u-2")
	}

	for _, cred := range credentials {
		if cred.AssetRefKind != "google_oauth_client" {
			t.Fatalf("credential asset ref kind = %q, want %q", cred.AssetRefKind, "google_oauth_client")
		}
		if cred.AssetRefExternalID != "google_oauth_client:client-1" {
			t.Fatalf("credential asset ref external id = %q, want %q", cred.AssetRefExternalID, "google_oauth_client:client-1")
		}
		if !strings.HasPrefix(cred.ExternalID, "grant:client-1:") {
			t.Fatalf("credential external id = %q, expected grant prefix", cred.ExternalID)
		}
	}
}

func TestBuildGoogleWorkspaceAuditEventRowsMapsTokenActivity(t *testing.T) {
	t.Parallel()

	var withEvent WorkspaceActivity
	if err := json.Unmarshal([]byte(`{
		"id":{"time":"2026-02-20T10:00:00Z","uniqueQualifier":"uq-1"},
		"actor":{"email":"Admin@Example.com","profileId":"p-1"},
		"events":[{"name":"authorize","parameters":[{"name":"client_id","value":"client-1"},{"name":"display_name","value":"Example App"}]}]
	}`), &withEvent); err != nil {
		t.Fatalf("unmarshal withEvent: %v", err)
	}
	withEvent.RawJSON = []byte(`{"event":"with"}`)

	var withoutEvent WorkspaceActivity
	if err := json.Unmarshal([]byte(`{
		"id":{"time":"2026-02-20T10:01:00Z","uniqueQualifier":"uq-2"},
		"actor":{"email":"Admin@Example.com","profileId":"p-1"},
		"events":[{"parameters":[{"name":"client_id","value":"client-1"},{"name":"display_name","value":"Example App"}]}]
	}`), &withoutEvent); err != nil {
		t.Fatalf("unmarshal withoutEvent: %v", err)
	}
	withoutEvent.Events[0].Name = ""
	withoutEvent.Events[0].Type = ""
	withoutEvent.RawJSON = []byte(`{"event":"without"}`)

	rows := buildGoogleWorkspaceAuditEventRows([]WorkspaceActivity{withEvent, withoutEvent})
	if len(rows) != 2 {
		t.Fatalf("len(rows) = %d, want 2", len(rows))
	}

	first := rows[0]
	if first.EventType != "authorize" {
		t.Fatalf("first event type = %q, want %q", first.EventType, "authorize")
	}
	if first.TargetExternalID != "client-1" {
		t.Fatalf("first target external id = %q, want %q", first.TargetExternalID, "client-1")
	}
	if first.ActorExternalID != "p-1" {
		t.Fatalf("first actor external id = %q, want %q", first.ActorExternalID, "p-1")
	}
	if first.CredentialExternalID != googleWorkspaceGrantExternalID("client-1", "p-1") {
		t.Fatalf("first credential external id = %q", first.CredentialExternalID)
	}

	second := rows[1]
	if second.EventType != "token.activity" {
		t.Fatalf("second event type = %q, want %q", second.EventType, "token.activity")
	}
}

func TestNormalizeDiscoverySourceFromActivity(t *testing.T) {
	t.Parallel()

	var activity WorkspaceActivity
	if err := json.Unmarshal([]byte(`{
		"events":[{"parameters":[
			{"name":"clientId","value":"client-123"},
			{"name":"application_name","value":"App Name"},
			{"name":"app_domain","value":"example.com"}
		]}]
	}`), &activity); err != nil {
		t.Fatalf("unmarshal activity: %v", err)
	}

	appID, appName, appDomain := discoverySourceFromActivityEvent(activity.Events[0])
	if appID != "client-123" {
		t.Fatalf("appID = %q, want %q", appID, "client-123")
	}
	if appName != "App Name" {
		t.Fatalf("appName = %q, want %q", appName, "App Name")
	}
	if appDomain != "example.com" {
		t.Fatalf("appDomain = %q, want %q", appDomain, "example.com")
	}
}

func TestMultiEventWorkspaceActivityPreservesPerEventClientAndScopes(t *testing.T) {
	t.Parallel()

	var activity WorkspaceActivity
	if err := json.Unmarshal([]byte(`{
		"id":{"time":"2026-02-20T10:00:00Z","uniqueQualifier":"uq-multi"},
		"actor":{"email":"alice@example.com","profileId":"p-1"},
		"events":[
			{
				"name":"authorize",
				"parameters":[
					{"name":"client_id","value":"client-a"},
					{"name":"app_name","value":"App Alpha"},
					{"name":"scope","multiValue":["scope.a"]}
				]
			},
			{
				"name":"authorize",
				"parameters":[
					{"name":"client_id","value":"client-b"},
					{"name":"app_name","value":"App Beta"},
					{"name":"scope","multiValue":["scope.b"]}
				]
			}
		]
	}`), &activity); err != nil {
		t.Fatalf("unmarshal multi-event activity: %v", err)
	}
	activity.RawJSON = []byte(`{}`)

	auditRows := buildGoogleWorkspaceAuditEventRows([]WorkspaceActivity{activity})
	if len(auditRows) != 2 {
		t.Fatalf("len(auditRows) = %d, want 2", len(auditRows))
	}
	if auditRows[0].TargetExternalID != "client-a" || auditRows[1].TargetExternalID != "client-b" {
		t.Fatalf("audit targets = (%q, %q), want (client-a, client-b)", auditRows[0].TargetExternalID, auditRows[1].TargetExternalID)
	}

	integration := &GoogleWorkspaceIntegration{customerID: "C0123"}
	sources, events := integration.normalizeDiscovery(nil, []WorkspaceActivity{activity}, nil, time.Date(2026, time.February, 20, 12, 0, 0, 0, time.UTC))
	if len(sources) != 2 {
		t.Fatalf("len(sources) = %d, want 2 distinct apps", len(sources))
	}
	if len(events) != 2 {
		t.Fatalf("len(events) = %d, want 2", len(events))
	}
	if events[0].SourceAppID != "client-a" || len(events[0].Scopes) != 1 || events[0].Scopes[0] != "scope.a" {
		t.Fatalf("events[0] = (app=%q scopes=%v), want (client-a, [scope.a])", events[0].SourceAppID, events[0].Scopes)
	}
	if events[1].SourceAppID != "client-b" || len(events[1].Scopes) != 1 || events[1].Scopes[0] != "scope.b" {
		t.Fatalf("events[1] = (app=%q scopes=%v), want (client-b, [scope.b])", events[1].SourceAppID, events[1].Scopes)
	}
}

func TestGoogleWorkspaceAutoBindingCandidates(t *testing.T) {
	t.Parallel()

	testdb.WithDatabase(t, testdb.Options{NamePrefix: "opensspm_gws_bindings"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)

		_, err = tx.Exec(ctx, `
			INSERT INTO sync_runs (id, source_kind, source_name, run_mode, status, started_at, finished_at) VALUES
				(1, 'google_workspace', 'C1', 'discovery', 'success', now(), now()),
				(2, 'google_workspace', 'C1', 'discovery', 'running', now(), NULL);
			INSERT INTO saas_apps (id, canonical_key) SELECT n, 'app-' || n FROM generate_series(1, 16) n;

			INSERT INTO saas_app_sources
				(saas_app_id, source_kind, source_name, source_app_id, seen_in_run_id, last_observed_run_id, expired_at)
			VALUES
				(1, 'google_workspace', 'C1', 'duplicate-a', 2, 2, NULL),
				(1, 'google_workspace', 'C1', 'duplicate-b', 2, 2, NULL),
				(2, 'google_workspace', 'C1', 'older-only', 1, 1, NULL),
				(3, 'google_workspace', 'C1', 'current', 2, NULL, NULL),
				(3, E'\u00a0google_workspace\t', E' C1\u3000', E'\u2003older-client\n', 1, 1, NULL),
				(4, 'google_workspace', 'C2', 'other-candidate', 2, 2, NULL),
				(4, 'google_workspace', 'C1', 'other-sibling', 1, 1, NULL),
				(5, 'google_workspace ', 'C1', 'padded-kind', 2, 2, NULL),
				(6, 'google_workspace', ' C1', 'padded-name', 2, 2, NULL),
				(7, 'google_workspace', 'C1', 'pending-source', 2, NULL, NULL),
				(8, 'google_workspace', 'C1', 'expired-source', 2, 1, now()),
				(9, 'google_workspace', 'C1', E'\t\u202f', 2, 2, NULL),
				(10, 'google_workspace', 'C1', 'pending-asset', 2, 2, NULL),
				(11, 'google_workspace', 'C1', 'expired-asset', 2, 2, NULL),
				(12, 'google_workspace', 'C1', 'other-asset', 2, 2, NULL),
				(13, 'google_workspace', 'C1', 'wrong-kind', 2, 2, NULL),
				(14, 'google_workspace', 'C1', 'padded-asset', 2, 2, NULL),
				(15, 'google_workspace', 'C1', 'no-client', 2, 2, NULL),
				(15, 'google_workspace', 'C2', 'wrong-customer', 1, 1, NULL),
				(15, 'okta', 'C1', 'wrong-source', 1, 1, NULL),
				(16, 'google_workspace', 'C1', E'\u200bzero-width', 2, 2, NULL);

			INSERT INTO app_assets (source_kind, source_name, asset_kind, external_id, last_observed_run_id)
			SELECT 'google_workspace', 'C1', 'google_oauth_client', client, 1
			FROM unnest(ARRAY['duplicate-a', 'duplicate-b', 'older-only', 'older-client', 'other-sibling',
				'padded-kind', 'padded-name', 'pending-source', 'expired-source', '', ' padded-asset ',
				'wrong-customer', 'wrong-source', 'zero-width']) AS client;
			INSERT INTO app_assets (source_kind, source_name, asset_kind, external_id, last_observed_run_id, expired_at) VALUES
				('google_workspace', 'C1', 'google_oauth_client', 'pending-asset', NULL, NULL),
				('google_workspace', 'C1', 'google_oauth_client', 'expired-asset', 1, now()),
				('google_workspace', 'C2', 'google_oauth_client', 'other-asset', 1, NULL),
				('okta', 'C1', 'google_oauth_client', 'wrong-kind', 1, NULL),
				('google_workspace', 'C1', 'other_kind', 'wrong-kind', 1, NULL);
		`)
		if err != nil {
			t.Fatal(err)
		}

		q := gen.New(tx)
		got, err := q.ListGoogleWorkspaceAutoBindingAppIDs(ctx, gen.ListGoogleWorkspaceAutoBindingAppIDsParams{
			SourceName: "C1", SeenInRunID: 2,
		})
		if err != nil {
			t.Fatal(err)
		}
		want := []int64{1, 3}
		if !slices.Equal(got, want) {
			t.Fatalf("candidate IDs = %v, want %v", got, want)
		}

		integration := GoogleWorkspaceIntegration{customerID: "C1"}
		if err := integration.seedGoogleWorkspaceAutoBindings(ctx, q, 2); err != nil {
			t.Fatal(err)
		}
		var bound []int64
		if err := tx.QueryRow(ctx, `
			SELECT array_agg(saas_app_id ORDER BY saas_app_id) FROM saas_app_bindings
			WHERE connector_kind = 'google_workspace' AND connector_source_name = 'C1'
			  AND binding_source = 'auto' AND confidence = 0.8::real AND is_primary
		`).Scan(&bound); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(bound, want) {
			t.Fatalf("bound IDs = %v, want %v", bound, want)
		}
	})
}

func TestGoogleWorkspaceSyncDiscoveryUsesSeparateSignalWatermarks(t *testing.T) {
	t.Parallel()

	testdb.WithDatabase(t, testdb.Options{NamePrefix: "opensspm_gws_discovery"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		q := gen.New(pool)
		now := time.Now().UTC().Truncate(time.Second)
		loginObservedAt := now.Add(-1 * time.Hour)
		tokenObservedAt := now.Add(-6 * time.Hour)

		seedRunID, err := registry.StartSyncRunWithMode(ctx, q, configstore.KindGoogleWorkspace, "C0123", registry.RunModeDiscovery)
		if err != nil {
			t.Fatalf("StartSyncRunWithMode(seed): %v", err)
		}
		if _, err := q.UpsertSaaSAppsBulk(ctx, gen.UpsertSaaSAppsBulkParams{
			CanonicalKeys:  []string{"app-1"},
			DisplayNames:   []string{"App One"},
			PrimaryDomains: []string{"app1.example.com"},
			VendorNames:    []string{"Vendor"},
			Categories:     []string{""},
			FirstSeenAts:   []pgtype.Timestamptz{{Time: tokenObservedAt, Valid: true}},
			LastSeenAts:    []pgtype.Timestamptz{{Time: now, Valid: true}},
		}); err != nil {
			t.Fatalf("UpsertSaaSAppsBulk(): %v", err)
		}
		if _, err := q.UpsertSaaSAppEventsBulkBySource(ctx, gen.UpsertSaaSAppEventsBulkBySourceParams{
			SourceKind:        configstore.KindGoogleWorkspace,
			SourceName:        "C0123",
			CanonicalKeys:     []string{"app-1", "app-1", "app-1"},
			SignalKinds:       []string{discovery.SignalKindIDPSSO, discovery.SignalKindOAuth, discovery.SignalKindOAuth},
			EventExternalIds:  []string{"login:1", "token:1", "inventory:grant-1"},
			SourceAppIds:      []string{"client-1", "client-1", "client-1"},
			SourceAppNames:    []string{"App One", "App One", "App One"},
			SourceAppDomains:  []string{"app1.example.com", "app1.example.com", "app1.example.com"},
			ActorExternalIds:  []string{"u1", "u1", "u1"},
			ActorEmails:       []string{"u1@example.com", "u1@example.com", "u1@example.com"},
			ActorDisplayNames: []string{"u1@example.com", "u1@example.com", "u1@example.com"},
			ObservedAts: []pgtype.Timestamptz{
				{Time: loginObservedAt, Valid: true},
				{Time: tokenObservedAt, Valid: true},
				{Time: now, Valid: true},
			},
			ScopesJsons: [][]byte{[]byte("[]"), []byte("[]"), []byte("[]")},
			RawJsons:    [][]byte{[]byte("{}"), []byte("{}"), []byte("{}")},
			SeenInRunID: seedRunID,
		}); err != nil {
			t.Fatalf("UpsertSaaSAppEventsBulkBySource(): %v", err)
		}
		if _, err := q.PromoteSaaSAppEventsSeenInRunBySource(ctx, gen.PromoteSaaSAppEventsSeenInRunBySourceParams{
			LastObservedRunID: seedRunID,
			SourceKind:        configstore.KindGoogleWorkspace,
			SourceName:        "C0123",
		}); err != nil {
			t.Fatalf("PromoteSaaSAppEventsSeenInRunBySource(): %v", err)
		}

		var gotLoginStartTime, gotTokenStartTime string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/token":
				_, _ = io.WriteString(w, `{"access_token":"access-token","expires_in":3600}`)
			case "/admin/reports/v1/activity/users/all/applications/login":
				gotLoginStartTime = r.URL.Query().Get("startTime")
				_, _ = io.WriteString(w, `{"items":[]}`)
			case "/admin/reports/v1/activity/users/all/applications/token":
				gotTokenStartTime = r.URL.Query().Get("startTime")
				_, _ = io.WriteString(w, `{"items":[]}`)
			case "/admin/directory/v1/users":
				_, _ = io.WriteString(w, `{"users":[]}`)
			default:
				http.NotFound(w, r)
			}
		}))
		defer server.Close()

		client, err := NewClientWithOptions(testServiceAccountConfig(t, server.URL+"/token"), ClientOptions{
			HTTPClient:       server.Client(),
			DirectoryBaseURL: server.URL + "/admin/directory/v1",
			ReportsBaseURL:   server.URL + "/admin/reports/v1",
			TokenURL:         server.URL + "/token",
		})
		if err != nil {
			t.Fatalf("NewClientWithOptions(): %v", err)
		}

		nextRunID, err := registry.StartSyncRunWithMode(ctx, q, configstore.KindGoogleWorkspace, "C0123", registry.RunModeDiscovery)
		if err != nil {
			t.Fatalf("StartSyncRunWithMode(next): %v", err)
		}
		integration := NewGoogleWorkspaceIntegration(client, "C0123", true)
		if err := integration.syncDiscovery(ctx, q, func(registry.Event) {}, nextRunID); err != nil {
			t.Fatalf("syncDiscovery(): %v", err)
		}

		wantLogin := loginObservedAt.Add(-googleWorkspaceDiscoveryWatermarkSkew).Format(time.RFC3339)
		wantToken := tokenObservedAt.Add(-googleWorkspaceDiscoveryWatermarkSkew).Format(time.RFC3339)
		if gotLoginStartTime != wantLogin {
			t.Fatalf("login startTime = %q, want %q", gotLoginStartTime, wantLogin)
		}
		if gotTokenStartTime != wantToken {
			t.Fatalf("token startTime = %q, want %q", gotTokenStartTime, wantToken)
		}
	})
}
