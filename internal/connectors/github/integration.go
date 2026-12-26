package github

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"strconv"
	"strings"
	gosync "sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/identity"
)

const (
	githubAppAssetBatchSize   = 1000
	githubOwnerBatchSize      = 2000
	githubCredentialBatchSize = 2000
	githubAuditEventBatchSize = 2000
)

type GitHubIntegration struct {
	client     *Client
	org        string
	enterprise string
	workers    int
	scim       bool
}

type githubProgrammaticSyncSummary struct {
	AppAssets   int
	Owners      int
	Credentials int
	AuditEvents int
}

type programmaticSyncError struct {
	kind string
	err  error
}

func (e *programmaticSyncError) Error() string {
	if e == nil || e.err == nil {
		return "programmatic sync failed"
	}
	return e.err.Error()
}

func (e *programmaticSyncError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func NewGitHubIntegration(client *Client, org string, enterprise string, workers int, scimEnabled bool) *GitHubIntegration {
	if workers < 1 {
		workers = 6
	}
	return &GitHubIntegration{
		client:     client,
		org:        strings.TrimSpace(org),
		enterprise: strings.TrimSpace(enterprise),
		workers:    workers,
		scim:       scimEnabled,
	}
}

func (i *GitHubIntegration) Kind() string { return "github" }
func (i *GitHubIntegration) Name() string { return i.org }
func (i *GitHubIntegration) Role() registry.IntegrationRole {
	return registry.RoleApp
}

func (i *GitHubIntegration) InitEvents() []registry.Event {
	return []registry.Event{
		{Source: "github", Stage: "list-members", Current: 0, Total: 1, Message: "listing org members"},
		{Source: "github", Stage: "resolve-emails", Current: 0, Total: 1, Message: "resolving member emails"},
		{Source: "github", Stage: "list-teams", Current: 0, Total: 1, Message: "listing teams"},
		{Source: "github", Stage: "fetch-team-data", Current: 0, Total: registry.UnknownTotal, Message: "fetching team members/repos"},
		{Source: "github", Stage: "write-members", Current: 0, Total: registry.UnknownTotal, Message: "writing members"},
		{Source: "github", Stage: "list-programmatic-assets", Current: 0, Total: 1, Message: "listing GitHub repositories"},
		{Source: "github", Stage: "list-deploy-keys", Current: 0, Total: registry.UnknownTotal, Message: "listing repository deploy keys"},
		{Source: "github", Stage: "list-pat-governance", Current: 0, Total: 2, Message: "listing PAT governance datasets"},
		{Source: "github", Stage: "list-installations", Current: 0, Total: 1, Message: "listing GitHub app installations"},
		{Source: "github", Stage: "list-audit-events", Current: 0, Total: 1, Message: "listing GitHub audit events"},
		{Source: "github", Stage: "write-programmatic-assets", Current: 0, Total: registry.UnknownTotal, Message: "writing programmatic app assets"},
		{Source: "github", Stage: "write-programmatic-owners", Current: 0, Total: registry.UnknownTotal, Message: "writing programmatic asset owners"},
		{Source: "github", Stage: "write-programmatic-credentials", Current: 0, Total: registry.UnknownTotal, Message: "writing programmatic credential metadata"},
		{Source: "github", Stage: "write-programmatic-audit-events", Current: 0, Total: registry.UnknownTotal, Message: "writing programmatic credential audit events"},
	}
}

func (i *GitHubIntegration) Run(ctx context.Context, q *gen.Queries, pool *pgxpool.Pool, report func(registry.Event), _ registry.RunMode) error {
	started := time.Now()
	slog.Info("syncing GitHub", "org", i.org)

	runID, err := registry.StartSyncRun(ctx, q, "github", i.org)
	if err != nil {
		return err
	}

	members, err := i.client.ListOrgMembers(ctx, i.org)
	if err != nil {
		report(registry.Event{Source: "github", Stage: "list-members", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
	}

	externalByLogin := make(map[string]githubExternalIdentity)

	samlIdentities, err := i.client.ListOrgSAMLExternalIdentities(ctx, i.org)
	if err != nil {
		slog.Warn("github saml external identities lookup failed", "org", i.org, "err", err)
		report(registry.Event{Source: "github", Stage: "resolve-emails", Message: fmt.Sprintf("saml identity lookup failed: %v", err), Err: err})
		if errors.Is(err, ErrNoSAMLIdentityProvider) && strings.TrimSpace(i.enterprise) != "" {
			slog.Info("github trying enterprise external identities", "enterprise", i.enterprise, "org", i.org)
			samlIdentities, err = i.client.ListEnterpriseSAMLExternalIdentities(ctx, i.enterprise)
			if err != nil {
				slog.Warn("github enterprise external identities lookup failed", "enterprise", i.enterprise, "err", err)
				report(registry.Event{Source: "github", Stage: "resolve-emails", Message: fmt.Sprintf("enterprise saml identity lookup failed: %v", err), Err: err})
			}
		}
	}
	if err == nil {
		for _, identity := range samlIdentities {
			login := strings.ToLower(strings.TrimSpace(identity.Login))
			nameID := strings.TrimSpace(identity.NameID)
			scimUserName := strings.TrimSpace(identity.SCIMUserName)
			scimEmail := strings.TrimSpace(identity.SCIMEmail)
			userEmail := strings.TrimSpace(identity.UserEmail)
			if login == "" || (nameID == "" && scimUserName == "" && scimEmail == "" && userEmail == "") {
				continue
			}
			externalByLogin[login] = githubExternalIdentity{nameID: nameID, scimUserName: scimUserName, scimEmail: scimEmail, userEmail: userEmail}
		}
	}

	scimByUserName := make(map[string]SCIMUser)
	scimByLogin := make(map[string]SCIMUser)
	if i.scim {
		scimUsers, err := i.client.ListOrgSCIMUsers(ctx, i.org)
		if err != nil {
			slog.Warn("github scim users lookup failed", "org", i.org, "err", err)
			report(registry.Event{Source: "github", Stage: "resolve-emails", Message: fmt.Sprintf("scim user lookup failed: %v", err), Err: err})
		} else {
			for _, u := range scimUsers {
				if v := strings.ToLower(strings.TrimSpace(u.UserName)); v != "" {
					scimByUserName[v] = u
				}
				if v := strings.ToLower(strings.TrimSpace(u.GitHubLogin)); v != "" {
					scimByLogin[v] = u
				}
			}
			if len(scimUsers) == 0 {
				slog.Warn("github scim enabled but returned 0 users", "org", i.org)
			}
		}
	}

	resolvedEmails := 0
	for idx := range members {
		if email := strings.TrimSpace(resolveGitHubMemberEmail(members[idx].Login, i.scim, externalByLogin, scimByLogin, scimByUserName)); email != "" {
			members[idx].Email = email
			resolvedEmails++
		}
	}
	emailsWithValue := 0
	for _, member := range members {
		if strings.TrimSpace(member.Email) != "" {
			emailsWithValue++
		}
	}
	report(registry.Event{Source: "github", Stage: "resolve-emails", Current: 1, Total: 1, Message: fmt.Sprintf("resolved %d/%d member emails via SAML/SCIM (total_with_email=%d scim=%t external_identities=%d scim_users=%d)", resolvedEmails, len(members), emailsWithValue, i.scim, len(externalByLogin), len(scimByUserName))})
	slog.Info("github resolved member emails via SAML/SCIM",
		"resolved", resolvedEmails,
		"total_members", len(members),
		"total_with_email", emailsWithValue,
		"scim", i.scim,
		"external_identities", len(externalByLogin),
		"scim_users", len(scimByUserName),
	)

	report(registry.Event{Source: "github", Stage: "list-members", Current: 1, Total: 1, Message: fmt.Sprintf("found %d members (%d with email)", len(members), emailsWithValue)})

	teams, err := i.client.ListTeams(ctx, i.org)
	if err != nil {
		report(registry.Event{Source: "github", Stage: "list-teams", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindAPI)
	}
	report(registry.Event{Source: "github", Stage: "list-teams", Current: 1, Total: 1, Message: fmt.Sprintf("found %d teams", len(teams))})
	report(registry.Event{Source: "github", Stage: "fetch-team-data", Current: 0, Total: int64(len(teams)), Message: fmt.Sprintf("fetching %d teams", len(teams))})

	teamMembers := make(map[string][]string)
	teamRepos := make(map[string][]TeamRepo)
	if len(teams) > 0 {
		type teamResult struct {
			slug    string
			members []TeamMember
			repos   []TeamRepo
			err     error
		}

		teamCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		jobs := make(chan Team, len(teams))
		results := make(chan teamResult, len(teams))
		var teamsDone atomic.Int64

		workers := max(min(len(teams), i.workers), 1)

		var wg gosync.WaitGroup
		for j := 0; j < workers; j++ {
			wg.Go(func() {
				for team := range jobs {
					if teamCtx.Err() != nil {
						return
					}
					members, err := i.client.ListTeamMembers(teamCtx, i.org, team.Slug)
					if err != nil {
						results <- teamResult{slug: team.Slug, err: fmt.Errorf("github team %s members: %w", team.Slug, err)}
						cancel()
						continue
					}
					repos, err := i.client.ListTeamRepos(teamCtx, i.org, team.Slug)
					if err != nil {
						results <- teamResult{slug: team.Slug, err: fmt.Errorf("github team %s repos: %w", team.Slug, err)}
						cancel()
						continue
					}
					n := teamsDone.Add(1)
					report(registry.Event{
						Source:  "github",
						Stage:   "fetch-team-data",
						Current: n,
						Total:   int64(len(teams)),
						Message: fmt.Sprintf("teams %d/%d", n, len(teams)),
					})
					results <- teamResult{slug: team.Slug, members: members, repos: repos}
				}
			})
		}

		for _, team := range teams {
			jobs <- team
		}
		close(jobs)
		wg.Wait()
		close(results)

		var firstErr error
		var firstNonCancelErr error
		for res := range results {
			if res.err != nil {
				if firstErr == nil {
					firstErr = res.err
				}
				if firstNonCancelErr == nil && !errors.Is(res.err, context.Canceled) {
					firstNonCancelErr = res.err
				}
				continue
			}
			for _, m := range res.members {
				teamMembers[m.Login] = append(teamMembers[m.Login], res.slug)
			}
			teamRepos[res.slug] = res.repos
		}

		if firstNonCancelErr != nil {
			firstErr = firstNonCancelErr
		}
		if firstErr != nil {
			report(registry.Event{Source: "github", Stage: "fetch-team-data", Message: firstErr.Error(), Err: firstErr})
			return registry.FailSyncRun(ctx, q, runID, firstErr, registry.SyncErrorKindAPI)
		}
	}

	report(registry.Event{
		Source:  "github",
		Stage:   "write-members",
		Current: 0,
		Total:   int64(len(members) + len(teams)),
		Message: fmt.Sprintf("writing %d principals", len(members)+len(teams)),
	})

	const userBatchSize = 1000
	totalPrincipals := len(members) + len(teams)
	accountRows := make([]registry.SourceAccountRow, 0, totalPrincipals)

	for _, member := range members {
		externalID := strings.TrimSpace(member.Login)
		if externalID == "" {
			continue
		}
		display := strings.TrimSpace(member.DisplayName)
		if display == "" {
			display = externalID
		}
		accountRows = append(accountRows, registry.SourceAccountRow{
			ExternalID:     externalID,
			Email:          identity.NormalizeEmail(member.Email),
			DisplayName:    display,
			AccountKind:    githubMemberAccountKind(member),
			EntityCategory: registry.EntityCategoryUser,
			RawJSON:        registry.WithEntityCategory(registry.NormalizeJSON(member.RawJSON), registry.EntityCategoryUser),
		})
	}

	for _, team := range teams {
		externalID := githubTeamExternalID(team.Slug)
		if externalID == "" {
			continue
		}
		display := strings.TrimSpace(team.Name)
		if display == "" {
			display = strings.TrimSpace(team.Slug)
		}
		accountRows = append(accountRows, registry.SourceAccountRow{
			ExternalID:     externalID,
			DisplayName:    display,
			AccountKind:    registry.AccountKindService,
			EntityCategory: registry.EntityCategoryTeam,
			RawJSON: registry.WithEntityCategory(registry.MarshalJSON(map[string]any{
				"id":   team.ID,
				"name": strings.TrimSpace(team.Name),
				"slug": strings.TrimSpace(team.Slug),
				"org":  i.org,
			}), registry.EntityCategoryTeam),
		})
	}

	if _, err := registry.WriteSourceAccountRows(ctx, q, registry.WriteSourceAccountRowsParams{
		SourceKind: "github",
		SourceName: i.org,
		RunID:      runID,
		BatchSize:  userBatchSize,
		Rows:       accountRows,
		OnBatch:    registry.BatchProgressCallback(report, "github", "write-members", "principals"),
	}); err != nil {
		report(registry.Event{Source: "github", Stage: "write-members", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	const entitlementBatchSize = 5000
	entitlementRows := make([]registry.EntitlementRow, 0, len(members))

	for _, member := range members {
		login := strings.TrimSpace(member.Login)
		if login == "" {
			continue
		}
		entitlementRows = append(entitlementRows, registry.EntitlementRow{
			AccountExternalID: login,
			Kind:              "github_org_role",
			Resource:          "github_org:" + i.org,
			Permission:        member.Role,
			RawJSON:           registry.MarshalJSON(map[string]string{"org": i.org, "role": member.Role}),
		})

		for _, teamSlug := range teamMembers[login] {
			teamSlug = strings.TrimSpace(teamSlug)
			if teamSlug == "" {
				continue
			}
			entitlementRows = append(entitlementRows, registry.EntitlementRow{
				AccountExternalID: login,
				Kind:              "github_team_member",
				Resource:          "github_team:" + i.org + "/" + teamSlug,
				Permission:        "member",
				RawJSON:           registry.MarshalJSON(map[string]string{"team": teamSlug}),
			})

			for _, repo := range teamRepos[teamSlug] {
				repoFullName := strings.TrimSpace(repo.FullName)
				if repoFullName == "" {
					continue
				}
				entitlementRows = append(entitlementRows, registry.EntitlementRow{
					AccountExternalID: login,
					Kind:              "github_team_repo_permission",
					Resource:          "github_repo:" + repoFullName,
					Permission:        repo.Permission,
					RawJSON: registry.MarshalJSON(map[string]string{
						"team":       teamSlug,
						"repo":       repoFullName,
						"permission": repo.Permission,
					}),
				})
			}
		}
	}

	if _, err := registry.WriteEntitlementRows(ctx, q, registry.WriteEntitlementRowsParams{
		SourceKind: "github",
		SourceName: i.org,
		RunID:      runID,
		BatchSize:  entitlementBatchSize,
		Rows:       entitlementRows,
	}); err != nil {
		report(registry.Event{Source: "github", Stage: "write-members", Message: err.Error(), Err: err})
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}

	programmaticSummary, err := i.syncProgrammaticAccess(ctx, q, report, runID)
	if err != nil {
		errorKind := registry.SyncErrorKindUnknown
		var programmaticErr *programmaticSyncError
		if errors.As(err, &programmaticErr) && strings.TrimSpace(programmaticErr.kind) != "" {
			errorKind = strings.TrimSpace(programmaticErr.kind)
		}
		return registry.FailSyncRun(ctx, q, runID, err, errorKind)
	}

	if err := registry.FinalizeAppRun(ctx, q, pool, runID, "github", i.org, time.Since(started)); err != nil {
		return registry.FailSyncRun(ctx, q, runID, err, registry.SyncErrorKindDB)
	}
	slog.Info(
		"github sync complete",
		"org", i.org,
		"members", len(members),
		"programmatic_app_assets", programmaticSummary.AppAssets,
		"programmatic_owners", programmaticSummary.Owners,
		"programmatic_credentials", programmaticSummary.Credentials,
		"programmatic_audit_events", programmaticSummary.AuditEvents,
	)
	return nil
}

func (i *GitHubIntegration) syncProgrammaticAccess(ctx context.Context, q *gen.Queries, report func(registry.Event), runID int64) (githubProgrammaticSyncSummary, error) {
	summary := githubProgrammaticSyncSummary{}

	report(registry.Event{Source: "github", Stage: "list-programmatic-assets", Current: 0, Total: 1, Message: "listing repositories for deploy-key governance"})
	repositories, err := i.client.ListOrgRepos(ctx, i.org)
	if err != nil {
		wrapped := fmt.Errorf("github repository listing failed: %w", err)
		report(registry.Event{Source: "github", Stage: "list-programmatic-assets", Message: wrapped.Error(), Err: err})
		return summary, &programmaticSyncError{kind: registry.SyncErrorKindAPI, err: wrapped}
	} else {
		report(registry.Event{
			Source:  "github",
			Stage:   "list-programmatic-assets",
			Current: 1,
			Total:   1,
			Message: fmt.Sprintf("found %d repositories", len(repositories)),
		})
	}

	credentialRows := make([]registry.CredentialArtifactRow, 0)
	if len(repositories) > 0 {
		report(registry.Event{Source: "github", Stage: "list-deploy-keys", Current: 0, Total: int64(len(repositories)), Message: fmt.Sprintf("listing deploy keys for %d repositories", len(repositories))})
		for idx, repo := range repositories {
			repoName := strings.TrimSpace(repo.Name)
			if repoName == "" {
				repoName = strings.TrimSpace(strings.TrimPrefix(repo.FullName, i.org+"/"))
			}
			if repoName == "" {
				report(registry.Event{Source: "github", Stage: "list-deploy-keys", Current: int64(idx + 1), Total: int64(len(repositories)), Message: fmt.Sprintf("skipping repository %q (missing name)", repo.FullName)})
				continue
			}

			keys, err := i.client.ListRepoDeployKeys(ctx, i.org, repoName)
			if err != nil {
				wrapped := fmt.Errorf("github deploy key lookup failed for %s: %w", repoName, err)
				report(registry.Event{Source: "github", Stage: "list-deploy-keys", Message: wrapped.Error(), Err: err})
				return summary, &programmaticSyncError{kind: registry.SyncErrorKindAPI, err: wrapped}
			}
			credentialRows = append(credentialRows, buildGitHubDeployKeyCredentialRows(i.org, repo, keys)...)
			report(registry.Event{Source: "github", Stage: "list-deploy-keys", Current: int64(idx + 1), Total: int64(len(repositories)), Message: fmt.Sprintf("deploy keys %d/%d", idx+1, len(repositories))})
		}
	}

	report(registry.Event{Source: "github", Stage: "list-pat-governance", Current: 0, Total: 2, Message: "listing fine-grained PAT requests"})
	patRequests, err := i.client.ListOrgPersonalAccessTokenRequests(ctx, i.org)
	if err != nil {
		return summary, failProgrammaticDataset(report, "list-pat-governance", "pat request", err)
	}
	credentialRows = append(credentialRows, buildGitHubPATRequestCredentialRows(i.org, patRequests)...)
	report(registry.Event{Source: "github", Stage: "list-pat-governance", Current: 1, Total: 2, Message: fmt.Sprintf("found %d pat requests", len(patRequests))})

	report(registry.Event{Source: "github", Stage: "list-pat-governance", Current: 1, Total: 2, Message: "listing approved fine-grained PATs"})
	pats, err := i.client.ListOrgPersonalAccessTokens(ctx, i.org)
	if err != nil {
		return summary, failProgrammaticDataset(report, "list-pat-governance", "pat token", err)
	}
	credentialRows = append(credentialRows, buildGitHubPATCredentialRows(i.org, pats)...)
	report(registry.Event{Source: "github", Stage: "list-pat-governance", Current: 2, Total: 2, Message: fmt.Sprintf("found %d fine-grained pats", len(pats))})

	report(registry.Event{Source: "github", Stage: "list-installations", Current: 0, Total: 1, Message: "listing GitHub app installations"})
	installations, err := i.client.ListOrgInstallations(ctx, i.org)
	if err != nil {
		return summary, failProgrammaticDataset(report, "list-installations", "app installations", err)
	}
	report(registry.Event{Source: "github", Stage: "list-installations", Current: 1, Total: 1, Message: fmt.Sprintf("found %d installations", len(installations))})
	installationRows, ownerRows := buildGitHubInstallationRows(installations)

	report(registry.Event{Source: "github", Stage: "list-audit-events", Current: 0, Total: 1, Message: "listing org audit events"})
	auditEvents, err := i.client.ListOrgAuditLog(ctx, i.org)
	if err != nil {
		return summary, failProgrammaticDataset(report, "list-audit-events", "audit log", err)
	}
	report(registry.Event{Source: "github", Stage: "list-audit-events", Current: 1, Total: 1, Message: fmt.Sprintf("found %d audit events", len(auditEvents))})
	auditRows := buildGitHubAuditEventRows(i.org, auditEvents)

	report(registry.Event{Source: "github", Stage: "write-programmatic-assets", Current: 0, Total: int64(len(installationRows)), Message: fmt.Sprintf("writing %d programmatic app assets", len(installationRows))})
	if _, err := registry.WriteAppAssetRows(ctx, q, registry.WriteAppAssetRowsParams{
		SourceKind: "github",
		SourceName: i.org,
		RunID:      runID,
		BatchSize:  githubAppAssetBatchSize,
		Rows:       installationRows,
		OnBatch:    registry.BatchProgressCallback(report, "github", "write-programmatic-assets", "programmatic app assets"),
	}); err != nil {
		report(registry.Event{Source: "github", Stage: "write-programmatic-assets", Message: err.Error(), Err: err})
		return summary, &programmaticSyncError{kind: registry.SyncErrorKindDB, err: fmt.Errorf("github app installation upsert failed: %w", err)}
	}
	summary.AppAssets = len(installationRows)

	report(registry.Event{Source: "github", Stage: "write-programmatic-owners", Current: 0, Total: int64(len(ownerRows)), Message: fmt.Sprintf("writing %d programmatic app owners", len(ownerRows))})
	if _, err := registry.WriteAppAssetOwnerRows(ctx, q, registry.WriteAppAssetOwnerRowsParams{
		SourceKind: "github",
		SourceName: i.org,
		RunID:      runID,
		BatchSize:  githubOwnerBatchSize,
		Rows:       ownerRows,
		OnBatch:    registry.BatchProgressCallback(report, "github", "write-programmatic-owners", "programmatic owners"),
	}); err != nil {
		report(registry.Event{Source: "github", Stage: "write-programmatic-owners", Message: err.Error(), Err: err})
		return summary, &programmaticSyncError{kind: registry.SyncErrorKindDB, err: fmt.Errorf("github app installation owner upsert failed: %w", err)}
	}
	summary.Owners = len(ownerRows)

	report(registry.Event{Source: "github", Stage: "write-programmatic-credentials", Current: 0, Total: int64(len(credentialRows)), Message: fmt.Sprintf("writing %d programmatic credentials", len(credentialRows))})
	if _, err := registry.WriteCredentialArtifactRows(ctx, q, registry.WriteCredentialArtifactRowsParams{
		SourceKind: "github",
		SourceName: i.org,
		RunID:      runID,
		BatchSize:  githubCredentialBatchSize,
		Rows:       credentialRows,
		OnBatch:    registry.BatchProgressCallback(report, "github", "write-programmatic-credentials", "programmatic credentials"),
	}); err != nil {
		report(registry.Event{Source: "github", Stage: "write-programmatic-credentials", Message: err.Error(), Err: err})
		return summary, &programmaticSyncError{kind: registry.SyncErrorKindDB, err: fmt.Errorf("github credential metadata upsert failed: %w", err)}
	}
	summary.Credentials = len(credentialRows)

	report(registry.Event{Source: "github", Stage: "write-programmatic-audit-events", Current: 0, Total: int64(len(auditRows)), Message: fmt.Sprintf("writing %d programmatic credential audit events", len(auditRows))})
	if _, err := registry.WriteCredentialAuditEventRows(ctx, q, registry.WriteCredentialAuditEventRowsParams{
		SourceKind: "github",
		SourceName: i.org,
		BatchSize:  githubAuditEventBatchSize,
		Rows:       auditRows,
		OnBatch:    registry.BatchProgressCallback(report, "github", "write-programmatic-audit-events", "programmatic audit events"),
	}); err != nil {
		report(registry.Event{Source: "github", Stage: "write-programmatic-audit-events", Message: err.Error(), Err: err})
		return summary, &programmaticSyncError{kind: registry.SyncErrorKindDB, err: fmt.Errorf("github credential audit-event upsert failed: %w", err)}
	}
	summary.AuditEvents = len(auditRows)

	return summary, nil
}

func failProgrammaticDataset(report func(registry.Event), stage, datasetLabel string, err error) error {
	var wrapped error
	if errors.Is(err, ErrDatasetUnavailable) {
		wrapped = fmt.Errorf("github %s dataset unavailable; aborting sync to avoid expiring valid data: %w", datasetLabel, err)
	} else {
		wrapped = fmt.Errorf("github %s listing failed: %w", datasetLabel, err)
	}
	report(registry.Event{Source: "github", Stage: stage, Message: wrapped.Error(), Err: err})
	return &programmaticSyncError{kind: registry.SyncErrorKindAPI, err: wrapped}
}

func buildGitHubInstallationRows(installations []AppInstallation) ([]registry.AppAssetRow, []registry.AppAssetOwnerRow) {
	assetRows := make([]registry.AppAssetRow, 0, len(installations))
	ownerRows := make([]registry.AppAssetOwnerRow, 0, len(installations))

	for _, installation := range installations {
		externalID := strconv.FormatInt(installation.ID, 10)
		if installation.ID <= 0 {
			continue
		}

		displayName := strings.TrimSpace(installation.AppName)
		if displayName == "" {
			displayName = strings.TrimSpace(installation.AppSlug)
		}
		if displayName == "" {
			displayName = externalID
		}
		if login := strings.TrimSpace(installation.AccountLogin); login != "" {
			displayName = fmt.Sprintf("%s (%s)", displayName, login)
		}

		parentExternalID := strings.TrimSpace(installation.AppSlug)
		if parentExternalID == "" && installation.AppID > 0 {
			parentExternalID = strconv.FormatInt(installation.AppID, 10)
		}

		status := "active"
		if strings.TrimSpace(installation.SuspendedAtRaw) != "" {
			status = "suspended"
		}

		assetRows = append(assetRows, registry.AppAssetRow{
			AssetKind:        "github_app_installation",
			ExternalID:       externalID,
			ParentExternalID: parentExternalID,
			DisplayName:      displayName,
			Status:           status,
			CreatedAtSource:  registry.ParseRFC3339Timestamptz(installation.CreatedAtRaw),
			UpdatedAtSource:  registry.ParseRFC3339Timestamptz(installation.UpdatedAtRaw),
			RawJSON: registry.MarshalJSON(map[string]any{
				"id":                   installation.ID,
				"app_id":               installation.AppID,
				"app_slug":             strings.TrimSpace(installation.AppSlug),
				"app_name":             strings.TrimSpace(installation.AppName),
				"account_login":        strings.TrimSpace(installation.AccountLogin),
				"account_type":         strings.TrimSpace(installation.AccountType),
				"account_id":           installation.AccountID,
				"repository_selection": strings.TrimSpace(installation.RepositorySelection),
				"permissions":          installation.Permissions,
				"created_at":           strings.TrimSpace(installation.CreatedAtRaw),
				"updated_at":           strings.TrimSpace(installation.UpdatedAtRaw),
				"suspended_at":         strings.TrimSpace(installation.SuspendedAtRaw),
			}),
		})

		ownerExternalID := strings.TrimSpace(installation.AccountLogin)
		if ownerExternalID == "" && installation.AccountID > 0 {
			ownerExternalID = strconv.FormatInt(installation.AccountID, 10)
		}
		if ownerExternalID == "" {
			continue
		}
		ownerRows = append(ownerRows, registry.AppAssetOwnerRow{
			AssetKind:        "github_app_installation",
			AssetExternalID:  externalID,
			OwnerKind:        githubInstallationOwnerKind(installation.AccountType),
			OwnerExternalID:  ownerExternalID,
			OwnerDisplayName: ownerExternalID,
			OwnerEmail:       "",
			RawJSON: registry.MarshalJSON(map[string]any{
				"account_login": strings.TrimSpace(installation.AccountLogin),
				"account_type":  strings.TrimSpace(installation.AccountType),
				"account_id":    installation.AccountID,
			}),
		})
	}

	return assetRows, ownerRows
}

func githubInstallationOwnerKind(accountType string) string {
	switch strings.ToLower(strings.TrimSpace(accountType)) {
	case "user":
		return "github_user"
	case "organization":
		return "github_org"
	default:
		return "unknown"
	}
}

func buildGitHubDeployKeyCredentialRows(org string, repo Repository, keys []DeployKey) []registry.CredentialArtifactRow {
	rows := make([]registry.CredentialArtifactRow, 0, len(keys))
	repository := strings.TrimSpace(repo.FullName)
	if repository == "" {
		repoName := strings.TrimSpace(repo.Name)
		if repoName != "" {
			repository = strings.TrimSpace(org) + "/" + repoName
		}
	}
	if repository == "" {
		return rows
	}

	for _, key := range keys {
		externalID := ""
		if key.ID > 0 {
			externalID = strconv.FormatInt(key.ID, 10)
		}
		if externalID == "" {
			externalID = syntheticGitHubAuditID(
				"deploy_key",
				repository,
				strings.TrimSpace(key.Title),
				strings.TrimSpace(key.Key),
				strings.TrimSpace(key.CreatedAtRaw),
			)
		}

		displayName := strings.TrimSpace(key.Title)
		if displayName == "" {
			displayName = externalID
		}
		fingerprint := githubDeployKeyFingerprint(key.Key)
		if fingerprint == "" {
			fingerprint = externalID
		}

		createdBy := strings.TrimSpace(key.AddedBy)
		createdByKind := ""
		if createdBy != "" {
			createdByKind = "github_user"
		}

		rows = append(rows, registry.CredentialArtifactRow{
			AssetRefKind:       "repository",
			AssetRefExternalID: repository,
			CredentialKind:     "github_deploy_key",
			ExternalID:         externalID,
			DisplayName:        displayName,
			Fingerprint:        fingerprint,
			ScopeJSON: registry.MarshalJSON(map[string]any{
				"organization": repositoryOwner(repository),
				"repository":   repository,
				"read_only":    key.ReadOnly,
				"verified":     key.Verified,
			}),
			Status:               "active",
			CreatedAtSource:      registry.ParseRFC3339Timestamptz(key.CreatedAtRaw),
			LastUsedAtSource:     registry.ParseRFC3339Timestamptz(key.LastUsedAtRaw),
			CreatedByKind:        createdByKind,
			CreatedByExternalID:  createdBy,
			CreatedByDisplayName: createdBy,
			RawJSON: registry.MarshalJSON(map[string]any{
				"id":         key.ID,
				"title":      strings.TrimSpace(key.Title),
				"read_only":  key.ReadOnly,
				"verified":   key.Verified,
				"added_by":   strings.TrimSpace(key.AddedBy),
				"created_at": strings.TrimSpace(key.CreatedAtRaw),
				"last_used":  strings.TrimSpace(key.LastUsedAtRaw),
			}),
		})
	}

	return rows
}

func buildGitHubPATRequestCredentialRows(org string, requests []PersonalAccessTokenRequest) []registry.CredentialArtifactRow {
	rows := make([]registry.CredentialArtifactRow, 0, len(requests))
	organization := strings.TrimSpace(org)
	if organization == "" {
		return rows
	}

	for _, request := range requests {
		externalID := ""
		if request.ID > 0 {
			externalID = strconv.FormatInt(request.ID, 10)
		}
		if externalID == "" && request.TokenID > 0 {
			externalID = "token:" + strconv.FormatInt(request.TokenID, 10)
		}
		if externalID == "" {
			externalID = syntheticGitHubAuditID(
				"pat_request",
				organization,
				strings.TrimSpace(request.OwnerLogin),
				strings.TrimSpace(request.TokenName),
				strings.TrimSpace(request.CreatedAtRaw),
			)
		}

		displayName := strings.TrimSpace(request.TokenName)
		if displayName == "" {
			displayName = externalID
		}

		createdByKind, createdByExternalID, createdByDisplayName := githubActorIdentity(request.OwnerLogin, request.OwnerID)
		approvedByKind, approvedByExternalID, approvedByDisplayName := githubActorIdentity(request.ReviewerLogin, request.ReviewerID)
		fingerprint := externalID
		if request.TokenID > 0 {
			fingerprint = strconv.FormatInt(request.TokenID, 10)
		}

		rawJSON := request.RawJSON
		if len(rawJSON) == 0 {
			rawJSON = registry.MarshalJSON(map[string]any{
				"id":                   request.ID,
				"token_id":             request.TokenID,
				"token_name":           strings.TrimSpace(request.TokenName),
				"status":               strings.TrimSpace(request.Status),
				"owner_login":          strings.TrimSpace(request.OwnerLogin),
				"owner_id":             request.OwnerID,
				"repository_selection": strings.TrimSpace(request.RepositorySelection),
				"permissions":          request.Permissions,
				"created_at":           strings.TrimSpace(request.CreatedAtRaw),
				"updated_at":           strings.TrimSpace(request.UpdatedAtRaw),
				"last_used_at":         strings.TrimSpace(request.LastUsedAtRaw),
				"expires_at":           strings.TrimSpace(request.ExpiresAtRaw),
				"reviewer_login":       strings.TrimSpace(request.ReviewerLogin),
				"reviewer_id":          request.ReviewerID,
				"reviewed_at":          strings.TrimSpace(request.ReviewedAtRaw),
			})
		}

		rows = append(rows, registry.CredentialArtifactRow{
			AssetRefKind:       "organization",
			AssetRefExternalID: organization,
			CredentialKind:     "github_pat_request",
			ExternalID:         externalID,
			DisplayName:        displayName,
			Fingerprint:        fingerprint,
			ScopeJSON: registry.MarshalJSON(map[string]any{
				"organization":         organization,
				"repository_selection": strings.TrimSpace(request.RepositorySelection),
				"permissions":          request.Permissions,
				"request_id":           request.ID,
				"token_id":             request.TokenID,
			}),
			Status:                normalizeGitHubPATRequestStatus(request.Status),
			CreatedAtSource:       registry.ParseRFC3339Timestamptz(request.CreatedAtRaw),
			ExpiresAtSource:       registry.ParseRFC3339Timestamptz(request.ExpiresAtRaw),
			LastUsedAtSource:      registry.ParseRFC3339Timestamptz(request.LastUsedAtRaw),
			CreatedByKind:         createdByKind,
			CreatedByExternalID:   createdByExternalID,
			CreatedByDisplayName:  createdByDisplayName,
			ApprovedByKind:        approvedByKind,
			ApprovedByExternalID:  approvedByExternalID,
			ApprovedByDisplayName: approvedByDisplayName,
			RawJSON:               rawJSON,
		})
	}

	return rows
}

func buildGitHubPATCredentialRows(org string, pats []PersonalAccessToken) []registry.CredentialArtifactRow {
	rows := make([]registry.CredentialArtifactRow, 0, len(pats))
	organization := strings.TrimSpace(org)
	if organization == "" {
		return rows
	}

	for _, pat := range pats {
		externalID := ""
		if pat.ID > 0 {
			externalID = strconv.FormatInt(pat.ID, 10)
		}
		if externalID == "" {
			externalID = syntheticGitHubAuditID(
				"pat",
				organization,
				strings.TrimSpace(pat.OwnerLogin),
				strings.TrimSpace(pat.Name),
				strings.TrimSpace(pat.CreatedAtRaw),
			)
		}

		displayName := strings.TrimSpace(pat.Name)
		if displayName == "" {
			displayName = externalID
		}

		createdByKind, createdByExternalID, createdByDisplayName := githubActorIdentity(pat.OwnerLogin, pat.OwnerID)
		approvedByKind, approvedByExternalID, approvedByDisplayName := githubActorIdentity(pat.ReviewerLogin, pat.ReviewerID)

		rawJSON := pat.RawJSON
		if len(rawJSON) == 0 {
			rawJSON = registry.MarshalJSON(map[string]any{
				"id":                   pat.ID,
				"name":                 strings.TrimSpace(pat.Name),
				"status":               strings.TrimSpace(pat.Status),
				"owner_login":          strings.TrimSpace(pat.OwnerLogin),
				"owner_id":             pat.OwnerID,
				"repository_selection": strings.TrimSpace(pat.RepositorySelection),
				"permissions":          pat.Permissions,
				"created_at":           strings.TrimSpace(pat.CreatedAtRaw),
				"updated_at":           strings.TrimSpace(pat.UpdatedAtRaw),
				"last_used_at":         strings.TrimSpace(pat.LastUsedAtRaw),
				"expires_at":           strings.TrimSpace(pat.ExpiresAtRaw),
				"expired":              pat.Expired,
				"revoked":              pat.Revoked,
				"reviewer_login":       strings.TrimSpace(pat.ReviewerLogin),
				"reviewer_id":          pat.ReviewerID,
				"reviewed_at":          strings.TrimSpace(pat.ReviewedAtRaw),
			})
		}

		rows = append(rows, registry.CredentialArtifactRow{
			AssetRefKind:       "organization",
			AssetRefExternalID: organization,
			CredentialKind:     "github_pat_fine_grained",
			ExternalID:         externalID,
			DisplayName:        displayName,
			Fingerprint:        externalID,
			ScopeJSON: registry.MarshalJSON(map[string]any{
				"organization":         organization,
				"repository_selection": strings.TrimSpace(pat.RepositorySelection),
				"permissions":          pat.Permissions,
			}),
			Status:                normalizeGitHubPATStatus(pat),
			CreatedAtSource:       registry.ParseRFC3339Timestamptz(pat.CreatedAtRaw),
			ExpiresAtSource:       registry.ParseRFC3339Timestamptz(pat.ExpiresAtRaw),
			LastUsedAtSource:      registry.ParseRFC3339Timestamptz(pat.LastUsedAtRaw),
			CreatedByKind:         createdByKind,
			CreatedByExternalID:   createdByExternalID,
			CreatedByDisplayName:  createdByDisplayName,
			ApprovedByKind:        approvedByKind,
			ApprovedByExternalID:  approvedByExternalID,
			ApprovedByDisplayName: approvedByDisplayName,
			RawJSON:               rawJSON,
		})
	}

	return rows
}

func githubActorIdentity(login string, id int64) (string, string, string) {
	login = strings.TrimSpace(login)
	if login != "" {
		return "github_user", login, login
	}
	if id > 0 {
		actor := strconv.FormatInt(id, 10)
		return "github_user", actor, actor
	}
	return "", "", ""
}

func normalizeGitHubPATRequestStatus(raw string) string {
	status := strings.ToLower(strings.TrimSpace(raw))
	switch status {
	case "":
		return "pending_approval"
	case "pending", "pending_review", "pending_approval", "requested":
		return "pending_approval"
	case "approved", "granted", "active":
		return "approved"
	case "denied", "rejected":
		return "rejected"
	case "cancelled", "canceled":
		return "cancelled"
	case "revoked":
		return "revoked"
	case "expired":
		return "expired"
	default:
		return status
	}
}

type githubExternalIdentity struct {
	nameID       string
	scimUserName string
	scimEmail    string
	userEmail    string
}

func resolveGitHubMemberEmail(
	login string,
	scimEnabled bool,
	externalByLogin map[string]githubExternalIdentity,
	scimByLogin map[string]SCIMUser,
	scimByUserName map[string]SCIMUser,
) string {
	loginKey := strings.ToLower(strings.TrimSpace(login))
	if loginKey == "" {
		return ""
	}

	identity := externalByLogin[loginKey]
	nameID := strings.TrimSpace(identity.nameID)
	scimUserName := strings.TrimSpace(identity.scimUserName)
	scimEmail := strings.TrimSpace(identity.scimEmail)
	userEmail := strings.TrimSpace(identity.userEmail)

	if scimEnabled {
		if u, ok := scimByLogin[loginKey]; ok {
			if email := strings.TrimSpace(u.PreferredEmail()); email != "" {
				return email
			}
		}
		if u, ok := scimByUserName[loginKey]; ok {
			if email := strings.TrimSpace(u.PreferredEmail()); email != "" {
				return email
			}
		}
		if scimUserName != "" {
			if u, ok := scimByUserName[strings.ToLower(scimUserName)]; ok {
				if email := strings.TrimSpace(u.PreferredEmail()); email != "" {
					return email
				}
			}
		}
		if nameID != "" {
			if u, ok := scimByUserName[strings.ToLower(nameID)]; ok {
				if email := strings.TrimSpace(u.PreferredEmail()); email != "" {
					return email
				}
			}
		}
	}

	if scimUserName != "" && strings.Contains(scimUserName, "@") {
		return scimUserName
	}
	if scimEmail != "" && strings.Contains(scimEmail, "@") {
		return scimEmail
	}
	if userEmail != "" && strings.Contains(userEmail, "@") {
		return userEmail
	}
	if nameID != "" && strings.Contains(nameID, "@") {
		return nameID
	}
	return ""
}

func normalizeGitHubPATStatus(pat PersonalAccessToken) string {
	status := strings.ToLower(strings.TrimSpace(pat.Status))
	switch status {
	case "pending", "pending_review", "pending_approval", "requested":
		return "pending_approval"
	case "denied", "rejected":
		return "rejected"
	case "cancelled", "canceled":
		return "cancelled"
	case "revoked", "inactive":
		return "revoked"
	case "expired":
		return "expired"
	}

	if pat.Revoked {
		return "revoked"
	}
	if pat.Expired {
		return "expired"
	}
	expiresAt := registry.ParseRFC3339Timestamptz(pat.ExpiresAtRaw)
	if expiresAt.Valid && expiresAt.Time.Before(time.Now()) {
		return "expired"
	}
	return "active"
}

func githubDeployKeyFingerprint(publicKey string) string {
	fields := strings.Fields(strings.TrimSpace(publicKey))
	if len(fields) >= 2 {
		return fields[1]
	}
	if len(fields) == 1 {
		return fields[0]
	}
	return ""
}

func repositoryOwner(fullName string) string {
	fullName = strings.TrimSpace(fullName)
	if fullName == "" {
		return ""
	}
	parts := strings.SplitN(fullName, "/", 2)
	return strings.TrimSpace(parts[0])
}

func buildGitHubAuditEventRows(org string, events []AuditLogEvent) []registry.CredentialAuditEventRow {
	rows := make([]registry.CredentialAuditEventRow, 0, len(events))

	for _, event := range events {
		eventTime := registry.ParseRFC3339Timestamptz(event.CreatedAtRaw)
		if !eventTime.Valid {
			continue
		}

		eventType := strings.TrimSpace(event.Action)
		if eventType == "" {
			eventType = "github_audit_event"
		}

		actor := strings.TrimSpace(event.Actor)
		if actor == "" {
			actor = strings.TrimSpace(event.User)
		}
		actorKind := "unknown"
		if actor != "" {
			actorKind = "github_user"
		}

		targetExternalID := strings.TrimSpace(event.Repository)
		if targetExternalID == "" {
			targetExternalID = strings.TrimSpace(event.Repo)
		}
		targetKind := "organization"
		if targetExternalID == "" {
			targetExternalID = strings.TrimSpace(org)
		} else {
			targetKind = "repository"
		}

		credentialKind := githubCredentialKindFromAuditAction(event.Action)
		credentialExternalID := cmp.Or(
			strings.TrimSpace(event.DeployKeyID),
			strings.TrimSpace(event.KeyID),
			strings.TrimSpace(event.TokenID),
			strings.TrimSpace(event.PersonalTokenID),
			strings.TrimSpace(event.PATRequestID),
			strings.TrimSpace(event.RequestID),
		)
		if credentialKind == "" && credentialExternalID == "" {
			continue
		}

		eventExternalID := cmp.Or(strings.TrimSpace(event.DocumentID), strings.TrimSpace(event.ID))
		if eventExternalID == "" {
			eventExternalID = syntheticGitHubAuditID(
				"audit_event",
				eventType,
				strings.TrimSpace(event.CreatedAtRaw),
				actor,
				targetExternalID,
				credentialKind,
				credentialExternalID,
			)
		}

		rawJSON := event.RawJSON
		if len(rawJSON) == 0 {
			rawJSON = registry.MarshalJSON(map[string]any{
				"action":      strings.TrimSpace(event.Action),
				"actor":       strings.TrimSpace(event.Actor),
				"user":        strings.TrimSpace(event.User),
				"created_at":  strings.TrimSpace(event.CreatedAtRaw),
				"repository":  strings.TrimSpace(event.Repository),
				"repo":        strings.TrimSpace(event.Repo),
				"request_id":  strings.TrimSpace(event.RequestID),
				"pat_request": strings.TrimSpace(event.PATRequestID),
				"pat_id":      strings.TrimSpace(event.PersonalTokenID),
				"key_id":      strings.TrimSpace(event.KeyID),
				"deploy_key":  strings.TrimSpace(event.DeployKeyID),
				"token_id":    strings.TrimSpace(event.TokenID),
				"fingerprint": strings.TrimSpace(event.Fingerprint),
			})
		}

		rows = append(rows, registry.CredentialAuditEventRow{
			EventExternalID:      eventExternalID,
			EventType:            eventType,
			EventTime:            eventTime,
			ActorKind:            actorKind,
			ActorExternalID:      actor,
			ActorDisplayName:     actor,
			TargetKind:           targetKind,
			TargetExternalID:     targetExternalID,
			TargetDisplayName:    targetExternalID,
			CredentialKind:       credentialKind,
			CredentialExternalID: credentialExternalID,
			RawJSON:              rawJSON,
		})
	}

	return rows
}

func githubCredentialKindFromAuditAction(action string) string {
	action = strings.ToLower(strings.TrimSpace(action))
	switch {
	case strings.Contains(action, "deploy_key"), strings.Contains(action, "public_key"), strings.Contains(action, "repository_key"):
		return "github_deploy_key"
	case strings.Contains(action, "pat_request"), strings.Contains(action, "personal_access_token_request"):
		return "github_pat_request"
	case strings.Contains(action, "personal_access_token"), strings.Contains(action, "fine_grained_pat"):
		return "github_pat_fine_grained"
	case strings.Contains(action, "oauth_authorization"), strings.Contains(action, "oauth_app"):
		return "github_oauth_app_token"
	default:
		return ""
	}
}

func syntheticGitHubAuditID(prefix string, parts ...string) string {
	h := fnv.New64a()
	_, _ = h.Write([]byte(strings.TrimSpace(prefix)))
	for _, part := range parts {
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(strings.TrimSpace(part)))
	}
	return fmt.Sprintf("github:%s:%x", strings.TrimSpace(prefix), h.Sum64())
}
