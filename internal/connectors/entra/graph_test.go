package entra

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	abstractions "github.com/microsoft/kiota-abstractions-go"
	absauth "github.com/microsoft/kiota-abstractions-go/authentication"
	msgraphsdkgo "github.com/microsoftgraph/msgraph-sdk-go"
)

func newGraphTestServer(t *testing.T, handler func(baseURL string, w http.ResponseWriter, r *http.Request)) (*Client, string) {
	t.Helper()

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer test-token" {
			t.Errorf("Authorization=%q want %q", got, "Bearer test-token")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		handler(srv.URL, w, r)
	}))
	t.Cleanup(srv.Close)

	adapter, err := newStaticTokenRequestAdapter(srv.URL+"/graph/v1.0", srv.Client())
	if err != nil {
		t.Fatalf("newStaticTokenRequestAdapter() error = %v", err)
	}
	client, err := newClientFromAdapter(adapter)
	if err != nil {
		t.Fatalf("newClientFromAdapter() error = %v", err)
	}
	return client, srv.URL
}

func newStaticTokenRequestAdapter(graphBaseURL string, httpClient *http.Client) (abstractions.RequestAdapter, error) {
	graphBaseURL = strings.TrimRight(strings.TrimSpace(graphBaseURL), "/")
	if graphBaseURL == "" {
		return nil, errors.New("entra graph base url is required")
	}
	parsed, err := url.Parse(graphBaseURL)
	if err != nil {
		return nil, err
	}
	validator, err := absauth.NewAllowedHostsValidatorErrorCheck([]string{parsed.Hostname()})
	if err != nil {
		return nil, err
	}
	authProvider := absauth.NewBaseBearerTokenAuthenticationProvider(&entraStaticAccessTokenProvider{
		token:     "test-token",
		validator: validator,
	})
	adapter, err := msgraphsdkgo.NewGraphRequestAdapterWithParseNodeFactoryAndSerializationWriterFactoryAndHttpClient(authProvider, nil, nil, httpClient)
	if err != nil {
		return nil, err
	}
	adapter.SetBaseUrl(graphBaseURL)
	return adapter, nil
}

func writeGraphJSON(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(body))
}

func TestDeltaUsersPagingRemovedAndResume(t *testing.T) {
	t.Parallel()

	var userRequests int
	var sawSelect, sawTop, sawResumeToken bool

	client, _ := newGraphTestServer(t, func(baseURL string, w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/graph/v1.0/users/delta") {
			http.NotFound(w, r)
			return
		}
		userRequests++
		if r.URL.Query().Get("$deltatoken") == "done" {
			sawResumeToken = true
			writeGraphJSON(w, `{"value":[{"id":"u3","displayName":"Three"}],"@odata.deltaLink":"`+baseURL+`/graph/v1.0/users/delta?$deltatoken=next"}`)
			return
		}
		if r.URL.Query().Get("page") == "2" {
			writeGraphJSON(w, `{"value":[{"id":"u2","displayName":"Two","mail":"two@example.com"}],"@odata.deltaLink":"`+baseURL+`/graph/v1.0/users/delta?$deltatoken=done"}`)
			return
		}
		sawSelect = strings.Contains(r.URL.Query().Get("$select"), "displayName")
		sawTop = r.URL.Query().Has("$top")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"value": []map[string]any{
				{"id": "u1", "displayName": "One", "mail": "one@example.com"},
				{"id": "u-deleted", "@removed": map[string]string{"reason": "deleted"}},
				{"id": "u-changed", "@removed": map[string]string{"reason": "changed"}},
			},
			"@odata.nextLink": baseURL + "/graph/v1.0/users/delta?page=2",
		})
	})

	result, err := client.DeltaUsers(context.Background(), "")
	if err != nil {
		t.Fatalf("DeltaUsers() error = %v", err)
	}
	if len(result.Items) != 2 || entityID(result.Items[0]) != "u1" || entityID(result.Items[1]) != "u2" {
		t.Fatalf("unexpected delta items: %+v", result.Items)
	}
	if len(result.RemovedIDs) != 2 || result.RemovedIDs[0] != "u-deleted" || result.RemovedIDs[1] != "u-changed" {
		t.Fatalf("RemovedIDs=%v want [u-deleted u-changed]", result.RemovedIDs)
	}
	if !strings.Contains(result.DeltaLink, "$deltatoken=done") || userRequests != 2 || !sawSelect || sawTop {
		t.Fatalf("deltaLink=%q requests=%d sawSelect=%v sawTop=%v", result.DeltaLink, userRequests, sawSelect, sawTop)
	}

	resumed, err := client.DeltaUsers(context.Background(), result.DeltaLink)
	if err != nil {
		t.Fatalf("DeltaUsers(resume) error = %v", err)
	}
	if !sawResumeToken || len(resumed.Items) != 1 || entityID(resumed.Items[0]) != "u3" {
		t.Fatalf("unexpected resume result sawResumeToken=%v items=%+v", sawResumeToken, resumed.Items)
	}
}

func TestDeltaUsersExpiredCursor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		status int
		body   string
	}{
		{"gone status", http.StatusGone, `{"error":{"code":"SyncStateNotFound","message":"syncState not found"}}`},
		{"odata error code", http.StatusBadRequest, `{"error":{"code":"syncStateNotFound","message":"delta token expired"}}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, baseURL := newGraphTestServer(t, func(_ string, w http.ResponseWriter, r *http.Request) {
				if !strings.HasPrefix(r.URL.Path, "/graph/v1.0/users/delta") {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.body))
			})

			_, err := client.DeltaUsers(context.Background(), baseURL+"/graph/v1.0/users/delta?$deltatoken=stale")
			if !errors.Is(err, ErrDeltaCursorExpired) {
				t.Fatalf("DeltaUsers() error = %v, want ErrDeltaCursorExpired", err)
			}
		})
	}
}

type testUserDeltaResponse struct {
	value     []User
	nextLink  *string
	deltaLink *string
}

func (r testUserDeltaResponse) GetValue() []User          { return r.value }
func (r testUserDeltaResponse) GetOdataNextLink() *string { return r.nextLink }
func (r testUserDeltaResponse) GetOdataDeltaLink() *string {
	return r.deltaLink
}

func TestCollectDeltaItemsStopsAfterPageLimit(t *testing.T) {
	t.Parallel()

	next := "https://graph.example.test/users/delta?page=2"
	calls := 0
	_, err := collectDeltaItemsWithPageLimit[User, testUserDeltaResponse](
		context.Background(),
		testUserDeltaResponse{nextLink: &next},
		func(context.Context, string) (testUserDeltaResponse, error) {
			calls++
			return testUserDeltaResponse{nextLink: &next}, nil
		},
		2,
	)
	if err == nil || !strings.Contains(err.Error(), "exceeded 2 pages") || calls != 1 {
		t.Fatalf("err=%v calls=%d, want page limit error after 1 fetch call", err, calls)
	}
}

func TestDeltaUsersReconcilesConflictingStatesAcrossPages(t *testing.T) {
	t.Parallel()

	client, _ := newGraphTestServer(t, func(baseURL string, w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/graph/v1.0/users/delta") {
			http.NotFound(w, r)
			return
		}
		if r.URL.Query().Get("page") == "2" {
			writeGraphJSON(w, `{
				"value": [
					{"id": "u-restored", "displayName": "Restored User"},
					{"id": "u-deleted-later", "@removed": {"reason": "deleted"}},
					{"id": "u-updated", "displayName": "Version Two"},
					{"id": "u-removed-twice", "@removed": {"reason": "deleted"}}
				],
				"@odata.deltaLink": "`+baseURL+`/graph/v1.0/users/delta?$deltatoken=final"
			}`)
			return
		}
		writeGraphJSON(w, `{
			"value": [
				{"id": "u-restored", "@removed": {"reason": "deleted"}},
				{"id": "u-deleted-later", "displayName": "Deleted Later"},
				{"id": "u-updated", "displayName": "Version One"},
				{"id": "u-removed-twice", "@removed": {"reason": "deleted"}}
			],
			"@odata.nextLink": "`+baseURL+`/graph/v1.0/users/delta?page=2"
		}`)
	})

	result, err := client.DeltaUsers(context.Background(), "")
	if err != nil {
		t.Fatalf("DeltaUsers() error = %v", err)
	}
	if len(result.Items) != 2 {
		t.Fatalf("len(Items) = %d, want 2: %+v", len(result.Items), result.Items)
	}
	itemsByID := make(map[string]string, len(result.Items))
	for _, item := range result.Items {
		itemsByID[entityID(item)] = stringValue(item.GetDisplayName())
	}
	if itemsByID["u-restored"] != "Restored User" {
		t.Fatalf("u-restored displayName = %q, want Restored User", itemsByID["u-restored"])
	}
	if itemsByID["u-updated"] != "Version Two" {
		t.Fatalf("u-updated displayName = %q, want Version Two", itemsByID["u-updated"])
	}
	if _, leaked := itemsByID["u-deleted-later"]; leaked {
		t.Fatalf("u-deleted-later leaked into Items despite page-2 @removed")
	}
	if len(result.RemovedIDs) != 2 || result.RemovedIDs[0] != "u-deleted-later" || result.RemovedIDs[1] != "u-removed-twice" {
		t.Fatalf("RemovedIDs = %v, want [u-deleted-later u-removed-twice]", result.RemovedIDs)
	}
}

func TestLookupUsersByIDsUsesGetByIDsAndIgnoresNonUsers(t *testing.T) {
	t.Parallel()

	var lookupRequests int
	var requestBody struct {
		IDs   []string `json:"ids"`
		Types []string `json:"types"`
	}

	client, _ := newGraphTestServer(t, func(_ string, w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/graph/v1.0/directoryObjects/getByIds") {
			http.NotFound(w, r)
			return
		}
		lookupRequests++
		if r.Method != http.MethodPost {
			t.Errorf("method=%s want POST", r.Method)
		}
		if err := json.NewDecoder(r.Body).Decode(&requestBody); err != nil {
			t.Errorf("Decode(requestBody) error = %v", err)
		}
		writeGraphJSON(w, `{"value":[{"@odata.type":"#microsoft.graph.user","id":"u1","displayName":"One","userPrincipalName":"one@example.com"},{"@odata.type":"#microsoft.graph.group","id":"g1","displayName":"Group One"},{"@odata.type":"#microsoft.graph.user","id":"u2","displayName":"Two"}]}`)
	})

	users, err := client.LookupUsersByIDs(context.Background(), []string{" u1 ", "", "u2", "u1"})
	if err != nil {
		t.Fatalf("LookupUsersByIDs() error = %v", err)
	}
	if len(users) != 2 || entityID(users[0]) != "u1" || stringValue(users[0].GetDisplayName()) != "One" ||
		entityID(users[1]) != "u2" || stringValue(users[1].GetDisplayName()) != "Two" || len(mustSerializeSDKModel(t, users[1])) == 0 {
		t.Fatalf("unexpected users: %+v", users)
	}
	if lookupRequests != 1 || len(requestBody.Types) != 1 || requestBody.Types[0] != "user" ||
		len(requestBody.IDs) != 2 || requestBody.IDs[0] != "u1" || requestBody.IDs[1] != "u2" {
		t.Fatalf("unexpected request: calls=%d body=%+v", lookupRequests, requestBody)
	}
}

func TestLookupUsersByIDsChunksLargeRequests(t *testing.T) {
	t.Parallel()

	var chunkSizes []int
	client, _ := newGraphTestServer(t, func(_ string, w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/graph/v1.0/directoryObjects/getByIds") {
			http.NotFound(w, r)
			return
		}
		var req struct {
			IDs []string `json:"ids"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("Decode(request body) error = %v", err)
		}
		chunkSizes = append(chunkSizes, len(req.IDs))
		users := make([]map[string]any, 0, len(req.IDs))
		for _, id := range req.IDs {
			users = append(users, map[string]any{"@odata.type": "#microsoft.graph.user", "id": id})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"value": users})
	})

	ids := make([]string, entraUserBatchSize+1)
	for i := range ids {
		ids[i] = "user-" + strconv.Itoa(i)
	}
	users, err := client.LookupUsersByIDs(context.Background(), ids)
	if err != nil {
		t.Fatalf("LookupUsersByIDs() error = %v", err)
	}
	if len(users) != len(ids) || len(chunkSizes) != 2 || chunkSizes[0] != entraUserBatchSize || chunkSizes[1] != 1 {
		t.Fatalf("len(users)=%d chunkSizes=%v want %d [%d 1]", len(users), chunkSizes, len(ids), entraUserBatchSize)
	}
}

func TestListApplicationsOwnersAndServicePrincipals(t *testing.T) {
	t.Parallel()

	const appRoleID = "77777777-7777-7777-7777-777777777777"
	const passwordKeyID = "88888888-8888-8888-8888-888888888888"
	const certificateKeyID = "99999999-9999-9999-9999-999999999999"

	var appReqs, spReqs, appOwnerReqs, spOwnerReqs int
	var sawVerifiedPublisherSelect bool

	client, _ := newGraphTestServer(t, func(baseURL string, w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/graph/v1.0/applications/") && strings.Contains(r.URL.Path, "/owners"):
			appOwnerReqs++
			writeGraphJSON(w, `{"value":[{"id":"owner-user-1","@odata.type":"#microsoft.graph.user","displayName":"Owner One","mail":"owner1@example.com","userPrincipalName":"owner1@example.com"}]}`)
		case strings.HasPrefix(r.URL.Path, "/graph/v1.0/applications"):
			appReqs++
			if r.URL.Query().Get("page") == "2" {
				writeGraphJSON(w, `{"value":[{"id":"app-2","appId":"client-app-2","displayName":"App Two","publisherDomain":"apps.contoso.com","verifiedPublisher":{"displayName":""},"createdDateTime":"2026-01-01T00:00:00Z","passwordCredentials":[],"keyCredentials":[]}]}`)
				return
			}
			next := baseURL + "/graph/v1.0/applications?page=2"
			writeGraphJSON(w, `{"value":[{"id":"app-1","appId":"client-app-1","displayName":"App One","publisherDomain":"one.example.com","verifiedPublisher":{"displayName":"Publisher One"},"createdDateTime":"2025-01-01T00:00:00Z","passwordCredentials":[{"keyId":"`+passwordKeyID+`","displayName":"Secret One","startDateTime":"2025-01-01T00:00:00Z","endDateTime":"2026-01-01T00:00:00Z"}],"keyCredentials":[{"keyId":"`+certificateKeyID+`","displayName":"Cert One","type":"AsymmetricX509Cert","usage":"Verify","startDateTime":"2025-01-01T00:00:00Z","endDateTime":"2027-01-01T00:00:00Z"}]}],"@odata.nextLink":"`+next+`"}`)
		case strings.HasPrefix(r.URL.Path, "/graph/v1.0/servicePrincipals/") && strings.Contains(r.URL.Path, "/owners"):
			spOwnerReqs++
			writeGraphJSON(w, `{"value":[{"id":"owner-sp-1","@odata.type":"#microsoft.graph.servicePrincipal","displayName":"SP Owner","appId":"owner-app-id"}]}`)
		case strings.HasPrefix(r.URL.Path, "/graph/v1.0/servicePrincipals"):
			spReqs++
			if strings.Contains(r.URL.Query().Get("$select"), "verifiedPublisher") {
				sawVerifiedPublisherSelect = true
			}
			writeGraphJSON(w, `{"value":[{"id":"sp-1","appId":"client-app-1","displayName":"Service Principal One","publisherName":"Publisher One","verifiedPublisher":{"displayName":"Publisher One"},"accountEnabled":true,"servicePrincipalType":"Application","createdDateTime":"2025-01-02T00:00:00Z","appRoles":[{"id":"`+appRoleID+`","displayName":"Reader","value":"Reader","isEnabled":true,"allowedMemberTypes":["User"]}],"passwordCredentials":[],"keyCredentials":[]}]}`)
		default:
			http.NotFound(w, r)
		}
	})

	apps, err := client.ListApplications(context.Background())
	if err != nil {
		t.Fatalf("ListApplications() error = %v", err)
	}
	if len(apps) != 2 || len(mustSerializeSDKModel(t, apps[0])) == 0 ||
		stringValue(apps[0].GetVerifiedPublisher().GetDisplayName()) != "Publisher One" ||
		stringValue(apps[1].GetPublisherDomain()) != "apps.contoso.com" {
		t.Fatalf("unexpected apps: %+v", apps)
	}

	sps, err := client.ListServicePrincipals(context.Background())
	if err != nil {
		t.Fatalf("ListServicePrincipals() error = %v", err)
	}
	if len(sps) != 1 || stringValue(sps[0].GetDisplayName()) != "Service Principal One" ||
		stringValue(sps[0].GetVerifiedPublisher().GetDisplayName()) != "Publisher One" ||
		len(sps[0].GetAppRoles()) != 1 || stringValue(sps[0].GetAppRoles()[0].GetDisplayName()) != "Reader" {
		t.Fatalf("unexpected service principals: %+v", sps)
	}

	appOwners, err := client.ListApplicationOwners(context.Background(), "app-1")
	if err != nil || len(appOwners) != 1 || stringValue(appOwners[0].GetOdataType()) == "" {
		t.Fatalf("ListApplicationOwners() err=%v owners=%+v", err, appOwners)
	}
	spOwners, err := client.ListServicePrincipalOwners(context.Background(), "sp-1")
	if err != nil || len(spOwners) != 1 {
		t.Fatalf("ListServicePrincipalOwners() err=%v owners=%+v", err, spOwners)
	}

	if appReqs != 2 || spReqs != 1 || !sawVerifiedPublisherSelect || appOwnerReqs != 1 || spOwnerReqs != 1 {
		t.Fatalf("requests app=%d sp=%d verifiedPub=%v appOwners=%d spOwners=%d", appReqs, spReqs, sawVerifiedPublisherSelect, appOwnerReqs, spOwnerReqs)
	}
}

func TestListDirectoryAudits(t *testing.T) {
	t.Parallel()

	var sawFilter, sawOrder, sawTop bool
	client, _ := newGraphTestServer(t, func(_ string, w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/graph/v1.0/auditLogs/directoryAudits") {
			http.NotFound(w, r)
			return
		}
		sawFilter = strings.Contains(r.URL.Query().Get("$filter"), "activityDateTime ge")
		sawOrder = r.URL.Query().Get("$orderby") == "activityDateTime desc"
		sawTop = r.URL.Query().Get("$top") == strconv.Itoa(int(directoryAuditsTop))
		writeGraphJSON(w, `{"value":[{"id":"event-1","category":"ApplicationManagement","result":"success","activityDisplayName":"Add application password credential","activityDateTime":"2026-02-01T10:00:00Z","initiatedBy":{"user":{"id":"user-1","displayName":"Alice","userPrincipalName":"alice@example.com"}},"targetResources":[{"id":"app-1","displayName":"App One","type":"Application"}]}]}`)
	})

	since := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	events, err := client.ListDirectoryAudits(context.Background(), &since)
	if err != nil {
		t.Fatalf("ListDirectoryAudits() error = %v", err)
	}
	if len(events) != 1 || stringValue(events[0].GetActivityDisplayName()) != "Add application password credential" ||
		len(mustSerializeSDKModel(t, events[0])) == 0 || !sawFilter || !sawOrder || !sawTop {
		t.Fatalf("unexpected audits result len=%d filter=%v order=%v top=%v", len(events), sawFilter, sawOrder, sawTop)
	}
}

func TestListSignIns(t *testing.T) {
	t.Parallel()

	var sawFilter, sawOrder, sawTop bool
	client, _ := newGraphTestServer(t, func(_ string, w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/graph/v1.0/auditLogs/signIns") {
			http.NotFound(w, r)
			return
		}
		sawFilter = strings.Contains(r.URL.Query().Get("$filter"), "createdDateTime ge")
		sawOrder = r.URL.Query().Get("$orderby") == "createdDateTime desc"
		sawTop = r.URL.Query().Get("$top") == strconv.Itoa(int(defaultPageSize))
		writeGraphJSON(w, `{"value":[{"id":"signin-1","createdDateTime":"2026-02-01T10:00:00Z","appId":"client-app-1","appDisplayName":"App One","resourceDisplayName":"Graph","userId":"user-1","userDisplayName":"Alice","userPrincipalName":"alice@example.com"}]}`)
	})

	since := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	signIns, err := client.ListSignIns(context.Background(), &since)
	if err != nil {
		t.Fatalf("ListSignIns() error = %v", err)
	}
	if len(signIns) != 1 || stringValue(signIns[0].GetAppDisplayName()) != "App One" || !sawFilter || !sawOrder || !sawTop {
		t.Fatalf("unexpected signIns result len=%d filter=%v order=%v top=%v", len(signIns), sawFilter, sawOrder, sawTop)
	}
}

func TestListOAuth2PermissionGrants(t *testing.T) {
	t.Parallel()

	var sawUnsupportedSelect bool
	var grantRequests int

	client, _ := newGraphTestServer(t, func(_ string, w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/graph/v1.0/oauth2PermissionGrants") {
			http.NotFound(w, r)
			return
		}
		grantRequests++
		if strings.Contains(r.URL.Query().Get("$select"), "createdDateTime") {
			sawUnsupportedSelect = true
			http.Error(w, "unsupported select field", http.StatusBadRequest)
			return
		}
		writeGraphJSON(w, `{"value":[{"id":"grant-1","clientId":"sp-1","consentType":"Principal","principalId":"user-1","resourceId":"api-1","scope":"User.Read Files.Read"}]}`)
	})

	grants, err := client.ListOAuth2PermissionGrants(context.Background())
	if err != nil {
		t.Fatalf("ListOAuth2PermissionGrants() error = %v", err)
	}
	if len(grants) != 1 || entityID(grants[0]) != "grant-1" || sawUnsupportedSelect || grantRequests != 1 {
		t.Fatalf("unexpected grants len=%d unsupportedSelect=%v requests=%d", len(grants), sawUnsupportedSelect, grantRequests)
	}
}

func TestListServicePrincipalAssignedToPaging(t *testing.T) {
	t.Parallel()

	const firstPrincipalID = "22222222-2222-2222-2222-222222222222"
	const secondPrincipalID = "33333333-3333-3333-3333-333333333333"
	const firstRoleID = "77777777-7777-7777-7777-777777777777"
	const secondRoleID = "88888888-8888-8888-8888-888888888888"
	const resourceID = "11111111-1111-1111-1111-111111111111"

	var assignmentRequests int
	client, _ := newGraphTestServer(t, func(baseURL string, w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/graph/v1.0/servicePrincipals/sp-1/appRoleAssignedTo") {
			http.NotFound(w, r)
			return
		}
		assignmentRequests++
		if r.URL.Query().Get("page") == "2" {
			writeGraphJSON(w, `{"value":[{"id":"assign-2","appRoleId":"`+secondRoleID+`","principalDisplayName":"Engineering","principalId":"`+secondPrincipalID+`","principalType":"Group","resourceDisplayName":"App One","resourceId":"`+resourceID+`"}]}`)
			return
		}
		next := baseURL + "/graph/v1.0/servicePrincipals/sp-1/appRoleAssignedTo?page=2"
		writeGraphJSON(w, `{"value":[{"id":"assign-1","appRoleId":"`+firstRoleID+`","principalDisplayName":"Alice","principalId":"`+firstPrincipalID+`","principalType":"User","resourceDisplayName":"App One","resourceId":"`+resourceID+`"}],"@odata.nextLink":"`+next+`"}`)
	})

	assignments, err := client.ListServicePrincipalAssignedTo(context.Background(), "sp-1")
	if err != nil {
		t.Fatalf("ListServicePrincipalAssignedTo() error = %v", err)
	}
	if len(assignments) != 2 || uuidValueString(assignments[0].GetPrincipalId()) != firstPrincipalID ||
		uuidValueString(assignments[1].GetPrincipalId()) != secondPrincipalID ||
		len(mustSerializeSDKModel(t, assignments[0])) == 0 || assignmentRequests != 2 {
		t.Fatalf("unexpected assignments len=%d requests=%d", len(assignments), assignmentRequests)
	}
}

func TestListGroupMembersTransitiveMembersAndDirectoryRoleAssignments(t *testing.T) {
	t.Parallel()

	var directReqs, transitiveReqs, roleReqs, assignmentReqs int
	client, _ := newGraphTestServer(t, func(baseURL string, w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/groups/group-1/members/"):
			directReqs++
			if r.URL.Query().Get("page") == "2" {
				writeGraphJSON(w, `{"value":[{"id":"user-2","displayName":"Bob","userPrincipalName":"bob@example.com"}]}`)
				return
			}
			next := baseURL + "/graph/v1.0/groups/group-1/members/graph.user?page=2"
			writeGraphJSON(w, `{"value":[{"id":"user-1","displayName":"Alice","mail":"alice@example.com","userPrincipalName":"alice@example.com"}],"@odata.nextLink":"`+next+`"}`)
		case strings.Contains(r.URL.Path, "/groups/group-1/transitiveMembers/"):
			transitiveReqs++
			if got := r.Header.Get("ConsistencyLevel"); got != "eventual" {
				t.Errorf("ConsistencyLevel=%q want eventual", got)
			}
			if r.URL.Query().Get("page") == "2" {
				writeGraphJSON(w, `{"value":[{"id":"user-2","displayName":"Bob","userPrincipalName":"bob@example.com"}]}`)
				return
			}
			if r.URL.Query().Get("$count") != "true" || r.URL.Query().Get("$top") != "999" {
				t.Errorf("unexpected query $count=%q $top=%q", r.URL.Query().Get("$count"), r.URL.Query().Get("$top"))
			}
			next := baseURL + "/graph/v1.0/groups/group-1/transitiveMembers/graph.user?page=2"
			writeGraphJSON(w, `{"value":[{"id":"user-1","displayName":"Alice","mail":"alice@example.com","userPrincipalName":"alice@example.com"}],"@odata.nextLink":"`+next+`"}`)
		case strings.HasPrefix(r.URL.Path, "/graph/v1.0/roleManagement/directory/roleDefinitions"):
			roleReqs++
			writeGraphJSON(w, `{"value":[{"id":"role-def-1","displayName":"Global Administrator","templateId":"tmpl-1","isBuiltIn":true},{"id":"role-def-2","displayName":"Scoped Custom Role","isBuiltIn":false}]}`)
		case strings.HasPrefix(r.URL.Path, "/graph/v1.0/roleManagement/directory/roleAssignments"):
			assignmentReqs++
			if r.URL.Query().Get("$expand") != "principal" {
				http.Error(w, "missing expand", http.StatusBadRequest)
				return
			}
			writeGraphJSON(w, `{"value":[{"id":"assign-1","principalId":"user-3","roleDefinitionId":"role-def-1","directoryScopeId":"/","principal":{"id":"user-3","displayName":"Carol","@odata.type":"#microsoft.graph.user"}},{"id":"assign-2","principalId":"group-1","roleDefinitionId":"role-def-2","directoryScopeId":"/administrativeUnits/au-1","principal":{"id":"group-1","displayName":"Privileged Ops","@odata.type":"#microsoft.graph.group"}}]}`)
		default:
			http.NotFound(w, r)
		}
	})

	direct, err := client.ListGroupUserMembers(context.Background(), "group-1")
	if err != nil || len(direct) != 2 || entityID(direct[0]) != "user-1" || entityID(direct[1]) != "user-2" {
		t.Fatalf("ListGroupUserMembers() err=%v members=%+v", err, direct)
	}
	transitive, err := client.ListGroupTransitiveUserMembers(context.Background(), "group-1")
	if err != nil || len(transitive) != 2 || entityID(transitive[0]) != "user-1" || entityID(transitive[1]) != "user-2" {
		t.Fatalf("ListGroupTransitiveUserMembers() err=%v members=%+v", err, transitive)
	}
	roles, err := client.ListDirectoryRoles(context.Background())
	if err != nil || len(roles) != 2 || entityID(roles[0]) != "role-def-1" || stringValue(roles[0].GetTemplateId()) != "tmpl-1" ||
		entityID(roles[1]) != "role-def-2" || stringValue(roles[1].GetTemplateId()) != "" {
		t.Fatalf("ListDirectoryRoles() err=%v roles=%+v", err, roles)
	}
	assignments, err := client.ListDirectoryRoleAssignments(context.Background())
	if err != nil || len(assignments) != 2 ||
		stringValue(assignments[0].GetPrincipalId()) != "user-3" || stringValue(assignments[0].GetPrincipal().GetOdataType()) != "#microsoft.graph.user" ||
		stringValue(assignments[1].GetPrincipalId()) != "group-1" || entraDirectoryObjectDisplayName(assignments[1].GetPrincipal()) != "Privileged Ops" {
		t.Fatalf("ListDirectoryRoleAssignments() err=%v assignments=%+v", err, assignments)
	}
	if directReqs != 2 || transitiveReqs != 2 || roleReqs != 1 || assignmentReqs != 1 {
		t.Fatalf("request counts direct=%d transitive=%d roles=%d assignments=%d", directReqs, transitiveReqs, roleReqs, assignmentReqs)
	}
}
