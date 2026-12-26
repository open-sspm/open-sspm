package datadog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"time"

	datadogsdk "github.com/DataDog/datadog-api-client-go/v2/api/datadog"
	datadogv2 "github.com/DataDog/datadog-api-client-go/v2/api/datadogV2"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
)

const (
	datadogPageSize    = 100
	datadogHTTPTimeout = 120 * time.Second
	datadogMaxRetries  = 3
)

type datadogAdapter interface {
	ListAccounts(context.Context) ([]Account, error)
	ListRoles(context.Context) ([]Role, error)
	ListRoleMembers(context.Context, string) ([]string, error)
	ListAuditEvents(context.Context, time.Time) ([]AuditEvent, error)
}

type Account struct {
	ExternalID     string
	Email          string
	DisplayName    string
	Status         string
	AccountKind    string
	EntityCategory string
	LastLoginAt    *time.Time
	RawJSON        []byte
}

type Role struct {
	ID      string
	Name    string
	RawJSON []byte
}

type AuditEvent struct {
	ID         string
	Timestamp  time.Time
	Action     string
	Message    string
	Service    string
	ActorID    string
	ActorEmail string
	ActorName  string
	TargetID   string
	TargetName string
	Attributes map[string]any
	RawJSON    []byte
}

type sdkAdapter struct {
	client *datadogsdk.APIClient
	site   string
	apiKey string
	appKey string
}

func newSDKAdapter(cfg configstore.DatadogConfig) (*sdkAdapter, error) {
	cfg = cfg.Normalized()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	sdkCfg := datadogsdk.NewConfiguration()
	sdkCfg.HTTPClient = &http.Client{Timeout: datadogHTTPTimeout}
	sdkCfg.UserAgent = "open-sspm"
	sdkCfg.RetryConfiguration.EnableRetry = true
	sdkCfg.RetryConfiguration.MaxRetries = datadogMaxRetries
	sdkCfg.RetryConfiguration.HTTPRetryTimeout = datadogHTTPTimeout

	return &sdkAdapter{
		client: datadogsdk.NewAPIClient(sdkCfg),
		site:   cfg.Site,
		apiKey: cfg.APIKey,
		appKey: cfg.AppKey,
	}, nil
}

func (a *sdkAdapter) ListAccounts(ctx context.Context) ([]Account, error) {
	api := datadogv2.NewUsersApi(a.client)
	out := make([]Account, 0)

	for page := int64(0); ; page++ {
		params := *datadogv2.NewListUsersOptionalParameters().
			WithPageSize(datadogPageSize).
			WithPageNumber(page)
		resp, httpResp, err := api.ListUsers(a.requestContext(ctx), params)
		if err != nil {
			return nil, formatDatadogAPIError("list datadog accounts", httpResp, err)
		}

		for _, item := range resp.Data {
			account, err := mapDatadogAccount(item)
			if err != nil {
				return nil, err
			}
			if strings.TrimSpace(account.ExternalID) == "" {
				continue
			}
			out = append(out, account)
		}

		if len(resp.Data) < datadogPageSize {
			break
		}
	}

	return out, nil
}

func (a *sdkAdapter) ListRoles(ctx context.Context) ([]Role, error) {
	api := datadogv2.NewRolesApi(a.client)
	out := make([]Role, 0)

	for page := int64(0); ; page++ {
		params := *datadogv2.NewListRolesOptionalParameters().
			WithPageSize(datadogPageSize).
			WithPageNumber(page)
		resp, httpResp, err := api.ListRoles(a.requestContext(ctx), params)
		if err != nil {
			return nil, formatDatadogAPIError("list datadog roles", httpResp, err)
		}
		if len(resp.Data) == 0 {
			break
		}
		for _, item := range resp.Data {
			role, err := mapDatadogRole(item)
			if err != nil {
				return nil, err
			}
			if strings.TrimSpace(role.ID) == "" {
				continue
			}
			out = append(out, role)
		}
		if int64(len(resp.Data)) < datadogPageSize {
			break
		}
	}

	return out, nil
}

func (a *sdkAdapter) ListRoleMembers(ctx context.Context, roleID string) ([]string, error) {
	roleID = strings.TrimSpace(roleID)
	if roleID == "" {
		return nil, errors.New("datadog role id is required")
	}

	api := datadogv2.NewRolesApi(a.client)
	out := make([]string, 0)

	for page := int64(0); ; page++ {
		params := *datadogv2.NewListRoleUsersOptionalParameters().
			WithPageSize(datadogPageSize).
			WithPageNumber(page)
		resp, httpResp, err := api.ListRoleUsers(a.requestContext(ctx), roleID, params)
		if err != nil {
			return nil, formatDatadogAPIError("list datadog role members", httpResp, err)
		}
		if len(resp.Data) == 0 {
			break
		}
		for _, item := range resp.Data {
			// RolesApi.ListRoleUsers returns User objects whose documented schema includes
			// service_account, so canonical external IDs rely on that flag being present.
			externalID := datadogAccountExternalID(strings.TrimSpace(item.GetId()), datadogUserIsServiceAccount(item))
			if externalID == "" {
				continue
			}
			out = append(out, externalID)
		}
		if int64(len(resp.Data)) < datadogPageSize {
			break
		}
	}

	return out, nil
}

func (a *sdkAdapter) ListAuditEvents(ctx context.Context, since time.Time) ([]AuditEvent, error) {
	if since.IsZero() {
		since = time.Now().Add(-15 * time.Minute)
	}
	body := datadogv2.AuditLogsSearchEventsRequest{
		Filter: &datadogv2.AuditLogsQueryFilter{
			From: new(since.UTC().Format(time.RFC3339)),
			To:   new("now"),
		},
		Options: &datadogv2.AuditLogsQueryOptions{
			TimeOffset: datadogsdk.PtrInt64(0),
			Timezone:   new("GMT"),
		},
		Page: &datadogv2.AuditLogsQueryPageOptions{
			Limit: datadogsdk.PtrInt32(datadogPageSize),
		},
		Sort: datadogv2.AUDITLOGSSORT_TIMESTAMP_ASCENDING.Ptr(),
	}
	api := datadogv2.NewAuditApi(a.client)
	params := *datadogv2.NewSearchAuditLogsOptionalParameters().WithBody(body)
	results, cancel := api.SearchAuditLogsWithPagination(a.requestContext(ctx), params)
	defer cancel()

	out := make([]AuditEvent, 0)
	for result := range results {
		if result.Error != nil {
			return nil, formatDatadogAPIError("search datadog audit logs", nil, result.Error)
		}
		event, err := mapDatadogAuditEvent(result.Item)
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(event.ID) == "" {
			continue
		}
		out = append(out, event)
	}
	return out, nil
}

func (a *sdkAdapter) requestContext(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = context.WithValue(ctx, datadogsdk.ContextAPIKeys, map[string]datadogsdk.APIKey{
		"apiKeyAuth": {Key: a.apiKey},
		"appKeyAuth": {Key: a.appKey},
	})
	// Server index 2 uses the SDK's unrestricted {site} template while the site
	// variable below still controls the actual Datadog endpoint selection.
	ctx = context.WithValue(ctx, datadogsdk.ContextServerIndex, 2)
	ctx = context.WithValue(ctx, datadogsdk.ContextServerVariables, map[string]string{"site": a.site})
	return ctx
}

func formatDatadogAPIError(prefix string, resp *http.Response, err error) error {
	if err == nil {
		return nil
	}

	var apiErr datadogsdk.GenericOpenAPIError
	if !errors.As(err, &apiErr) {
		return fmt.Errorf("%s: %w", prefix, err)
	}

	status := strings.TrimSpace(apiErr.Error())
	message := datadogAPIErrorMessage(apiErr.Body())
	details := datadogAPIErrorDetails(resp)

	switch {
	case status != "" && message != "" && details != "":
		return fmt.Errorf("%s: %s: %s (%s)", prefix, status, message, details)
	case status != "" && message != "":
		return fmt.Errorf("%s: %s: %s", prefix, status, message)
	case status != "" && details != "":
		return fmt.Errorf("%s: %s (%s)", prefix, status, details)
	case status != "":
		return fmt.Errorf("%s: %s", prefix, status)
	case message != "" && details != "":
		return fmt.Errorf("%s: %s (%s)", prefix, message, details)
	case message != "":
		return fmt.Errorf("%s: %s", prefix, message)
	case details != "":
		return fmt.Errorf("%s (%s)", prefix, details)
	default:
		return fmt.Errorf("%s: %w", prefix, err)
	}
}

func datadogAPIErrorMessage(body []byte) string {
	var payload struct {
		Errors  []string `json:"errors"`
		Error   string   `json:"error"`
		Message string   `json:"message"`
	}
	if err := json.Unmarshal(body, &payload); err == nil {
		for _, raw := range payload.Errors {
			if msg := strings.TrimSpace(raw); msg != "" {
				return msg
			}
		}
		if msg := strings.TrimSpace(payload.Error); msg != "" {
			return msg
		}
		if msg := strings.TrimSpace(payload.Message); msg != "" {
			return msg
		}
	}

	message := strings.TrimSpace(string(body))
	if message == "" {
		return ""
	}
	if strings.HasPrefix(message, "<!DOCTYPE html") || strings.HasPrefix(message, "<html") {
		return ""
	}
	message = strings.Join(strings.Fields(message), " ")
	const maxLen = 300
	if len(message) > maxLen {
		message = message[:maxLen] + "..."
	}
	return message
}

func datadogAPIErrorDetails(resp *http.Response) string {
	if resp == nil {
		return ""
	}

	var parts []string
	if resp.Request != nil && resp.Request.URL != nil {
		if requestURL := safeURL(resp.Request.URL); requestURL != "" {
			parts = append(parts, "url="+requestURL)
		}
	}
	if requestID := headerAny(resp.Header, "x-request-id", "x-datadog-trace-id"); requestID != "" {
		parts = append(parts, "request_id="+requestID)
	}
	if rateRemaining := strings.TrimSpace(resp.Header.Get("x-ratelimit-remaining")); rateRemaining != "" {
		parts = append(parts, "rate_remaining="+rateRemaining)
	}
	if rateLimit := strings.TrimSpace(resp.Header.Get("x-ratelimit-limit")); rateLimit != "" {
		parts = append(parts, "rate_limit="+rateLimit)
	}
	if rateReset := strings.TrimSpace(resp.Header.Get("x-ratelimit-reset")); rateReset != "" {
		parts = append(parts, "rate_reset="+rateReset)
	}
	if retryAfter := strings.TrimSpace(resp.Header.Get("Retry-After")); retryAfter != "" {
		parts = append(parts, "retry_after="+retryAfter)
	}
	return strings.Join(parts, ", ")
}

func headerAny(h http.Header, keys ...string) string {
	for _, key := range keys {
		if value := strings.TrimSpace(h.Get(key)); value != "" {
			return value
		}
	}
	return ""
}

func safeURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	safe := *u
	safe.User = nil
	safe.Fragment = ""
	return safe.String()
}

func mapDatadogAccount(item datadogv2.User) (Account, error) {
	id := strings.TrimSpace(item.GetId())
	attrs, _ := item.GetAttributesOk()

	displayName := datadogUserDisplayName(id, attrs)
	email := datadogUserEmail(attrs)
	serviceAccount := datadogUserIsServiceAccount(item)
	status := datadogUserStatusValue(attrs)
	lastLoginAt := datadogUserLastLoginAt(attrs)

	if serviceAccount && email == "" {
		email = displayName
	}

	if serviceAccount {
		rawJSON, err := json.Marshal(struct {
			Name   string `json:"name"`
			Email  string `json:"email,omitempty"`
			Status string `json:"status,omitempty"`
		}{
			Name:   displayName,
			Email:  email,
			Status: status,
		})
		if err != nil {
			return Account{}, err
		}
		return Account{
			ExternalID:     datadogAccountExternalID(id, true),
			Email:          email,
			DisplayName:    displayName,
			Status:         status,
			AccountKind:    registry.AccountKindService,
			EntityCategory: registry.EntityCategoryServiceAccount,
			RawJSON:        rawJSON,
		}, nil
	}

	rawJSON, err := json.Marshal(struct {
		UserName    string     `json:"user_name"`
		Status      string     `json:"status"`
		LastLoginAt *time.Time `json:"last_login_at,omitempty"`
	}{
		UserName:    displayName,
		Status:      status,
		LastLoginAt: lastLoginAt,
	})
	if err != nil {
		return Account{}, err
	}

	return Account{
		ExternalID:     datadogAccountExternalID(id, false),
		Email:          email,
		DisplayName:    displayName,
		Status:         status,
		AccountKind:    datadogUserAccountKind(displayName),
		EntityCategory: registry.EntityCategoryUser,
		LastLoginAt:    lastLoginAt,
		RawJSON:        rawJSON,
	}, nil
}

func mapDatadogRole(item datadogv2.Role) (Role, error) {
	id := strings.TrimSpace(item.GetId())
	attrs, _ := item.GetAttributesOk()
	name := ""
	if attrs != nil {
		name = strings.TrimSpace(attrs.GetName())
	}
	if name == "" {
		name = id
	}

	rawJSON, err := json.Marshal(struct {
		Name string `json:"name"`
	}{
		Name: name,
	})
	if err != nil {
		return Role{}, err
	}

	return Role{
		ID:      id,
		Name:    name,
		RawJSON: rawJSON,
	}, nil
}

func mapDatadogAuditEvent(item datadogv2.AuditLogsEvent) (AuditEvent, error) {
	id := strings.TrimSpace(item.GetId())
	attrs, _ := item.GetAttributesOk()
	eventAttrs := map[string]any{}
	timestamp := time.Time{}
	message := ""
	service := ""
	if attrs != nil {
		maps.Copy(eventAttrs, attrs.GetAttributes())
		timestamp = attrs.GetTimestamp()
		message = strings.TrimSpace(attrs.GetMessage())
		service = strings.TrimSpace(attrs.GetService())
	}

	rawJSON, err := json.Marshal(item)
	if err != nil {
		return AuditEvent{}, err
	}
	action := firstDatadogAuditAttr(eventAttrs, "action", "operation", "audit.action", "evt.name")
	if action == "" {
		action = message
	}
	return AuditEvent{
		ID:         id,
		Timestamp:  timestamp,
		Action:     action,
		Message:    message,
		Service:    service,
		ActorID:    firstDatadogAuditAttr(eventAttrs, "usr.id", "user.id", "actor.id"),
		ActorEmail: firstDatadogAuditAttr(eventAttrs, "usr.email", "user.email", "actor.email"),
		ActorName:  firstDatadogAuditAttr(eventAttrs, "usr.name", "user.name", "actor.name"),
		TargetID:   firstDatadogAuditAttr(eventAttrs, "target.id", "resource.id", "asset.id"),
		TargetName: firstDatadogAuditAttr(eventAttrs, "target.name", "resource.name", "asset.name"),
		Attributes: eventAttrs,
		RawJSON:    rawJSON,
	}, nil
}

func firstDatadogAuditAttr(attrs map[string]any, keys ...string) string {
	for _, key := range keys {
		value, ok := lookupDatadogAuditAttr(attrs, key)
		if !ok {
			continue
		}
		switch typed := value.(type) {
		case string:
			if trimmed := strings.TrimSpace(typed); trimmed != "" {
				return trimmed
			}
		case fmt.Stringer:
			if trimmed := strings.TrimSpace(typed.String()); trimmed != "" {
				return trimmed
			}
		default:
			if typed != nil {
				if trimmed := strings.TrimSpace(fmt.Sprint(typed)); trimmed != "" {
					return trimmed
				}
			}
		}
	}
	return ""
}

func lookupDatadogAuditAttr(attrs map[string]any, path string) (any, bool) {
	if len(attrs) == 0 || path == "" {
		return nil, false
	}
	if value, ok := attrs[path]; ok {
		return value, true
	}
	if !strings.Contains(path, ".") {
		return nil, false
	}
	var current any = attrs
	for segment := range strings.SplitSeq(path, ".") {
		node, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		next, exists := node[segment]
		if !exists {
			return nil, false
		}
		current = next
	}
	return current, true
}

func datadogUserDisplayName(id string, attrs *datadogv2.UserAttributes) string {
	if attrs == nil {
		return strings.TrimSpace(id)
	}
	if handle := strings.TrimSpace(attrs.GetHandle()); handle != "" {
		return handle
	}
	if name := strings.TrimSpace(attrs.GetName()); name != "" {
		return name
	}
	if email := strings.TrimSpace(attrs.GetEmail()); email != "" {
		return email
	}
	return strings.TrimSpace(id)
}

func datadogUserEmail(attrs *datadogv2.UserAttributes) string {
	if attrs == nil {
		return ""
	}
	email := strings.TrimSpace(attrs.GetEmail())
	if email != "" {
		return email
	}
	return strings.TrimSpace(attrs.GetHandle())
}

func datadogUserIsServiceAccount(item datadogv2.User) bool {
	attrs, ok := item.GetAttributesOk()
	if !ok || attrs == nil {
		return false
	}
	serviceAccount, ok := attrs.GetServiceAccountOk()
	return ok && serviceAccount != nil && *serviceAccount
}

func datadogUserStatusValue(attrs *datadogv2.UserAttributes) string {
	if attrs == nil {
		return ""
	}
	if status := strings.TrimSpace(attrs.GetStatus()); status != "" {
		return status
	}
	disabled, ok := attrs.GetDisabledOk()
	if ok && disabled != nil {
		if *disabled {
			return "Inactive"
		}
		return "Active"
	}
	return ""
}

func datadogUserLastLoginAt(attrs *datadogv2.UserAttributes) *time.Time {
	if attrs == nil {
		return nil
	}
	return attrs.LastLoginTime.Get()
}
