// Package handlers contains HTTP handler logic split by domain.
package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/a-h/templ"
	"github.com/alexedwards/scs/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
	"github.com/labstack/echo/v5/middleware"
	"github.com/open-sspm/open-sspm/internal/config"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/evaluator"
	"github.com/open-sspm/open-sspm/internal/http/authn"
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
	"github.com/open-sspm/open-sspm/internal/http/views"
)

const (
	// ContextKeyRequestID stores the request id (X-Request-ID) for logging and client error references.
	ContextKeyRequestID = "request_id"
	// ContextKeyBrowserRequest marks routes served by the browser application.
	ContextKeyBrowserRequest = "browser_request"
	// ContextKeyAuthCookieSecure stores whether browser cookies must set Secure.
	ContextKeyAuthCookieSecure = "auth_cookie_secure"

	// InternalErrorCode is a stable error code safe to return to clients.
	InternalErrorCode = "INTERNAL_ERROR"
	// HeaderErrorPage marks full-document error responses that boosted HTMX
	// navigation may safely swap into the page root.
	HeaderErrorPage = "X-Open-SSPM-Error-Page"
)

// SyncRunner is the interface for triggering manual syncs.
type SyncRunner interface {
	RunOnce(context.Context) error
}

type rulesetsNavCache struct {
	mu        sync.RWMutex
	items     []viewmodels.FindingsRulesetItem
	expiresAt time.Time
}

func (c *rulesetsNavCache) get(ttl time.Duration, fetch func() ([]viewmodels.FindingsRulesetItem, error)) ([]viewmodels.FindingsRulesetItem, error) {
	if ttl <= 0 {
		return fetch()
	}
	now := time.Now()
	c.mu.RLock()
	if now.Before(c.expiresAt) {
		out := append([]viewmodels.FindingsRulesetItem(nil), c.items...)
		c.mu.RUnlock()
		return out, nil
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	now = time.Now()
	if now.Before(c.expiresAt) {
		return append([]viewmodels.FindingsRulesetItem(nil), c.items...), nil
	}
	items, err := fetch()
	if err != nil {
		return nil, err
	}
	c.items = append([]viewmodels.FindingsRulesetItem(nil), items...)
	c.expiresAt = now.Add(ttl)
	return append([]viewmodels.FindingsRulesetItem(nil), c.items...), nil
}

// Handlers groups all HTTP handlers and shared dependencies.
type Handlers struct {
	Cfg              config.Config
	Q                *gen.Queries
	Pool             *pgxpool.Pool
	Sessions         *scs.SessionManager
	Syncer           SyncRunner
	Registry         *registry.ConnectorRegistry
	PolicyRegistry   *evaluator.Registry
	AsyncAnalytics   bool
	RulesetsCacheTTL time.Duration

	oktaAppStatusesCache oktaAppStatusesCache
	rulesetsCache        rulesetsNavCache
	nhiAnalyticsMu       sync.Mutex
	nhiAnalyticsCh       chan gen.InsertNonHumanAccessEventParams
	nhiAnalyticsCancel   context.CancelFunc
	nhiAnalyticsClosed   bool
	nhiAnalyticsWG       sync.WaitGroup
}

// Close drains and stops any background handler goroutines (such as async
// non-human identity analytics) until queued work completes or ctx expires.
// Safe to call multiple times.
func (h *Handlers) Close(ctx context.Context) {
	if h == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	h.nhiAnalyticsMu.Lock()
	ch := h.nhiAnalyticsCh
	cancel := h.nhiAnalyticsCancel
	if !h.nhiAnalyticsClosed {
		h.nhiAnalyticsClosed = true
		if ch != nil {
			close(ch)
		}
	}
	h.nhiAnalyticsMu.Unlock()

	if ch == nil {
		if cancel != nil {
			cancel()
		}
		return
	}

	if ctx.Err() != nil && cancel != nil {
		cancel()
	}

	done := make(chan struct{})
	go func() {
		h.nhiAnalyticsWG.Wait()
		close(done)
	}()

	select {
	case <-done:
		if cancel != nil {
			cancel()
		}
	case <-ctx.Done():
		if cancel != nil {
			cancel()
		}
		<-done
	}
}

func (h *Handlers) connectorConfigStore() *configstore.Store {
	return configstore.NewStore(h.Pool, h.Q, h.Cfg.ConnectorSecretKey)
}

// PartialLayoutData constructs lightweight layout metadata without querying
// navigation rulesets or connector sidebar badges. Use it for HTMX fragment
// swaps that do not render the outer page shell.
func (h *Handlers) PartialLayoutData(c *echo.Context, title string) viewmodels.LayoutData {
	principal, ok := authn.PrincipalFromContext(c)
	csrfToken, _ := c.Get(middleware.DefaultCSRFConfig.ContextKey).(string)
	activePath := ""
	if c != nil && c.Request() != nil && c.Request().URL != nil {
		activePath = c.Request().URL.Path
	}
	return viewmodels.LayoutData{
		Title:      title,
		CSRFToken:  csrfToken,
		UserEmail:  principal.Email,
		UserRole:   principal.Role,
		IsAdmin:    ok && principal.IsAdmin(),
		ActivePath: activePath,
	}
}

func (h *Handlers) listFindingsRulesetNavItems(ctx context.Context) ([]viewmodels.FindingsRulesetItem, error) {
	return h.rulesetsCache.get(h.RulesetsCacheTTL, func() ([]viewmodels.FindingsRulesetItem, error) {
		rulesets, err := h.Q.ListRulesets(ctx)
		if err != nil {
			return nil, err
		}
		findingsRulesets := make([]viewmodels.FindingsRulesetItem, 0, len(rulesets))
		for _, ruleset := range rulesets {
			rulesetKey := strings.TrimSpace(ruleset.Key)
			if rulesetKey == "" {
				continue
			}
			rulesetName := strings.TrimSpace(ruleset.Name)
			if rulesetName == "" {
				rulesetName = rulesetKey
			}
			findingsRulesets = append(findingsRulesets, viewmodels.FindingsRulesetItem{
				Key:           rulesetKey,
				Name:          rulesetName,
				ConnectorKind: strings.TrimSpace(ruleset.ConnectorKind.String),
				Status:        strings.TrimSpace(ruleset.Status),
				Href:          "/findings/rulesets/" + rulesetKey,
			})
		}
		return findingsRulesets, nil
	})
}

// LayoutData builds the common layout data for page rendering.
func (h *Handlers) LayoutData(ctx context.Context, c *echo.Context, title string) (viewmodels.LayoutData, connectorStateView, error) {
	stateView, err := h.LoadConnectorStateView(ctx)
	if err != nil {
		return viewmodels.LayoutData{}, stateView, err
	}
	principal, ok := authn.PrincipalFromContext(c)
	csrfToken, _ := c.Get(middleware.DefaultCSRFConfig.ContextKey).(string)
	google := stateView.GoogleWorkspace()
	github := stateView.GitHub()
	datadog := stateView.Datadog()
	aws := stateView.AWSIdentityCenter()
	entra := stateView.Entra()
	findingsRulesets, err := h.listFindingsRulesetNavItems(ctx)
	if err != nil {
		return viewmodels.LayoutData{}, stateView, err
	}

	layout := viewmodels.LayoutData{
		Title:                       title,
		CSRFToken:                   csrfToken,
		UserEmail:                   principal.Email,
		UserRole:                    principal.Role,
		IsAdmin:                     ok && principal.IsAdmin(),
		FindingsRulesets:            findingsRulesets,
		GoogleWorkspaceCustomerID:   google.Config().CustomerID,
		GoogleWorkspaceEnabled:      google.Enabled(),
		GoogleWorkspaceConfigured:   google.Configured(),
		GitHubOrg:                   github.Config().Org,
		GitHubEnabled:               github.Enabled(),
		GitHubConfigured:            github.Configured(),
		DatadogSite:                 datadog.Config().Site,
		DatadogEnabled:              datadog.Enabled(),
		DatadogConfigured:           datadog.Configured(),
		AWSIdentityCenterName:       aws.SourceName(),
		AWSIdentityCenterEnabled:    aws.Enabled(),
		AWSIdentityCenterConfigured: aws.Configured(),
		EntraTenantID:               entra.Config().TenantID,
		EntraEnabled:                entra.Enabled(),
		EntraConfigured:             entra.Configured(),
		Toast:                       popFlashToast(c),
		ActivePath:                  c.Request().URL.Path,
		CommandSearch:               commandSearchShellData(""),
	}
	return layout, stateView, nil
}

// inventoryLayout keeps source warnings in sync with the results, including
// filtered fragments that skip navigation data. Never pass raw errors to views.
func (h *Handlers) inventoryLayout(ctx context.Context, c *echo.Context, title string, partial bool, kinds ...string) (viewmodels.LayoutData, connectorStateView, error) {
	var layout viewmodels.LayoutData
	var stateView connectorStateView
	var err error
	if partial {
		stateView, err = h.LoadConnectorStateView(ctx)
		layout = h.PartialLayoutData(c, title)
	} else {
		layout, stateView, err = h.LayoutData(ctx, c, title)
	}
	if err != nil {
		return layout, stateView, err
	}
	layout.UnreadableConnectors = stateView.unreadableNames(kinds...)
	return layout, stateView, nil
}

// RenderComponent renders a templ component as the response.
func (h *Handlers) RenderComponent(c *echo.Context, component templ.Component) error {
	c.Response().Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := component.Render(c.Request().Context(), c.Response()); err != nil {
		if IsClientCanceled(c, err) {
			return nil
		}
		return h.RenderError(c, err)
	}
	return nil
}

// RenderComponentStatus renders a templ component with an explicit HTTP status.
func (h *Handlers) RenderComponentStatus(c *echo.Context, status int, component templ.Component) error {
	c.Response().Header().Set("Content-Type", "text/html; charset=utf-8")
	c.Response().WriteHeader(status)
	if err := component.Render(c.Request().Context(), c.Response()); err != nil {
		if IsClientCanceled(c, err) {
			return nil
		}
		return h.RenderError(c, err)
	}
	return nil
}

// RenderError returns a styled error document for browser page navigation and
// a plain response for fragments, data endpoints, and non-browser clients.
func (h *Handlers) RenderError(c *echo.Context, err error) error {
	if IsClientCanceled(c, err) || responseCommitted(c) {
		return nil
	}

	requestID := h.logHTTPError(c, err)
	if shouldRenderPageError(c) {
		return h.renderInternalErrorPage(c, requestID)
	}
	return renderPlainError(c, requestID)
}

// RenderRawError always returns the sanitized plain-text error contract. Use
// it for downloads and other non-page resources exposed through browser routes.
func (h *Handlers) RenderRawError(c *echo.Context, err error) error {
	if IsClientCanceled(c, err) || responseCommitted(c) {
		return nil
	}
	return renderPlainError(c, h.logHTTPError(c, err))
}

func (h *Handlers) renderInternalErrorPage(c *echo.Context, requestID string) error {
	var body bytes.Buffer
	back, label := recoveryList(c.Request())
	if err := views.InternalErrorPage(requestID, back, label, c.Request().Method == http.MethodGet).Render(c.Request().Context(), &body); err != nil {
		if IsClientCanceled(c, err) {
			return nil
		}
		return renderPlainError(c, requestID)
	}

	addVary(c, echo.HeaderAccept, "HX-Request", "HX-Boosted")
	c.Response().Header().Set(HeaderErrorPage, "1")
	c.Response().Header().Set(echo.HeaderContentType, echo.MIMETextHTMLCharsetUTF8)
	c.Response().WriteHeader(http.StatusInternalServerError)
	_, err := c.Response().Write(body.Bytes())
	return err
}

func renderPlainError(c *echo.Context, requestID string) error {
	msg := "Internal server error."
	if requestID != "" {
		msg = fmt.Sprintf("%s Reference: %s.", msg, requestID)
	}
	msg = fmt.Sprintf("%s Code: %s.", msg, InternalErrorCode)
	c.Response().Header().Set(echo.HeaderContentType, echo.MIMETextPlainCharsetUTF8)
	return c.String(http.StatusInternalServerError, msg)
}

func shouldRenderPageError(c *echo.Context) bool {
	if c == nil || c.Request() == nil {
		return false
	}
	isBrowser, _ := c.Get(ContextKeyBrowserRequest).(bool)
	if !isBrowser {
		return false
	}
	if isHX(c) {
		return isHXBoosted(c)
	}
	return strings.Contains(c.Request().Header.Get(echo.HeaderAccept), echo.MIMETextHTML)
}

func sanitizeLogString(s string) string {
	// Keep explicit \r/\n ReplaceAll calls so CodeQL recognizes this helper as a
	// go/log-injection sanitizer even though the control-character map below also
	// removes them.
	s = strings.ReplaceAll(s, "\r", "")
	s = strings.ReplaceAll(s, "\n", "")
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || r == '\u2028' || r == '\u2029' {
			return -1
		}
		return r
	}, s)
}

func (h *Handlers) logHTTPError(c *echo.Context, err error) string {
	requestID, _ := c.Get(ContextKeyRequestID).(string)
	path := ""
	if req := c.Request(); req != nil && req.URL != nil {
		path = sanitizeLogString(req.URL.Path)
	}
	method := ""
	if req := c.Request(); req != nil {
		method = sanitizeLogString(req.Method)
	}
	var errAttr any
	if err != nil {
		errAttr = sanitizeLogString(err.Error())
	}
	c.Logger().Error("http error",
		"request_id", sanitizeLogString(requestID),
		"method", method,
		"path", path,
		"ip", sanitizeLogString(c.RealIP()),
		"error", errAttr,
	)
	return requestID
}

// IsClientCanceled reports whether a request failure came from client disconnect or timeout.
func IsClientCanceled(c *echo.Context, err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if c == nil || c.Request() == nil {
		return false
	}
	ctx := c.Request().Context()
	return ctx != nil && ctx.Err() != nil
}

func responseCommitted(c *echo.Context) bool {
	if c == nil {
		return false
	}
	resp, _ := echo.UnwrapResponse(c.Response())
	return resp != nil && resp.Committed
}

// RenderNotFound returns a 404 response.
func RenderNotFound(c *echo.Context) error {
	c.Response().Header().Set(echo.HeaderContentType, echo.MIMETextPlainCharsetUTF8)
	return c.String(http.StatusNotFound, "404 page not found")
}

// RenderPageNotFound renders a full page for normal and boosted GET
// navigation while preserving the no-swap plain response for targeted HTMX
// requests and non-GET actions.
func (h *Handlers) RenderPageNotFound(c *echo.Context) error {
	if c == nil {
		return errors.New("render page not found: nil context")
	}
	if c.Request() == nil {
		return RenderNotFound(c)
	}
	if isHX(c) {
		if !isHXBoosted(c) {
			return RenderNotFound(c)
		}
	} else if c.Request().Method != http.MethodGet {
		return RenderNotFound(c)
	}
	return h.RenderNotFoundPage(c)
}

// RenderNotFoundPage returns a 404 with the full HTML layout when the caller is
// a logged-in user reaching the app through a browser. Falls back to the plain
// text RenderNotFound for non-HTML clients and when layout data is unavailable.
func (h *Handlers) RenderNotFoundPage(c *echo.Context) error {
	if c == nil {
		return errors.New("render not found page: nil context")
	}
	if c.Request() == nil || (!isHXBoosted(c) && !wantsHTML(c)) {
		return RenderNotFound(c)
	}
	layout, _, err := h.LayoutData(c.Request().Context(), c, "Not found")
	if err != nil {
		return RenderNotFound(c)
	}
	return h.renderNotFoundPage(c, layout)
}

func (h *Handlers) renderNotFoundPage(c *echo.Context, layout viewmodels.LayoutData) error {
	var body bytes.Buffer
	back, label := recoveryList(c.Request())
	if err := views.NotFoundPage(layout, back, label).Render(c.Request().Context(), &body); err != nil {
		if IsClientCanceled(c, err) {
			return nil
		}
		return h.RenderError(c, err)
	}

	addVary(c, echo.HeaderAccept, "HX-Request", "HX-Boosted")
	c.Response().Header().Set(HeaderErrorPage, "1")
	c.Response().Header().Set(echo.HeaderContentType, echo.MIMETextHTMLCharsetUTF8)
	c.Response().WriteHeader(http.StatusNotFound)
	_, err := c.Response().Write(body.Bytes())
	return err
}

func wantsHTML(c *echo.Context) bool {
	accept := c.Request().Header.Get(echo.HeaderAccept)
	if accept == "" {
		// Browsers always send Accept; absent header is likely a tool — keep
		// the plain-text body.
		return false
	}
	return strings.Contains(accept, "text/html") || strings.Contains(accept, "*/*")
}

// NormalizeConnectorKind normalizes connector kind strings.
func NormalizeConnectorKind(kind string) string {
	kind = strings.ToLower(strings.TrimSpace(kind))
	switch kind {
	case "aws":
		return configstore.KindAWSIdentityCenter
	default:
		return kind
	}
}

// ConnectorDisplayName returns the human-readable name for a connector kind.
func ConnectorDisplayName(kind string) string {
	switch NormalizeConnectorKind(kind) {
	case configstore.KindOkta:
		return "Okta"
	case configstore.KindGoogleWorkspace:
		return "Google Workspace"
	case configstore.KindGitHub:
		return "GitHub"
	case configstore.KindDatadog:
		return "Datadog"
	case configstore.KindAWSIdentityCenter:
		return "AWS Identity Center"
	case configstore.KindEntra:
		return "Microsoft Entra ID"
	case configstore.KindVault:
		return "Vault"
	default:
		return ""
	}
}

// IsKnownConnectorKind checks if the kind is a recognized connector.
func IsKnownConnectorKind(kind string) bool {
	switch NormalizeConnectorKind(kind) {
	case configstore.KindOkta, configstore.KindGoogleWorkspace, configstore.KindGitHub, configstore.KindDatadog, configstore.KindAWSIdentityCenter, configstore.KindEntra, configstore.KindVault:
		return true
	default:
		return false
	}
}

// IntegratedAppHref returns the navigation href for an integrated app.
func IntegratedAppHref(integrationKind string) string {
	switch NormalizeConnectorKind(integrationKind) {
	case configstore.KindGitHub:
		return "/accounts/github"
	case configstore.KindDatadog:
		return "/accounts/datadog"
	case configstore.KindAWSIdentityCenter:
		return "/accounts/aws"
	case configstore.KindEntra:
		return "/accounts/entra"
	case configstore.KindGoogleWorkspace:
		return "/accounts/google-workspace"
	default:
		return ""
	}
}

// ParseBoolForm parses a form value as a boolean.
func ParseBoolForm(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// SummarizeProfileAttributes extracts non-sensitive scalar attributes from a profile JSON.
func SummarizeProfileAttributes(profileJSON []byte) []viewmodels.ProfileAttributeBadge {
	if len(profileJSON) == 0 {
		return nil
	}
	var profile map[string]any
	if err := json.Unmarshal(profileJSON, &profile); err != nil {
		return nil
	}
	if len(profile) == 0 {
		return nil
	}
	keys := make([]string, 0, len(profile))
	for key, value := range profile {
		if key == "" {
			continue
		}
		if isSensitiveProfileKey(key) {
			continue
		}
		if !isScalarProfileValue(value) {
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if len(keys) > 5 {
		keys = keys[:5]
	}
	badges := make([]viewmodels.ProfileAttributeBadge, 0, len(keys))
	for _, key := range keys {
		value := profile[key]
		text := fmt.Sprintf("%s: %s", key, truncateProfileValue(fmt.Sprint(value), 80))
		badges = append(badges, viewmodels.ProfileAttributeBadge{Text: text})
	}
	return badges
}

func isScalarProfileValue(value any) bool {
	switch value.(type) {
	case string, bool, float64, float32, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, json.Number:
		return true
	default:
		return false
	}
}

func isSensitiveProfileKey(key string) bool {
	lower := strings.ToLower(key)
	sensitive := []string{
		"token",
		"secret",
		"password",
		"passphrase",
		"private",
		"clientsecret",
		"refresh",
		"bearer",
		"credential",
		"accesskey",
	}
	for _, fragment := range sensitive {
		if strings.Contains(lower, fragment) {
			return true
		}
	}
	return false
}

func truncateProfileValue(value string, max int) string {
	if max <= 0 {
		return ""
	}
	runes := []rune(value)
	if len(runes) <= max {
		return value
	}
	return string(runes[:max]) + "..."
}

// DedupeStrings removes duplicate consecutive strings from a sorted slice.
func DedupeStrings(sorted []string) []string {
	if len(sorted) == 0 {
		return nil
	}
	out := make([]string, 0, len(sorted))
	for _, s := range sorted {
		if len(out) > 0 && out[len(out)-1] == s {
			continue
		}
		out = append(out, s)
	}
	return out
}
