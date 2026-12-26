package okta

import (
	"context"
	"errors"
	"net/url"
	"strings"

	sdk "github.com/okta/okta-sdk-golang/v9/okta"
	"github.com/open-sspm/open-sspm/internal/connectors/oktaapi"
)

func (c *Client) ListPolicies(ctx context.Context, policyType string) ([]oktaapi.Policy, error) {
	if c == nil {
		return nil, errors.New("okta client is nil")
	}
	policyType = strings.TrimSpace(policyType)
	if policyType == "" {
		return nil, errors.New("okta policy type is required")
	}

	policies, err := oktaapi.ListJSONPages[sdk.Policy](ctx, c.BaseURL, c.Token, "/api/v1/policies", url.Values{
		"type":   {policyType},
		"status": {"ACTIVE"},
	}, "")
	if err != nil {
		return nil, err
	}

	out := make([]oktaapi.Policy, 0, len(policies))
	for _, p := range policies {
		out = append(out, oktaapi.Policy{
			ID:       strings.TrimSpace(p.GetId()),
			Type:     strings.TrimSpace(p.Type),
			Name:     strings.TrimSpace(p.Name),
			Status:   strings.TrimSpace(p.GetStatus()),
			Priority: p.Priority,
			System:   p.System,
		})
	}
	return out, nil
}

func (c *Client) ListOktaSignOnPolicyRules(ctx context.Context, policyID string) ([]oktaapi.SignOnPolicyRule, error) {
	if c == nil {
		return nil, errors.New("okta client is nil")
	}
	policyID = strings.TrimSpace(policyID)
	if policyID == "" {
		return nil, errors.New("okta policy id is required")
	}

	rules, err := oktaapi.ListJSONPages[oktaListPolicyRule](
		ctx,
		c.BaseURL,
		c.Token,
		"/api/v1/policies/"+url.PathEscape(policyID)+"/rules",
		nil,
		"decode okta sign-on policy rules",
	)
	if err != nil {
		return nil, err
	}

	out := make([]oktaapi.SignOnPolicyRule, 0, len(rules))
	for _, rule := range rules {
		mapped := oktaapi.SignOnPolicyRule{
			ID:       strings.TrimSpace(rule.ID),
			Name:     strings.TrimSpace(rule.Name),
			Status:   strings.TrimSpace(rule.Status),
			Priority: rule.Priority,
			System:   rule.System,
		}

		if rule.Actions != nil && rule.Actions.Signon != nil && rule.Actions.Signon.Session != nil {
			mapped.Session = oktaapi.SignOnPolicyRuleSession{
				MaxSessionIdleMinutes:     rule.Actions.Signon.Session.MaxSessionIdleMinutes,
				MaxSessionLifetimeMinutes: rule.Actions.Signon.Session.MaxSessionLifetimeMinutes,
				UsePersistentCookie:       rule.Actions.Signon.Session.UsePersistentCookie,
			}
		}

		out = append(out, mapped)
	}
	return out, nil
}

func (c *Client) GetAdminConsoleSettings(ctx context.Context) (oktaapi.AdminConsoleSettings, error) {
	if err := c.ensureClient(); err != nil {
		return oktaapi.AdminConsoleSettings{}, err
	}

	settings, resp, err := c.api.OktaApplicationSettingsAPI.GetFirstPartyAppSettings(ctx, "admin-console").Execute()
	if err != nil {
		return oktaapi.AdminConsoleSettings{}, oktaAPIErrorFromSDK(err, resp)
	}
	if settings == nil {
		return oktaapi.AdminConsoleSettings{}, errors.New("okta admin console settings response is empty")
	}

	var idle *int32
	if v, ok := settings.GetSessionIdleTimeoutMinutesOk(); ok {
		idle = v
	}
	var lifetime *int32
	if v, ok := settings.GetSessionMaxLifetimeMinutesOk(); ok {
		lifetime = v
	}

	return oktaapi.AdminConsoleSettings{
		SessionIdleTimeoutMinutes: idle,
		SessionMaxLifetimeMinutes: lifetime,
	}, nil
}

type oktaListPolicyRule struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Status   string `json:"status"`
	Priority *int32 `json:"priority"`
	System   *bool  `json:"system"`
	Actions  *struct {
		Signon *struct {
			Session *struct {
				MaxSessionIdleMinutes     *int32 `json:"maxSessionIdleMinutes"`
				MaxSessionLifetimeMinutes *int32 `json:"maxSessionLifetimeMinutes"`
				UsePersistentCookie       *bool  `json:"usePersistentCookie"`
			} `json:"session"`
		} `json:"signon"`
	} `json:"actions"`
}

func oktaAPIErrorFromSDK(err error, resp *sdk.APIResponse) error {
	if err == nil {
		return nil
	}

	statusCode := 0
	status := ""
	if resp != nil && resp.Response != nil {
		statusCode = resp.Response.StatusCode
		status = resp.Response.Status
	}

	summary := ""
	if apiErr, ok := errors.AsType[*sdk.GenericOpenAPIError](err); ok {
		if model := apiErr.Model(); model != nil {
			switch v := model.(type) {
			case sdk.Error:
				summary = strings.TrimSpace(v.GetErrorSummary())
			case *sdk.Error:
				summary = strings.TrimSpace(v.GetErrorSummary())
			}
		}
		if summary == "" {
			summary = oktaapi.ErrorSummaryFromBody(apiErr.Body())
		}
	}

	if statusCode == 0 && status == "" {
		return err
	}
	if summary == "" {
		summary = strings.TrimSpace(err.Error())
	}
	return &oktaapi.APIError{StatusCode: statusCode, Status: status, Summary: summary}
}
