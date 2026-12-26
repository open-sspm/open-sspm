package okta

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strings"

	sdk "github.com/okta/okta-sdk-golang/v9/okta"
	"github.com/open-sspm/open-sspm/internal/connectors/oktaapi"
)

func (c *Client) ListAccessPolicyRules(ctx context.Context, policyID string) ([]oktaapi.AccessPolicyRule, error) {
	if c == nil {
		return nil, errors.New("okta client is nil")
	}
	policyID = strings.TrimSpace(policyID)
	if policyID == "" {
		return nil, errors.New("okta policy id is required")
	}

	rules, err := oktaapi.ListJSONPages[oktaListAccessPolicyRule](
		ctx,
		c.BaseURL,
		c.Token,
		"/api/v1/policies/"+url.PathEscape(policyID)+"/rules",
		nil,
		"decode okta access policy rules",
	)
	if err != nil {
		return nil, err
	}

	out := make([]oktaapi.AccessPolicyRule, 0, len(rules))
	for _, rule := range rules {
		mapped := oktaapi.AccessPolicyRule{
			ID:       strings.TrimSpace(rule.ID),
			Name:     strings.TrimSpace(rule.Name),
			Status:   strings.TrimSpace(rule.Status),
			Priority: rule.Priority,
			System:   rule.System,
		}

		if rule.Actions != nil && rule.Actions.AppSignOn != nil && len(rule.Actions.AppSignOn.VerificationMethod) > 0 {
			mapped.AppSignOnVerificationMethod = oktaParseAccessPolicyRuleVerificationMethod(rule.Actions.AppSignOn.VerificationMethod)
		}

		out = append(out, mapped)
	}
	return out, nil
}

func oktaParseAccessPolicyRuleVerificationMethod(raw json.RawMessage) oktaapi.AccessPolicyRuleVerificationMethod {
	var out oktaapi.AccessPolicyRuleVerificationMethod

	var base struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &base); err != nil {
		return out
	}
	out.Type = strings.TrimSpace(base.Type)

	switch out.Type {
	case "ASSURANCE":
		var m struct {
			FactorMode  string `json:"factorMode"`
			Constraints []struct {
				Possession *struct {
					PhishingResistant string `json:"phishingResistant"`
				} `json:"possession"`
			} `json:"constraints"`
		}
		if err := json.Unmarshal(raw, &m); err != nil {
			return out
		}
		out.FactorMode = strings.TrimSpace(m.FactorMode)
		for _, c := range m.Constraints {
			var constraint oktaapi.AccessPolicyConstraint
			if c.Possession != nil {
				constraint.Possession = &oktaapi.AccessPolicyConstraintPossession{
					PhishingResistant: strings.TrimSpace(c.Possession.PhishingResistant),
				}
			}
			out.Constraints = append(out.Constraints, constraint)
		}

	case "AUTH_METHOD_CHAIN":
		var m struct {
			Chains []rawOktaAuthMethodChain `json:"chains"`
		}
		if err := json.Unmarshal(raw, &m); err != nil {
			return out
		}
		out.Chains = parseOktaAuthMethodChains(m.Chains, 0)
	}

	return out
}

type rawOktaAuthMethodChain struct {
	AuthenticationMethods []struct {
		Key               string `json:"key"`
		Method            string `json:"method"`
		PhishingResistant string `json:"phishingResistant"`
		UserVerification  string `json:"userVerification"`
	} `json:"authenticationMethods"`
	Next []rawOktaAuthMethodChain `json:"next"`
}

const maxOktaAuthMethodChainDepth = 8

func parseOktaAuthMethodChains(rawChains []rawOktaAuthMethodChain, depth int) []oktaapi.AuthenticationMethodChain {
	if len(rawChains) == 0 || depth >= maxOktaAuthMethodChainDepth {
		return nil
	}
	out := make([]oktaapi.AuthenticationMethodChain, 0, len(rawChains))
	for _, c := range rawChains {
		chain := oktaapi.AuthenticationMethodChain{
			Next: parseOktaAuthMethodChains(c.Next, depth+1),
		}
		for _, am := range c.AuthenticationMethods {
			chain.AuthenticationMethods = append(chain.AuthenticationMethods, oktaapi.AuthenticationMethod{
				Key:               strings.TrimSpace(am.Key),
				Method:            strings.TrimSpace(am.Method),
				PhishingResistant: strings.TrimSpace(am.PhishingResistant),
				UserVerification:  strings.TrimSpace(am.UserVerification),
			})
		}
		out = append(out, chain)
	}
	return out
}

func (c *Client) ListPasswordPolicies(ctx context.Context) ([]oktaapi.PasswordPolicy, error) {
	if c == nil {
		return nil, errors.New("okta client is nil")
	}

	policies, err := oktaapi.ListJSONPages[sdk.PasswordPolicy](ctx, c.BaseURL, c.Token, "/api/v1/policies", url.Values{
		"type":   {"PASSWORD"},
		"status": {"ACTIVE"},
	}, "decode okta password policies")
	if err != nil {
		return nil, err
	}

	out := make([]oktaapi.PasswordPolicy, 0, len(policies))
	for _, p := range policies {
		mapped := oktaapi.PasswordPolicy{
			ID:       strings.TrimSpace(p.GetId()),
			Name:     strings.TrimSpace(p.Name),
			Status:   strings.TrimSpace(p.GetStatus()),
			Priority: p.Priority,
			System:   p.System,
		}

		if p.Settings != nil && p.Settings.Password != nil {
			pass := p.Settings.Password
			if pass.Age != nil {
				mapped.Settings.Age.MinAgeMinutes = pass.Age.MinAgeMinutes
				mapped.Settings.Age.MaxAgeDays = pass.Age.MaxAgeDays
				mapped.Settings.Age.HistoryCount = pass.Age.HistoryCount
			}
			if pass.Complexity != nil {
				complexity := pass.Complexity
				mapped.Settings.Complexity.MinLength = complexity.MinLength
				mapped.Settings.Complexity.MinUpperCase = complexity.MinUpperCase
				mapped.Settings.Complexity.MinLowerCase = complexity.MinLowerCase
				mapped.Settings.Complexity.MinNumber = complexity.MinNumber
				mapped.Settings.Complexity.MinSymbol = complexity.MinSymbol
				if complexity.Dictionary != nil && complexity.Dictionary.Common != nil {
					mapped.Settings.Complexity.CommonDictionaryExclude = complexity.Dictionary.Common.Exclude
				}
			}
			if pass.Lockout != nil {
				mapped.Settings.Lockout.MaxAttempts = pass.Lockout.MaxAttempts
				mapped.Settings.Lockout.AutoUnlockMinutes = pass.Lockout.AutoUnlockMinutes
			}
		}

		out = append(out, mapped)
	}
	return out, nil
}

func (c *Client) ListAuthenticators(ctx context.Context) ([]oktaapi.Authenticator, error) {
	if c == nil {
		return nil, errors.New("okta client is nil")
	}

	authenticators, err := oktaapi.ListJSONPages[oktaListAuthenticator](
		ctx,
		c.BaseURL,
		c.Token,
		"/api/v1/authenticators",
		nil,
		"decode okta authenticators",
	)
	if err != nil {
		return nil, err
	}

	out := make([]oktaapi.Authenticator, 0, len(authenticators))
	for _, a := range authenticators {
		mapped := oktaapi.Authenticator{
			ID:     strings.TrimSpace(a.ID),
			Key:    strings.TrimSpace(a.Key),
			Name:   strings.TrimSpace(a.Name),
			Status: strings.TrimSpace(a.Status),
		}
		if mapped.Key == "okta_verify" && a.Settings != nil && a.Settings.Compliance != nil {
			fips := strings.TrimSpace(a.Settings.Compliance.Fips)
			if fips != "" {
				mapped.OktaVerifyComplianceFips = &fips
			}
		}
		out = append(out, mapped)
	}
	return out, nil
}

type oktaListAccessPolicyRule struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Status   string `json:"status"`
	Priority *int32 `json:"priority"`
	System   *bool  `json:"system"`
	Actions  *struct {
		AppSignOn *struct {
			VerificationMethod json.RawMessage `json:"verificationMethod"`
		} `json:"appSignOn"`
	} `json:"actions"`
}

type oktaListAuthenticator struct {
	ID     string `json:"id"`
	Key    string `json:"key"`
	Name   string `json:"name"`
	Status string `json:"status"`

	Settings *struct {
		Compliance *struct {
			Fips string `json:"fips"`
		} `json:"compliance"`
	} `json:"settings"`
}
