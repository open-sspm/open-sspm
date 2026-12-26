package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
)

var ErrNoSAMLIdentityProvider = errors.New("github saml identity provider is not configured")
var ErrNoEnterpriseSAMLIdentityProvider = errors.New("github enterprise saml identity provider is not configured")

type SAMLExternalIdentity struct {
	Login  string
	NameID string
	// SCIMUserName is the SCIM identity username (often the SCIM userName).
	SCIMUserName string
	// SCIMEmail is the first SCIM identity email value (when present).
	SCIMEmail string
	// UserEmail is the GitHub user email from the GraphQL user.email field.
	UserEmail string
}

type samlExternalIdentityEdge struct {
	Node struct {
		SamlIdentity *struct {
			NameID string `json:"nameId"`
		} `json:"samlIdentity"`
		ScimIdentity *struct {
			Username string `json:"username"`
			Emails   []struct {
				Value string `json:"value"`
			} `json:"emails"`
		} `json:"scimIdentity"`
		User *struct {
			Login string `json:"login"`
			Email string `json:"email"`
		} `json:"user"`
	} `json:"node"`
}

type samlExternalIdentitiesConnection struct {
	Edges    []samlExternalIdentityEdge `json:"edges"`
	PageInfo struct {
		HasNextPage bool   `json:"hasNextPage"`
		EndCursor   string `json:"endCursor"`
	} `json:"pageInfo"`
}

type samlIdentityProviderNode struct {
	ExternalIdentities samlExternalIdentitiesConnection `json:"externalIdentities"`
}

type graphQLError struct {
	Message string `json:"message"`
}

func (c *Client) listSAMLExternalIdentities(
	varName string,
	varValue string,
	fetchPage func(vars map[string]any) (*samlExternalIdentitiesConnection, []graphQLError, error),
) ([]SAMLExternalIdentity, error) {
	if c.BaseURL == "" || c.Token == "" {
		return nil, errors.New("github base URL and token are required")
	}

	var out []SAMLExternalIdentity
	cursor := ""
	for {
		vars := map[string]any{
			varName: varValue,
		}
		if cursor != "" {
			vars["cursor"] = cursor
		} else {
			vars["cursor"] = nil
		}

		conn, gqlErrors, err := fetchPage(vars)
		if err != nil {
			return nil, err
		}
		if len(gqlErrors) > 0 {
			msg := strings.TrimSpace(gqlErrors[0].Message)
			if msg == "" {
				msg = "unknown error"
			}
			return nil, fmt.Errorf("github graphql error: %s", msg)
		}

		for _, edge := range conn.Edges {
			if edge.Node.User == nil {
				continue
			}
			login := strings.TrimSpace(edge.Node.User.Login)
			userEmail := strings.TrimSpace(edge.Node.User.Email)
			nameID := ""
			if edge.Node.SamlIdentity != nil {
				nameID = strings.TrimSpace(edge.Node.SamlIdentity.NameID)
			}
			scimUserName := ""
			scimEmail := ""
			if edge.Node.ScimIdentity != nil {
				scimUserName = strings.TrimSpace(edge.Node.ScimIdentity.Username)
				for _, e := range edge.Node.ScimIdentity.Emails {
					if v := strings.TrimSpace(e.Value); v != "" {
						scimEmail = v
						break
					}
				}
			}
			if login == "" || (nameID == "" && scimUserName == "" && scimEmail == "" && userEmail == "") {
				continue
			}
			out = append(out, SAMLExternalIdentity{Login: login, NameID: nameID, SCIMUserName: scimUserName, SCIMEmail: scimEmail, UserEmail: userEmail})
		}

		if !conn.PageInfo.HasNextPage {
			break
		}
		cursor = conn.PageInfo.EndCursor
		if cursor == "" {
			break
		}
	}

	return out, nil
}

func (c *Client) ListOrgSAMLExternalIdentities(ctx context.Context, org string) ([]SAMLExternalIdentity, error) {
	const query = `query($org: String!, $cursor: String) {
  organization(login: $org) {
    samlIdentityProvider {
      externalIdentities(first: 100, after: $cursor, membersOnly: true) {
        edges {
          node {
            samlIdentity { nameId }
            scimIdentity { username emails { value } }
            user { login email }
          }
        }
        pageInfo {
          hasNextPage
          endCursor
        }
      }
    }
  }
}`

	return c.listSAMLExternalIdentities("org", org, func(vars map[string]any) (*samlExternalIdentitiesConnection, []graphQLError, error) {
		var payload struct {
			Data struct {
				Organization *struct {
					SAMLIdentityProvider *samlIdentityProviderNode `json:"samlIdentityProvider"`
				} `json:"organization"`
			} `json:"data"`
			Errors []graphQLError `json:"errors"`
		}
		if err := c.doGraphQL(ctx, query, vars, &payload); err != nil {
			return nil, nil, err
		}
		if len(payload.Errors) > 0 {
			return nil, payload.Errors, nil
		}
		if payload.Data.Organization == nil {
			return nil, nil, fmt.Errorf("github graphql error: organization %q not found", org)
		}
		if payload.Data.Organization.SAMLIdentityProvider == nil {
			return nil, nil, ErrNoSAMLIdentityProvider
		}
		return &payload.Data.Organization.SAMLIdentityProvider.ExternalIdentities, nil, nil
	})
}

func (c *Client) ListEnterpriseSAMLExternalIdentities(ctx context.Context, enterprise string) ([]SAMLExternalIdentity, error) {
	const query = `query($enterprise: String!, $cursor: String) {
  enterprise(slug: $enterprise) {
    ownerInfo {
      samlIdentityProvider {
        externalIdentities(first: 100, after: $cursor, membersOnly: true) {
          edges {
            node {
              samlIdentity { nameId }
              scimIdentity { username emails { value } }
              user { login email }
            }
          }
          pageInfo {
            hasNextPage
            endCursor
          }
        }
      }
    }
  }
}`

	return c.listSAMLExternalIdentities("enterprise", enterprise, func(vars map[string]any) (*samlExternalIdentitiesConnection, []graphQLError, error) {
		var payload struct {
			Data struct {
				Enterprise *struct {
					OwnerInfo *struct {
						SAMLIdentityProvider *samlIdentityProviderNode `json:"samlIdentityProvider"`
					} `json:"ownerInfo"`
				} `json:"enterprise"`
			} `json:"data"`
			Errors []graphQLError `json:"errors"`
		}
		if err := c.doGraphQL(ctx, query, vars, &payload); err != nil {
			return nil, nil, err
		}
		if len(payload.Errors) > 0 {
			return nil, payload.Errors, nil
		}
		if payload.Data.Enterprise == nil {
			return nil, nil, fmt.Errorf("github graphql error: enterprise %q not found", enterprise)
		}
		if payload.Data.Enterprise.OwnerInfo == nil || payload.Data.Enterprise.OwnerInfo.SAMLIdentityProvider == nil {
			return nil, nil, ErrNoEnterpriseSAMLIdentityProvider
		}
		return &payload.Data.Enterprise.OwnerInfo.SAMLIdentityProvider.ExternalIdentities, nil, nil
	})
}

type SCIMEmail struct {
	Value   string `json:"value"`
	Primary bool   `json:"primary"`
}

type SCIMUser struct {
	ID          string
	UserName    string
	DisplayName string
	Active      bool
	Emails      []SCIMEmail

	// GitHubLogin may be populated from GitHub SCIM extensions when available.
	GitHubLogin string
}

func (u SCIMUser) PreferredEmail() string {
	for _, e := range u.Emails {
		if strings.TrimSpace(e.Value) == "" {
			continue
		}
		if e.Primary {
			return strings.TrimSpace(e.Value)
		}
	}
	for _, e := range u.Emails {
		if v := strings.TrimSpace(e.Value); v != "" {
			return v
		}
	}
	if looksLikeEmail(u.UserName) {
		return strings.TrimSpace(u.UserName)
	}
	return ""
}

func (c *Client) ListOrgSCIMUsers(ctx context.Context, org string) ([]SCIMUser, error) {
	if c.BaseURL == "" || c.Token == "" {
		return nil, errors.New("github base URL and token are required")
	}

	const maxSCIMPages = 1000
	startIndex := 1
	count := 100
	var out []SCIMUser
	for page := 0; ; page++ {
		if page >= maxSCIMPages {
			return nil, fmt.Errorf("github scim pagination exceeded %d pages", maxSCIMPages)
		}
		endpoint := fmt.Sprintf("%s/scim/v2/organizations/%s/Users?startIndex=%d&count=%d", c.BaseURL, url.PathEscape(org), startIndex, count)
		resp, err := c.doRequestWithAccept(ctx, endpoint, "application/scim+json")
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, formatGitHubAPIError("github scim failed", endpoint, resp, body)
		}

		var payload struct {
			TotalResults int               `json:"totalResults"`
			StartIndex   int               `json:"startIndex"`
			ItemsPerPage int               `json:"itemsPerPage"`
			Resources    []json.RawMessage `json:"Resources"`
		}
		if err := json.Unmarshal(body, &payload); err != nil {
			return nil, err
		}

		for _, raw := range payload.Resources {
			var core struct {
				ID          string      `json:"id"`
				UserName    string      `json:"userName"`
				DisplayName string      `json:"displayName"`
				Active      bool        `json:"active"`
				Emails      []SCIMEmail `json:"emails"`
			}
			if err := json.Unmarshal(raw, &core); err != nil {
				return nil, err
			}

			var fields map[string]json.RawMessage
			_ = json.Unmarshal(raw, &fields)

			login := ""
			for _, key := range []string{
				"urn:ietf:params:scim:schemas:extension:github:2.0:User",
				"urn:ietf:params:scim:schemas:extension:github:2.0:User:User",
			} {
				ext, ok := fields[key]
				if !ok || len(ext) == 0 {
					continue
				}
				var extPayload struct {
					Login    string `json:"login"`
					UserName string `json:"userName"`
					Username string `json:"username"`
				}
				if err := json.Unmarshal(ext, &extPayload); err != nil {
					continue
				}
				switch {
				case strings.TrimSpace(extPayload.Login) != "":
					login = strings.TrimSpace(extPayload.Login)
				case strings.TrimSpace(extPayload.UserName) != "":
					login = strings.TrimSpace(extPayload.UserName)
				case strings.TrimSpace(extPayload.Username) != "":
					login = strings.TrimSpace(extPayload.Username)
				}
				if login != "" {
					break
				}
			}

			out = append(out, SCIMUser{
				ID:          strings.TrimSpace(core.ID),
				UserName:    strings.TrimSpace(core.UserName),
				DisplayName: strings.TrimSpace(core.DisplayName),
				Active:      core.Active,
				Emails:      core.Emails,
				GitHubLogin: login,
			})
		}

		total := payload.TotalResults
		if total <= 0 || len(payload.Resources) == 0 {
			break
		}
		step := payload.ItemsPerPage
		if step <= 0 {
			step = len(payload.Resources)
		}
		effectiveStart := payload.StartIndex
		if effectiveStart <= 0 {
			effectiveStart = startIndex
		}
		next := effectiveStart + step
		if next <= startIndex {
			return nil, fmt.Errorf("github scim pagination did not advance (startIndex=%d, responseStartIndex=%d, itemsPerPage=%d)", startIndex, payload.StartIndex, payload.ItemsPerPage)
		}
		if next > total {
			break
		}
		startIndex = next
	}

	return out, nil
}

func looksLikeEmail(v string) bool {
	v = strings.TrimSpace(v)
	if v == "" || strings.ContainsAny(v, " \t\r\n") {
		return false
	}
	at := strings.IndexByte(v, '@')
	if at <= 0 || at >= len(v)-1 {
		return false
	}
	if strings.Contains(v[at+1:], "@") {
		return false
	}
	return strings.Contains(v[at+1:], ".")
}
