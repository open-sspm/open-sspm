package oktaapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

func ListJSONPages[T any](ctx context.Context, baseURL, token, apiPath string, extraQuery url.Values, decodeErrContext string) ([]T, error) {
	baseURL, token, err := validateCredentials(baseURL, token)
	if err != nil {
		return nil, err
	}

	var out []T
	after := ""
	for {
		u, err := url.Parse(baseURL + apiPath)
		if err != nil {
			return nil, err
		}
		q := u.Query()
		for k, vals := range extraQuery {
			q[k] = append([]string(nil), vals...)
		}
		q.Set("limit", "200")
		if after != "" {
			q.Set("after", after)
		}
		u.RawQuery = q.Encode()

		body, linkHeader, err := getBody(ctx, u.String(), token)
		if err != nil {
			return nil, err
		}

		var page []T
		if err := json.Unmarshal(body, &page); err != nil {
			if decodeErrContext != "" {
				return nil, fmt.Errorf("%s: %w", decodeErrContext, err)
			}
			return nil, err
		}
		out = append(out, page...)

		nextAfter := NextAfterFromLink(linkHeader)
		if nextAfter == "" {
			break
		}
		after = nextAfter
	}
	return out, nil
}

func GetJSON[T any](ctx context.Context, baseURL, token, apiPath string) (T, error) {
	var zero T
	baseURL, token, err := validateCredentials(baseURL, token)
	if err != nil {
		return zero, err
	}

	u, err := url.Parse(baseURL + apiPath)
	if err != nil {
		return zero, err
	}

	body, _, err := getBody(ctx, u.String(), token)
	if err != nil {
		return zero, err
	}

	var out T
	if err := json.Unmarshal(body, &out); err != nil {
		return zero, err
	}
	return out, nil
}

func validateCredentials(baseURL, token string) (string, string, error) {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return "", "", errors.New("okta base URL is required")
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return "", "", errors.New("okta token is required")
	}
	return baseURL, token, nil
}

func getBody(ctx context.Context, reqURL, token string) ([]byte, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "SSWS "+token)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, "", err
	}
	body, readErr := io.ReadAll(resp.Body)
	resp.Body.Close()
	if readErr != nil {
		return nil, "", readErr
	}
	if resp.StatusCode >= 300 {
		return nil, "", &APIError{
			StatusCode: resp.StatusCode,
			Status:     resp.Status,
			Summary:    ErrorSummaryFromBody(body),
		}
	}
	return body, resp.Header.Get("Link"), nil
}

func ErrorSummaryFromBody(body []byte) string {
	type payload struct {
		ErrorSummary string `json:"errorSummary"`
	}
	var p payload
	if err := json.Unmarshal(body, &p); err == nil {
		if s := strings.TrimSpace(p.ErrorSummary); s != "" {
			return s
		}
	}
	s := strings.TrimSpace(string(body))
	if len(s) > 500 {
		s = s[:500] + "…"
	}
	return s
}

func NextAfterFromLink(link string) string {
	link = strings.TrimSpace(link)
	if link == "" {
		return ""
	}
	for part := range strings.SplitSeq(link, ",") {
		part = strings.TrimSpace(part)
		if !strings.Contains(part, `rel="next"`) {
			continue
		}

		start := strings.Index(part, "<")
		end := strings.Index(part, ">")
		if start == -1 || end == -1 || end <= start+1 {
			continue
		}

		u, err := url.Parse(part[start+1 : end])
		if err != nil {
			continue
		}
		if after := strings.TrimSpace(u.Query().Get("after")); after != "" {
			return after
		}
	}
	return ""
}
