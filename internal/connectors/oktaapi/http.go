package oktaapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/open-sspm/open-sspm/internal/timing"
)

const (
	defaultRequestTimeout  = 120 * time.Second
	maxRateLimitRetries    = 4
	defaultRateLimitBase   = 500 * time.Millisecond
	maxRateLimitBackoff    = 60 * time.Second
	maxRateLimitServerWait = 65 * time.Second
)

var defaultHTTPClient = &http.Client{Timeout: defaultRequestTimeout}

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
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if err != nil {
			return nil, "", err
		}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("Authorization", "SSWS "+token)

		resp, err := defaultHTTPClient.Do(req)
		if err != nil {
			return nil, "", err
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			return nil, "", readErr
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < maxRateLimitRetries {
			delay, shouldRetry := rateLimitRetryDelay(resp, attempt, time.Now())
			if shouldRetry {
				if !timing.SleepContext(ctx, delay) {
					return nil, "", ctx.Err()
				}
				continue
			}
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
}

func responseClock(resp *http.Response, fallback time.Time) time.Time {
	if resp != nil {
		if rawDate := strings.TrimSpace(resp.Header.Get("Date")); rawDate != "" {
			if parsed, err := http.ParseTime(rawDate); err == nil {
				return parsed
			}
		}
	}
	return fallback
}

func rateLimitRetryDelay(resp *http.Response, attempt int, now time.Time) (time.Duration, bool) {
	if resp != nil {
		refNow := responseClock(resp, now)
		if raw := strings.TrimSpace(resp.Header.Get("Retry-After")); raw != "" {
			if secs, err := strconv.Atoi(raw); err == nil {
				if secs <= 0 {
					return 0, true
				}
				d := time.Duration(secs) * time.Second
				if d > maxRateLimitServerWait {
					return 0, false
				}
				return d, true
			}
			if until, err := http.ParseTime(raw); err == nil {
				if d := until.Sub(refNow); d > 0 {
					if d > maxRateLimitServerWait {
						return 0, false
					}
					return d, true
				}
			}
		}
		if raw := strings.TrimSpace(resp.Header.Get("X-Rate-Limit-Reset")); raw != "" {
			if resetUnix, err := strconv.ParseInt(raw, 10, 64); err == nil {
				if d := time.Unix(resetUnix, 0).Sub(refNow); d > 0 {
					if d > maxRateLimitServerWait {
						return 0, false
					}
					return d, true
				}
			}
		}
	}
	return timing.ExponentialBackoff(attempt+1, defaultRateLimitBase, maxRateLimitBackoff), true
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
