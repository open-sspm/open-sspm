package github

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestClientListSAMLExternalIdentities(t *testing.T) {
	t.Parallel()

	t.Run("org pagination and edge normalization", func(t *testing.T) {
		var cursors []any
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				Variables map[string]any `json:"variables"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode request: %v", err)
				http.Error(w, "bad request", http.StatusBadRequest)
				return
			}
			if req.Variables["org"] != "acme" {
				t.Errorf("org = %v, want acme", req.Variables["org"])
				http.Error(w, "wrong org", http.StatusBadRequest)
				return
			}
			cursors = append(cursors, req.Variables["cursor"])

			w.Header().Set("Content-Type", "application/json")
			if req.Variables["cursor"] == nil {
				_, _ = w.Write([]byte(`{
					"data": {
						"organization": {
							"samlIdentityProvider": {
								"externalIdentities": {
									"edges": [
										{
											"node": {
												"samlIdentity": {"nameId": " alice@acme.test "},
												"scimIdentity": {"username": " alice.scim ", "emails": [{"value": " "}, {"value": " scim@acme.test "}]},
												"user": {"login": " alice ", "email": " gh@acme.test "}
											}
										},
										{
											"node": {
												"samlIdentity": {"nameId": "no-user@acme.test"},
												"user": null
											}
										},
										{
											"node": {
												"user": {"login": "empty-fields", "email": " "}
											}
										}
									],
									"pageInfo": {"hasNextPage": true, "endCursor": "c1"}
								}
							}
						}
					}
				}`))
				return
			}
			_, _ = w.Write([]byte(`{
				"data": {
					"organization": {
						"samlIdentityProvider": {
							"externalIdentities": {
								"edges": [
									{
										"node": {
											"user": {"login": "bob", "email": "bob@acme.test"}
										}
									}
								],
								"pageInfo": {"hasNextPage": false, "endCursor": ""}
							}
						}
					}
				}
			}`))
		}))
		defer srv.Close()

		client := &Client{BaseURL: srv.URL + "/api/v3", Token: "tok", HTTP: srv.Client()}
		got, err := client.ListOrgSAMLExternalIdentities(context.Background(), "acme")
		if err != nil {
			t.Fatalf("ListOrgSAMLExternalIdentities() err = %v", err)
		}
		if len(cursors) != 2 || cursors[0] != nil || cursors[1] != "c1" {
			t.Fatalf("cursors = %#v, want [nil, c1]", cursors)
		}
		want := []SAMLExternalIdentity{
			{Login: "alice", NameID: "alice@acme.test", SCIMUserName: "alice.scim", SCIMEmail: "scim@acme.test", UserEmail: "gh@acme.test"},
			{Login: "bob", UserEmail: "bob@acme.test"},
		}
		if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
			t.Fatalf("got = %#v, want %#v", got, want)
		}
	})

	t.Run("enterprise pagination and sentinel errors", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				Variables map[string]any `json:"variables"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")
			switch req.Variables["enterprise"] {
			case "ok-ent":
				_, _ = w.Write([]byte(`{
					"data": {
						"enterprise": {
							"ownerInfo": {
								"samlIdentityProvider": {
									"externalIdentities": {
										"edges": [{"node": {"samlIdentity": {"nameId": "ent@acme.test"}, "user": {"login": "entuser"}}}],
										"pageInfo": {"hasNextPage": false, "endCursor": ""}
									}
								}
							}
						}
					}
				}`))
			case "no-idp":
				_, _ = w.Write([]byte(`{"data":{"enterprise":{"ownerInfo":{"samlIdentityProvider":null}}}}`))
			case "missing":
				_, _ = w.Write([]byte(`{"data":{"enterprise":null}}`))
			case "gql-err":
				_, _ = w.Write([]byte(`{"errors":[{"message":"bad token"}]}`))
			}
		}))
		defer srv.Close()

		client := &Client{BaseURL: srv.URL + "/api/v3", Token: "tok", HTTP: srv.Client()}

		got, err := client.ListEnterpriseSAMLExternalIdentities(context.Background(), "ok-ent")
		if err != nil || len(got) != 1 || got[0].Login != "entuser" || got[0].NameID != "ent@acme.test" {
			t.Fatalf("ok-ent = (%#v, %v)", got, err)
		}
		if _, err := client.ListEnterpriseSAMLExternalIdentities(context.Background(), "no-idp"); !errors.Is(err, ErrNoEnterpriseSAMLIdentityProvider) {
			t.Fatalf("no-idp err = %v, want ErrNoEnterpriseSAMLIdentityProvider", err)
		}
		if _, err := client.ListEnterpriseSAMLExternalIdentities(context.Background(), "missing"); err == nil || !strings.Contains(err.Error(), `enterprise "missing" not found`) {
			t.Fatalf("missing err = %v", err)
		}
		if _, err := client.ListEnterpriseSAMLExternalIdentities(context.Background(), "gql-err"); err == nil || !strings.Contains(err.Error(), "bad token") {
			t.Fatalf("gql-err err = %v", err)
		}
	})

	t.Run("org missing and no idp errors", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				Variables map[string]any `json:"variables"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")
			if req.Variables["org"] == "no-idp" {
				_, _ = w.Write([]byte(`{"data":{"organization":{"samlIdentityProvider":null}}}`))
				return
			}
			_, _ = w.Write([]byte(`{"data":{"organization":null}}`))
		}))
		defer srv.Close()

		client := &Client{BaseURL: srv.URL + "/api/v3", Token: "tok", HTTP: srv.Client()}
		if _, err := client.ListOrgSAMLExternalIdentities(context.Background(), "no-idp"); !errors.Is(err, ErrNoSAMLIdentityProvider) {
			t.Fatalf("no-idp err = %v, want ErrNoSAMLIdentityProvider", err)
		}
		if _, err := client.ListOrgSAMLExternalIdentities(context.Background(), "missing"); err == nil || !strings.Contains(err.Error(), `organization "missing" not found`) {
			t.Fatalf("missing err = %v", err)
		}
	})
}

func TestListOrgSCIMUsersNilHTTPAndRetryAndPaginationGuard(t *testing.T) {
	t.Parallel()

	t.Run("nil HTTP client succeeds and retries 429", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if got := r.Header.Get("Accept"); got != "application/scim+json" {
				t.Errorf("Accept = %q, want application/scim+json", got)
			}
			if attempts.Add(1) == 1 {
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.Header().Set("Content-Type", "application/scim+json")
			_, _ = w.Write([]byte(`{"totalResults":1,"startIndex":1,"itemsPerPage":1,"Resources":[{"id":"u1","userName":"alice@acme.test","active":true}]}`))
		}))
		defer srv.Close()

		// Intentionally nil HTTP client (BUG038).
		client := &Client{BaseURL: srv.URL, Token: "tok", HTTP: nil}
		users, err := client.ListOrgSCIMUsers(context.Background(), "acme")
		if err != nil {
			t.Fatalf("ListOrgSCIMUsers() err = %v", err)
		}
		if len(users) != 1 || users[0].ID != "u1" {
			t.Fatalf("users = %+v, want [u1]", users)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("attempts = %d, want 2", got)
		}
	})

	t.Run("non-advancing startIndex returns error instead of spinning", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("Content-Type", "application/scim+json")
			if r.URL.Query().Get("startIndex") == "1" {
				_, _ = w.Write([]byte(`{"totalResults":10,"startIndex":1,"itemsPerPage":1,"Resources":[{"id":"u1"}]}`))
				return
			}
			// Broken server resets startIndex back to 1 with itemsPerPage=1 (next=2 <= startIndex=2).
			_, _ = w.Write([]byte(`{"totalResults":10,"startIndex":1,"itemsPerPage":1,"Resources":[{"id":"u1"}]}`))
		}))
		defer srv.Close()

		client := &Client{BaseURL: srv.URL, Token: "tok", HTTP: srv.Client()}
		if _, err := client.ListOrgSCIMUsers(context.Background(), "acme"); err == nil || !strings.Contains(err.Error(), "did not advance") {
			t.Fatalf("ListOrgSCIMUsers(non-advancing) err = %v, want non-advancing error", err)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("calls = %d, want 2", got)
		}
	})
}
