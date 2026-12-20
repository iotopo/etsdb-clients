package etsdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"
)

func TestIdentityRequests(t *testing.T) {
	ctx := context.Background()
	disabled := false
	empty := ""
	expires := time.Date(2030, 1, 2, 3, 4, 5, 123, time.UTC)
	grants := []UserGrant{{Role: "writer", Database: "factory"}}
	tests := []struct {
		name, method, path, query, body, response string
		status                                    int
		call                                      func(*Client) (any, error)
		check                                     func(*testing.T, any)
	}{
		{name: "capabilities", method: "GET", path: "/capabilities", status: 200, response: `{"user_management":{"builtin":true},"authentication":{"provider":"builtin","required":false}}`,
			call: func(c *Client) (any, error) { return c.GetCapabilities(ctx) },
			check: func(t *testing.T, value any) {
				v := value.(*ServerCapabilities)
				if !v.UserManagement.Builtin || v.Authentication.Required == nil || *v.Authentication.Required {
					t.Fatal(v)
				}
			}},
		{name: "initialize", method: "POST", path: "/auth/initialize", body: `{"name":"admin"}`, status: 201, response: `{"user":{"id":"u1"},"token":{"id":"t1","user_id":"u1"},"secret":"one-time"}`,
			call: func(c *Client) (any, error) { return c.InitializeAuth(ctx, "admin") },
			check: func(t *testing.T, value any) {
				v := value.(*InitializedIdentity)
				if v.Secret != "one-time" || v.Token.UserID != v.User.ID {
					t.Fatal("incorrect initialization response")
				}
			}},
		{name: "current identity", method: "GET", path: "/auth/me", status: 200, response: `{"user":{"id":"u1"},"token":{"id":"t1","user_id":"u1"}}`,
			call: func(c *Client) (any, error) { return c.GetCurrentIdentity(ctx) },
			check: func(t *testing.T, value any) {
				v := value.(*IdentitySubject)
				if v.User.ID != "u1" || v.Token.ID != "t1" {
					t.Fatal(v)
				}
			}},
		{name: "users page", method: "GET", path: "/auth/users", query: "after=user%2F1%3F%26&limit=2", status: 200, response: `{"users":[{"id":"u1","version":9007199254740993}],"next":"u1"}`,
			call: func(c *Client) (any, error) { return c.ListUsers(ctx, ListUsersOptions{Limit: 2, After: "user/1?&"}) },
			check: func(t *testing.T, value any) {
				v := value.(*IdentityUserPage)
				if len(v.Users) != 1 || v.Users[0].Version != 9007199254740993 || v.Next != "u1" {
					t.Fatal(v)
				}
			}},
		{name: "default page", method: "GET", path: "/auth/users", status: 200, response: `{"users":[]}`, call: func(c *Client) (any, error) { return c.ListUsers(ctx, ListUsersOptions{}) }},
		{name: "user detail", method: "GET", path: "/auth/users/user%2F1", status: 200, response: `{"id":"user/1"}`, call: func(c *Client) (any, error) { return c.GetUser(ctx, "user/1") }},
		{name: "create user", method: "POST", path: "/auth/users", body: `{"name":"collector","description":"","grants":[{"role":"writer","database":"factory"}]}`, status: 201, response: `{"id":"u1"}`, call: func(c *Client) (any, error) {
			return c.CreateUser(ctx, CreateUserRequest{Name: "collector", Grants: grants})
		}},
		{name: "update explicit zero values", method: "PATCH", path: "/auth/users/u1", body: `{"version":7,"description":"","disabled":false}`, status: 200, response: `{"id":"u1","version":8}`, call: func(c *Client) (any, error) {
			return c.UpdateUser(ctx, "u1", UpdateUserRequest{Version: 7, Description: &empty, Disabled: &disabled})
		}},
		{name: "replace grants", method: "PUT", path: "/auth/users/u1/grants", body: `{"version":8,"grants":[{"role":"writer","database":"factory"}]}`, status: 200, response: `{"id":"u1","version":9}`, call: func(c *Client) (any, error) {
			return c.SetUserGrants(ctx, "u1", SetUserGrantsRequest{Version: 8, Grants: grants})
		}},
		{name: "delete user", method: "DELETE", path: "/auth/users/u1", body: `{"version":9}`, status: 204, call: func(c *Client) (any, error) { return nil, c.DeleteUser(ctx, "u1", 9) }},
		{name: "list tokens", method: "GET", path: "/auth/users/u1/tokens", status: 200, response: `{"tokens":[{"id":"t1","expires_at":"2030-01-02T03:04:05.000000123Z","revoked_at":null}]}`,
			call: func(c *Client) (any, error) { return c.ListUserTokens(ctx, "u1") },
			check: func(t *testing.T, value any) {
				v := value.([]IdentityToken)
				if len(v) != 1 || v[0].ExpiresAt == nil || !v[0].ExpiresAt.Equal(expires) || v[0].RevokedAt != nil {
					t.Fatal(v)
				}
			}},
		{name: "create expiring token", method: "POST", path: "/auth/users/u1/tokens", body: `{"name":"app","expires_at":"2030-01-02T03:04:05.000000123Z"}`, status: 201, response: `{"token":{"id":"t1"},"secret":"one-time"}`, call: func(c *Client) (any, error) {
			return c.CreateUserToken(ctx, "u1", CreateUserTokenRequest{Name: "app", ExpiresAt: &expires})
		}},
		{name: "create permanent token", method: "POST", path: "/auth/users/u1/tokens", body: `{"name":"app"}`, status: 201, response: `{"token":{"id":"t1"},"secret":"one-time"}`, call: func(c *Client) (any, error) { return c.CreateUserToken(ctx, "u1", CreateUserTokenRequest{Name: "app"}) }},
		{name: "revoke token", method: "DELETE", path: "/auth/users/u1/tokens/token%2F1", status: 204, call: func(c *Client) (any, error) { return nil, c.RevokeUserToken(ctx, "u1", "token/1") }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != test.method || r.URL.EscapedPath() != "/proxy"+apiPrefix+test.path || r.URL.RawQuery != test.query {
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
				}
				if r.Header.Get("Authorization") != "Bearer admin" {
					t.Error("missing credential")
				}
				body, _ := io.ReadAll(r.Body)
				if test.body != "" {
					var got, want any
					if json.Unmarshal(body, &got) != nil || json.Unmarshal([]byte(test.body), &want) != nil || !reflect.DeepEqual(got, want) {
						t.Errorf("body = %s, want %s", body, test.body)
					}
				} else if len(body) != 0 {
					t.Error("unexpected body")
				}
				w.WriteHeader(test.status)
				fmt.Fprint(w, test.response)
			}))
			defer server.Close()
			c, err := NewClient(Config{BaseURL: server.URL + "/proxy", BearerToken: "admin"})
			if err != nil {
				t.Fatal(err)
			}
			value, err := test.call(c)
			if err != nil {
				t.Fatal(err)
			}
			if test.check != nil {
				test.check(t, value)
			}
		})
	}
}

func TestIdentityErrorsAndCancellation(t *testing.T) {
	for _, status := range []int{400, 401, 403, 404, 409, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
				fmt.Fprint(w, `{"error":{"code":"identity_error","message":"denied"}}`)
			}))
			defer server.Close()
			c, _ := NewClient(Config{BaseURL: server.URL})
			result, err := c.InitializeAuth(context.Background(), "admin")
			var apiError *APIError
			if result != nil || !errors.As(err, &apiError) || apiError.StatusCode != status || apiError.Code != "identity_error" {
				t.Fatal(result, err)
			}
		})
	}
	c, _ := NewClient(Config{BaseURL: "http://127.0.0.1:1"})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.GetCapabilities(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, limit := range []int{-1, 201} {
		if _, err := c.ListUsers(context.Background(), ListUsersOptions{Limit: limit}); err == nil {
			t.Fatal("accepted invalid limit")
		}
	}
	if _, err := c.GetUser(context.Background(), ""); err == nil {
		t.Fatal("accepted empty user ID")
	}
}
