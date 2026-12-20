package etsdb

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// ServerCapabilities describes the selected authentication provider. Required is
// nil for custom authentication, whose policy is controlled by the host.
type ServerCapabilities struct {
	UserManagement struct {
		Builtin bool `json:"builtin"`
	} `json:"user_management"`
	Authentication struct {
		Provider string `json:"provider"`
		Required *bool  `json:"required,omitempty"`
	} `json:"authentication"`
}

// UserGrant assigns admin across the instance or another role to one database.
type UserGrant struct {
	Role     string `json:"role"`
	Database string `json:"database,omitempty"`
}

type IdentityUser struct {
	ID          string      `json:"id"`
	Name        string      `json:"name"`
	Description string      `json:"description"`
	Disabled    bool        `json:"disabled"`
	Grants      []UserGrant `json:"grants"`
	Version     uint64      `json:"version"`
	CreatedAt   time.Time   `json:"created_at"`
	UpdatedAt   time.Time   `json:"updated_at"`
}

// IdentityToken contains metadata only, never a secret or its digest.
type IdentityToken struct {
	ID        string     `json:"id"`
	UserID    string     `json:"user_id"`
	Name      string     `json:"name"`
	CreatedAt time.Time  `json:"created_at"`
	ExpiresAt *time.Time `json:"expires_at"`
	RevokedAt *time.Time `json:"revoked_at"`
}

type IdentitySubject struct {
	User  IdentityUser  `json:"user"`
	Token IdentityToken `json:"token"`
}

// InitializedIdentity includes the initial administrator credential. The secret
// is returned once; construct an authenticated Client with it for later calls.
type InitializedIdentity struct {
	User   IdentityUser  `json:"user"`
	Token  IdentityToken `json:"token"`
	Secret string        `json:"secret"`
}

type IdentityUserPage struct {
	Users []IdentityUser `json:"users"`
	Next  string         `json:"next,omitempty"`
}

// ListUsersOptions selects a page. Limit defaults to 100 and cannot exceed 200.
// Pass the preceding response's Next value as After.
type ListUsersOptions struct {
	Limit int
	After string
}

type CreateUserRequest struct {
	Name        string      `json:"name"`
	Description string      `json:"description"`
	Grants      []UserGrant `json:"grants"`
}

// UpdateUserRequest uses pointers so false and empty strings can be set
// explicitly. Version must match the latest user; use SetUserGrants for roles.
type UpdateUserRequest struct {
	Version     uint64  `json:"version"`
	Name        *string `json:"name,omitempty"`
	Description *string `json:"description,omitempty"`
	Disabled    *bool   `json:"disabled,omitempty"`
}

type SetUserGrantsRequest struct {
	Version uint64      `json:"version"`
	Grants  []UserGrant `json:"grants"`
}

type CreateUserTokenRequest struct {
	Name      string     `json:"name"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
}

// CreatedIdentityToken includes a secret returned only on creation.
type CreatedIdentityToken struct {
	Token  IdentityToken `json:"token"`
	Secret string        `json:"secret"`
}

// GetCapabilities returns provider capabilities. Unsupported endpoints return an
// APIError with status 404; callers may choose their own fallback policy.
func (c *Client) GetCapabilities(ctx context.Context) (*ServerCapabilities, error) {
	var response ServerCapabilities
	if err := c.do(ctx, http.MethodGet, []string{"capabilities"}, nil, nil, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

// InitializeAuth creates the first admin in an uninitialized built-in Store.
// It does not change this Client's authentication configuration or retry setup.
func (c *Client) InitializeAuth(ctx context.Context, name string) (*InitializedIdentity, error) {
	var response InitializedIdentity
	request := struct {
		Name string `json:"name"`
	}{name}
	if err := c.do(ctx, http.MethodPost, []string{"auth", "initialize"}, nil, request, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

func (c *Client) GetCurrentIdentity(ctx context.Context) (*IdentitySubject, error) {
	var response IdentitySubject
	if err := c.do(ctx, http.MethodGet, []string{"auth", "me"}, nil, nil, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

func (c *Client) ListUsers(ctx context.Context, options ListUsersOptions) (*IdentityUserPage, error) {
	if options.Limit < 0 || options.Limit > 200 {
		return nil, errors.New("etsdb: user page limit must be 1 to 200, or zero for the default")
	}
	query := make(url.Values)
	if options.Limit != 0 {
		query.Set("limit", strconv.Itoa(options.Limit))
	}
	if options.After != "" {
		query.Set("after", options.After)
	}
	var response IdentityUserPage
	if err := c.do(ctx, http.MethodGet, []string{"auth", "users"}, query, nil, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

func (c *Client) GetUser(ctx context.Context, userID string) (*IdentityUser, error) {
	if userID == "" {
		return nil, errors.New("etsdb: user ID is required")
	}
	var response IdentityUser
	if err := c.do(ctx, http.MethodGet, []string{"auth", "users", userID}, nil, nil, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

func (c *Client) CreateUser(ctx context.Context, request CreateUserRequest) (*IdentityUser, error) {
	var response IdentityUser
	if err := c.do(ctx, http.MethodPost, []string{"auth", "users"}, nil, request, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

func (c *Client) UpdateUser(ctx context.Context, userID string, request UpdateUserRequest) (*IdentityUser, error) {
	if userID == "" {
		return nil, errors.New("etsdb: user ID is required")
	}
	var response IdentityUser
	if err := c.do(ctx, http.MethodPatch, []string{"auth", "users", userID}, nil, request, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

func (c *Client) SetUserGrants(ctx context.Context, userID string, request SetUserGrantsRequest) (*IdentityUser, error) {
	if userID == "" {
		return nil, errors.New("etsdb: user ID is required")
	}
	var response IdentityUser
	if err := c.do(ctx, http.MethodPut, []string{"auth", "users", userID, "grants"}, nil, request, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

func (c *Client) DeleteUser(ctx context.Context, userID string, version uint64) error {
	if userID == "" {
		return errors.New("etsdb: user ID is required")
	}
	request := struct {
		Version uint64 `json:"version"`
	}{version}
	return c.do(ctx, http.MethodDelete, []string{"auth", "users", userID}, nil, request, nil)
}

func (c *Client) ListUserTokens(ctx context.Context, userID string) ([]IdentityToken, error) {
	if userID == "" {
		return nil, errors.New("etsdb: user ID is required")
	}
	var response struct {
		Tokens []IdentityToken `json:"tokens"`
	}
	if err := c.do(ctx, http.MethodGet, []string{"auth", "users", userID, "tokens"}, nil, nil, &response); err != nil {
		return nil, err
	}
	return response.Tokens, nil
}

func (c *Client) CreateUserToken(ctx context.Context, userID string, request CreateUserTokenRequest) (*CreatedIdentityToken, error) {
	if userID == "" {
		return nil, errors.New("etsdb: user ID is required")
	}
	var response CreatedIdentityToken
	if err := c.do(ctx, http.MethodPost, []string{"auth", "users", userID, "tokens"}, nil, request, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

func (c *Client) RevokeUserToken(ctx context.Context, userID, tokenID string) error {
	if userID == "" || tokenID == "" {
		return errors.New("etsdb: user and Token IDs are required")
	}
	return c.do(ctx, http.MethodDelete, []string{"auth", "users", userID, "tokens", tokenID}, nil, nil, nil)
}
