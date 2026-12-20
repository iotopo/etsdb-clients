// Package etsdb provides a Go client for the ETSDB HTTP API.
package etsdb

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const apiPrefix = "/etsdb/api/v1"

// Config configures an ETSDB HTTP client.
type Config struct {
	// BaseURL is the server origin, optionally including a reverse-proxy path.
	// The ETSDB API prefix is added automatically.
	BaseURL string

	HTTPClient  *http.Client
	Timeout     time.Duration
	BearerToken string
	Username    string
	Password    string
	Headers     http.Header
	// InsecureSkipVerify disables TLS certificate verification when the client
	// creates its own HTTP transport. It has no effect with a custom HTTPClient.
	// With a custom http.DefaultTransport, supply a configured HTTPClient instead.
	InsecureSkipVerify bool
}

// Client calls the ETSDB HTTP API. It is safe for concurrent use.
type Client struct {
	baseURL     url.URL
	httpClient  *http.Client
	timeout     time.Duration
	bearerToken string
	username    string
	password    string
	headers     http.Header
}

// NewClient validates config and creates a client.
func NewClient(config Config) (*Client, error) {
	base, err := url.Parse(strings.TrimRight(strings.TrimSpace(config.BaseURL), "/"))
	if err != nil || base.Scheme == "" || base.Host == "" || (base.Scheme != "http" && base.Scheme != "https") {
		return nil, fmt.Errorf("etsdb: invalid BaseURL %q", config.BaseURL)
	}
	if base.RawQuery != "" || base.Fragment != "" || base.User != nil {
		return nil, errors.New("etsdb: BaseURL must not contain user info, query, or fragment")
	}

	httpClient := config.HTTPClient
	if httpClient == nil {
		transport := http.DefaultTransport
		if standard, ok := transport.(*http.Transport); ok {
			cloned := standard.Clone()
			if config.InsecureSkipVerify {
				if cloned.TLSClientConfig == nil {
					cloned.TLSClientConfig = &tls.Config{}
				}
				cloned.TLSClientConfig.InsecureSkipVerify = true
			}
			transport = cloned
		} else if config.InsecureSkipVerify {
			return nil, errors.New("etsdb: InsecureSkipVerify requires a standard http.DefaultTransport; supply a configured HTTPClient for a custom transport")
		}
		httpClient = &http.Client{Transport: transport}
	}

	return &Client{
		baseURL:     *base,
		httpClient:  httpClient,
		timeout:     config.Timeout,
		bearerToken: config.BearerToken,
		username:    config.Username,
		password:    config.Password,
		headers:     config.Headers.Clone(),
	}, nil
}

// APIError is an error returned by the ETSDB HTTP API.
type APIError struct {
	StatusCode int
	Code       string
	Message    string
}

func (e *APIError) Error() string {
	if e.Code == "" {
		return fmt.Sprintf("etsdb: HTTP %d: %s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("etsdb: HTTP %d (%s): %s", e.StatusCode, e.Code, e.Message)
}

type errorEnvelope struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func (c *Client) endpoint(segments ...string) *url.URL {
	u := c.baseURL
	basePath := strings.TrimRight(u.Path, "/")
	baseEscaped := strings.TrimRight(u.EscapedPath(), "/")
	path := apiPrefix
	escapedPath := apiPrefix
	for _, segment := range segments {
		path += "/" + segment
		escaped := url.PathEscape(segment)
		if segment == "." {
			escaped = "%2E"
		} else if segment == ".." {
			escaped = "%2E%2E"
		}
		escapedPath += "/" + escaped
	}
	u.Path = basePath + path
	u.RawPath = baseEscaped + escapedPath
	return &u
}

func (c *Client) do(ctx context.Context, method string, segments []string, query url.Values, input any, output any) error {
	requestContext, cancel := c.withTimeout(ctx)
	defer cancel()
	request, err := c.newRequest(requestContext, method, segments, query, input, "application/json")
	if err != nil {
		return err
	}
	response, err := c.httpClient.Do(request)
	if err != nil {
		return fmt.Errorf("etsdb: %s %s: %w", method, request.URL.Redacted(), err)
	}
	defer response.Body.Close()

	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return apiErrorFromResponse(response)
	}
	if output == nil || response.StatusCode == http.StatusNoContent {
		_, _ = io.Copy(io.Discard, response.Body)
		return nil
	}
	decoder := json.NewDecoder(response.Body)
	decoder.UseNumber()
	if err := decoder.Decode(output); err != nil {
		return fmt.Errorf("etsdb: decode response: %w", err)
	}
	return nil
}

func (c *Client) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if c.timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.timeout)
}

func (c *Client) newRequest(ctx context.Context, method string, segments []string, query url.Values, input any, accept string) (*http.Request, error) {
	var body io.Reader
	if input != nil {
		encoded, err := json.Marshal(input)
		if err != nil {
			return nil, fmt.Errorf("etsdb: encode request: %w", err)
		}
		body = bytes.NewReader(encoded)
	}
	contentType := ""
	if input != nil {
		contentType = "application/json"
	}
	return c.newBodyRequest(ctx, method, segments, query, body, contentType, accept)
}

func (c *Client) newBodyRequest(ctx context.Context, method string, segments []string, query url.Values, body io.Reader, contentType, accept string) (*http.Request, error) {
	endpoint := c.endpoint(segments...)
	endpoint.RawQuery = query.Encode()
	request, err := http.NewRequestWithContext(ctx, method, endpoint.String(), body)
	if err != nil {
		return nil, fmt.Errorf("etsdb: create request: %w", err)
	}
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}
	request.Header.Set("Accept", accept)
	for key, values := range c.headers {
		for _, value := range values {
			request.Header.Add(key, value)
		}
	}
	if c.bearerToken != "" {
		request.Header.Set("Authorization", "Bearer "+c.bearerToken)
	} else if c.username != "" || c.password != "" {
		request.SetBasicAuth(c.username, c.password)
	}

	return request, nil
}

func apiErrorFromResponse(response *http.Response) error {
	responseBody, err := io.ReadAll(response.Body)
	if err != nil {
		return fmt.Errorf("etsdb: read error response: %w", err)
	}
	var envelope errorEnvelope
	_ = json.Unmarshal(responseBody, &envelope)
	message := envelope.Error.Message
	if message == "" {
		message = strings.TrimSpace(string(responseBody))
	}
	if message == "" {
		message = http.StatusText(response.StatusCode)
	}
	return &APIError{StatusCode: response.StatusCode, Code: envelope.Error.Code, Message: message}
}

// Health checks the server and its ETSDB store.
func (c *Client) Health(ctx context.Context) error {
	_, err := c.GetHealth(ctx)
	return err
}

// GetHealth returns the server's health status.
func (c *Client) GetHealth(ctx context.Context) (*HealthStatus, error) {
	var response HealthStatus
	if err := c.do(ctx, http.MethodGet, []string{"health"}, nil, nil, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

// GetStats returns an instance statistics snapshot.
func (c *Client) GetStats(ctx context.Context) (*StoreStats, error) {
	var response StoreStats
	if err := c.do(ctx, http.MethodGet, []string{"stats"}, nil, nil, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

// GetDatabaseStats returns a database statistics snapshot.
func (c *Client) GetDatabaseStats(ctx context.Context, database string) (*DatabaseStats, error) {
	var response DatabaseStats
	if err := c.do(ctx, http.MethodGet, []string{"databases", database, "stats"}, nil, nil, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

// GetMonitoringConfig returns the internal metric sampling configuration.
func (c *Client) GetMonitoringConfig(ctx context.Context) (*MonitoringConfig, error) {
	var response MonitoringConfig
	if err := c.do(ctx, http.MethodGet, []string{"monitoring"}, nil, nil, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

// ListDatabases returns databases visible to the caller.
func (c *Client) ListDatabases(ctx context.Context) ([]DatabaseInfo, error) {
	var response struct {
		Databases []DatabaseInfo `json:"databases"`
	}
	err := c.do(ctx, http.MethodGet, []string{"databases"}, nil, nil, &response)
	return response.Databases, err
}

// CreateDatabase creates a logical database.
func (c *Client) CreateDatabase(ctx context.Context, options CreateDatabaseRequest) (*DatabaseInfo, error) {
	var response DatabaseInfo
	err := c.do(ctx, http.MethodPost, []string{"databases"}, nil, options, &response)
	if err != nil {
		return nil, err
	}
	return &response, nil
}

// GetDatabase returns database configuration and state.
func (c *Client) GetDatabase(ctx context.Context, database string) (*DatabaseInfo, error) {
	var response DatabaseInfo
	err := c.do(ctx, http.MethodGet, []string{"databases", database}, nil, nil, &response)
	if err != nil {
		return nil, err
	}
	return &response, nil
}

// SetDatabaseRetention changes the retention period of a database.
func (c *Client) SetDatabaseRetention(ctx context.Context, database, retention string) error {
	return c.do(ctx, http.MethodPatch, []string{"databases", database}, nil, struct {
		Retention string `json:"retention"`
	}{retention}, nil)
}

// DropDatabase deletes a logical database. Deleting a missing database succeeds.
func (c *Client) DropDatabase(ctx context.Context, database string) error {
	return c.do(ctx, http.MethodDelete, []string{"databases", database}, nil, nil, nil)
}

// Write writes one sample.
func (c *Client) Write(ctx context.Context, database string, point Point) error {
	return c.do(ctx, http.MethodPost, []string{"databases", database, "write"}, nil, point, nil)
}

// WriteBatch atomically writes points belonging to one database.
func (c *Client) WriteBatch(ctx context.Context, database string, points []Point) error {
	return c.do(ctx, http.MethodPost, []string{"databases", database, "write", "batch"}, nil, struct {
		Points []Point `json:"points"`
	}{points}, nil)
}

// Query returns a JSON query result. Use QueryStream for large results.
func (c *Client) Query(ctx context.Context, database string, query QueryRequest) (*QueryResult, error) {
	var response QueryResult
	err := c.do(ctx, http.MethodPost, []string{"databases", database, "query"}, nil, query, &response)
	if err != nil {
		return nil, err
	}
	return &response, nil
}

// Count returns the number of rows produced by a query.
func (c *Client) Count(ctx context.Context, database string, query QueryRequest) (int64, error) {
	var response struct {
		Count int64 `json:"count"`
	}
	err := c.do(ctx, http.MethodPost, []string{"databases", database, "count"}, nil, query, &response)
	return response.Count, err
}

// Delete removes samples matching the supplied filters.
func (c *Client) Delete(ctx context.Context, database string, query DeleteRequest) error {
	return c.do(ctx, http.MethodPost, []string{"databases", database, "delete"}, nil, query, nil)
}

// ListTables returns one page of table names.
func (c *Client) ListTables(ctx context.Context, database string, options TableListOptions) (*TablePage, error) {
	query := make(url.Values)
	if options.Prefix != "" {
		query.Set("prefix", options.Prefix)
	}
	if options.Contains != "" {
		query.Set("contains", options.Contains)
	}
	if options.Order != "" {
		query.Set("order", options.Order)
	}
	if options.Limit > 0 {
		query.Set("limit", fmt.Sprint(options.Limit))
	}
	if options.Cursor != "" {
		query.Set("cursor", options.Cursor)
	}
	var response TablePage
	err := c.do(ctx, http.MethodGet, []string{"databases", database, "tables"}, query, nil, &response)
	if err != nil {
		return nil, err
	}
	return &response, nil
}

// GetLatest returns the latest sample in a table.
func (c *Client) GetLatest(ctx context.Context, database, table string) (*PointResult, error) {
	var response PointResult
	err := c.do(ctx, http.MethodGet, []string{"databases", database, "tables", table}, nil, nil, &response)
	if err != nil {
		return nil, err
	}
	return &response, nil
}

// GetHistory returns one page of samples from a table.
func (c *Client) GetHistory(ctx context.Context, database, table string, options HistoryOptions) (*HistoryPage, error) {
	query := make(url.Values)
	if options.Since != nil {
		query.Set("since", options.Since.Format(time.RFC3339Nano))
	}
	if options.Until != nil {
		query.Set("until", options.Until.Format(time.RFC3339Nano))
	}
	if options.Reverse {
		query.Set("reverse", "true")
	}
	if options.Limit > 0 {
		query.Set("limit", fmt.Sprint(options.Limit))
	}
	if options.Cursor != "" {
		query.Set("cursor", options.Cursor)
	}
	if len(options.Tags) > 0 {
		encoded, err := json.Marshal(options.Tags)
		if err != nil {
			return nil, fmt.Errorf("etsdb: encode history tags: %w", err)
		}
		query.Set("tags", string(encoded))
	}
	if options.SeriesID != "" {
		query.Set("series_id", options.SeriesID)
	}
	var response HistoryPage
	err := c.do(ctx, http.MethodGet, []string{"databases", database, "tables", table, "history"}, query, nil, &response)
	if err != nil {
		return nil, err
	}
	return &response, nil
}

// GetTableSchema returns the field schema for a table.
func (c *Client) GetTableSchema(ctx context.Context, database, table string) ([]FieldSchema, error) {
	var response struct {
		Fields []FieldSchema `json:"fields"`
	}
	err := c.do(ctx, http.MethodGet, []string{"databases", database, "tables", table, "schema"}, nil, nil, &response)
	return response.Fields, err
}

// DropTable deletes a table and its samples. Deleting a missing table succeeds.
func (c *Client) DropTable(ctx context.Context, database, table string) error {
	return c.do(ctx, http.MethodDelete, []string{"databases", database, "tables", table}, nil, nil, nil)
}
