package etsdb

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"
)

// PermissionOptions selects the instance, database, or table permission scope.
// Leave both fields empty to query instance permissions.
type PermissionOptions struct {
	Database string
	Table    string
}

// TruncateRequest removes samples from all tables or an explicit table list.
// Set exactly one of AllTables and Tables. Nil time bounds are unbounded.
type TruncateRequest struct {
	AllTables bool       `json:"all_tables"`
	Tables    []string   `json:"tables,omitempty"`
	Since     *time.Time `json:"since,omitempty"`
	Until     *time.Time `json:"until,omitempty"`
}

// CompactionTask describes a manual compaction operation.
// State is running, succeeded, or failed. ErrorCode describes a failed task.
type CompactionTask struct {
	ID        string `json:"id"`
	State     string `json:"state"`
	ErrorCode string `json:"error_code,omitempty"`
}

// SetMonitoringConfig updates persisted internal metric sampling configuration.
func (c *Client) SetMonitoringConfig(ctx context.Context, config MonitoringConfig) error {
	return c.do(ctx, http.MethodPut, []string{"monitoring"}, nil, config, nil)
}

// GetPermissions returns allowed action names for the requested scope.
func (c *Client) GetPermissions(ctx context.Context, options PermissionOptions) ([]string, error) {
	if options.Table != "" && options.Database == "" {
		return nil, errors.New("etsdb: a table permission scope requires a database")
	}
	query := make(url.Values)
	if options.Database != "" {
		query.Set("database", options.Database)
	}
	if options.Table != "" {
		query.Set("table", options.Table)
	}
	var response struct {
		Actions []string `json:"actions"`
	}
	if err := c.do(ctx, http.MethodGet, []string{"permissions"}, query, nil, &response); err != nil {
		return nil, err
	}
	return response.Actions, nil
}

// Truncate removes samples from the selected tables and time range.
func (c *Client) Truncate(ctx context.Context, database string, request TruncateRequest) error {
	if request.AllTables == (len(request.Tables) != 0) {
		return errors.New("etsdb: specify all tables or a nonempty table list")
	}
	for _, table := range request.Tables {
		if table == "" {
			return errors.New("etsdb: truncate table name is required")
		}
	}
	if request.Since != nil && request.Until != nil && !request.Since.Before(*request.Until) {
		return errors.New("etsdb: truncate since must precede until")
	}
	return c.do(ctx, http.MethodPost, []string{"databases", database, "truncate"}, nil, request, nil)
}

// StartCompaction starts a server-side task. Canceling ctx only cancels this request.
func (c *Client) StartCompaction(ctx context.Context, database string) (*CompactionTask, error) {
	var response CompactionTask
	if err := c.do(ctx, http.MethodPost, []string{"databases", database, "compact"}, nil, nil, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

// GetCompaction returns the current status of a manual compaction task.
func (c *Client) GetCompaction(ctx context.Context, database, taskID string) (*CompactionTask, error) {
	var response CompactionTask
	if err := c.do(ctx, http.MethodGet, []string{"databases", database, "compact", taskID}, nil, nil, &response); err != nil {
		return nil, err
	}
	return &response, nil
}
