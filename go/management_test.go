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
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestManagementRequests(t *testing.T) {
	since := time.Date(2026, 12, 19, 8, 0, 0, 123, time.FixedZone("UTC+8", 8*60*60))
	until := since.Add(time.Hour)
	tests := []struct {
		name, method, path, query, body, response string
		status                                    int
		call                                      func(*Client) (any, error)
		want                                      any
	}{
		{name: "monitoring", method: "PUT", path: "/monitoring", body: `{"enabled":false,"interval":"10s","retention":"168h"}`, status: 204,
			call: func(c *Client) (any, error) {
				return nil, c.SetMonitoringConfig(context.Background(), MonitoringConfig{Interval: "10s", Retention: "168h"})
			}},
		{name: "instance permissions", method: "GET", path: "/permissions", response: `{"actions":["database.list"]}`, status: 200,
			call: func(c *Client) (any, error) { return c.GetPermissions(context.Background(), PermissionOptions{}) }, want: []string{"database.list"}},
		{name: "database permissions", method: "GET", path: "/permissions", query: "database=plant%2FA", response: `{"actions":[]}`, status: 200,
			call: func(c *Client) (any, error) {
				return c.GetPermissions(context.Background(), PermissionOptions{Database: "plant/A"})
			}, want: []string{}},
		{name: "table permissions", method: "GET", path: "/permissions", query: "database=plant%2FA&table=%E6%B8%A9%E5%BA%A6%2F1", response: `{"actions":["data.read"]}`, status: 200,
			call: func(c *Client) (any, error) {
				return c.GetPermissions(context.Background(), PermissionOptions{Database: "plant/A", Table: "温度/1"})
			}, want: []string{"data.read"}},
		{name: "truncate all", method: "POST", path: "/databases/plant%2FA/truncate", body: `{"all_tables":true}`, status: 204,
			call: func(c *Client) (any, error) {
				return nil, c.Truncate(context.Background(), "plant/A", TruncateRequest{AllTables: true})
			}},
		{name: "truncate selected", method: "POST", path: "/databases/plant%2FA/truncate", body: `{"all_tables":false,"tables":["温度/1"],"since":"2026-12-19T08:00:00.000000123+08:00","until":"2026-12-19T09:00:00.000000123+08:00"}`, status: 204,
			call: func(c *Client) (any, error) {
				return nil, c.Truncate(context.Background(), "plant/A", TruncateRequest{Tables: []string{"温度/1"}, Since: &since, Until: &until})
			}},
		{name: "start compaction", method: "POST", path: "/databases/plant%2FA/compact", response: `{"id":"18446744073709551615","state":"running"}`, status: 202,
			call: func(c *Client) (any, error) { return c.StartCompaction(context.Background(), "plant/A") }, want: &CompactionTask{ID: "18446744073709551615", State: "running"}},
		{name: "compaction status", method: "GET", path: "/databases/plant%2FA/compact/7", response: `{"id":"7","state":"failed","error_code":"internal"}`, status: 200,
			call: func(c *Client) (any, error) { return c.GetCompaction(context.Background(), "plant/A", "7") }, want: &CompactionTask{ID: "7", State: "failed", ErrorCode: "internal"}},
		{name: "start full backup", method: "POST", path: "/databases/plant%2FA/backups", body: `{}`, response: `{"backup_id":"b1","database":"plant/A","kind":"full","state":"running"}`, status: 202,
			call: func(c *Client) (any, error) { return c.StartBackup(context.Background(), "plant/A", BackupRequest{}) }, want: &BackupTask{ID: "b1", Database: "plant/A", Kind: "full", State: "running"}},
		{name: "start incremental backup", method: "POST", path: "/databases/plant%2FA/backups", body: `{"kind":"incremental","base_backup_id":"b1","chainable":true}`, response: `{"backup_id":"b2","database":"plant/A","kind":"incremental","base_backup_id":"b1","chainable":true,"state":"running"}`, status: 202,
			call: func(c *Client) (any, error) {
				return c.StartBackup(context.Background(), "plant/A", BackupRequest{Kind: "incremental", BaseBackupID: "b1", Chainable: true})
			}, want: &BackupTask{ID: "b2", Database: "plant/A", Kind: "incremental", BaseBackupID: "b1", Chainable: true, State: "running"}},
		{name: "backup status", method: "GET", path: "/databases/plant%2FA/backups/b%2F1", response: `{"backup_id":"b/1","database":"plant/A","kind":"full","state":"succeeded","size_bytes":9007199254740993,"expires_at":"2026-12-19T09:00:00Z","download":"/file"}`, status: 200,
			call: func(c *Client) (any, error) { return c.GetBackup(context.Background(), "plant/A", "b/1") }, want: &BackupTask{ID: "b/1", Database: "plant/A", Kind: "full", State: "succeeded", SizeBytes: 9007199254740993, ExpiresAt: timePointer(time.Date(2026, 12, 19, 9, 0, 0, 0, time.UTC)), Download: "/file"}},
		{name: "backup list", method: "GET", path: "/databases/plant%2FA/backups", response: `{"backups":[{"backup_id":"b2","database":"plant/A","kind":"full","state":"running","created_at":"2026-12-19T08:01:00Z"},{"backup_id":"b1","database":"plant/A","kind":"full","state":"succeeded","created_at":"2026-12-19T08:00:00.123456789Z","completed_at":"2026-12-19T08:00:01Z","expires_at":"2026-12-19T09:00:01Z","size_bytes":9007199254740993,"download":"/file"}]}`, status: 200,
			call: func(c *Client) (any, error) { return c.ListBackups(context.Background(), "plant/A") },
			want: []BackupTask{
				{ID: "b2", Database: "plant/A", Kind: "full", State: "running", CreatedAt: time.Date(2026, 12, 19, 8, 1, 0, 0, time.UTC)},
				{ID: "b1", Database: "plant/A", Kind: "full", State: "succeeded", CreatedAt: time.Date(2026, 12, 19, 8, 0, 0, 123456789, time.UTC), CompletedAt: timePointer(time.Date(2026, 12, 19, 8, 0, 1, 0, time.UTC)), ExpiresAt: timePointer(time.Date(2026, 12, 19, 9, 0, 1, 0, time.UTC)), SizeBytes: 9007199254740993, Download: "/file"},
			}},
		{name: "empty backup list", method: "GET", path: "/databases/plant%2FA/backups", response: `{"backups":[]}`, status: 200,
			call: func(c *Client) (any, error) { return c.ListBackups(context.Background(), "plant/A") }, want: []BackupTask{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != test.method || r.URL.EscapedPath() != "/proxy/etsdb/api/v1"+test.path || r.URL.RawQuery != test.query {
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
				}
				if r.Header.Get("Authorization") != "Bearer token" {
					t.Error("missing bearer token")
				}
				body, _ := io.ReadAll(r.Body)
				if test.body != "" {
					var got, want any
					if json.Unmarshal(body, &got) != nil || json.Unmarshal([]byte(test.body), &want) != nil || !reflect.DeepEqual(got, want) {
						t.Errorf("body = %s, want %s", body, test.body)
					}
					if r.Header.Get("Content-Type") != "application/json" {
						t.Error("wrong content type")
					}
				} else if len(body) != 0 {
					t.Errorf("unexpected body %s", body)
				}
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, test.response)
			}))
			defer server.Close()
			client, err := NewClient(Config{BaseURL: server.URL + "/proxy", BearerToken: "token"})
			if err != nil {
				t.Fatal(err)
			}
			got, err := test.call(client)
			if err != nil || !reflect.DeepEqual(got, test.want) {
				t.Fatalf("result = %#v, error = %v, want %#v", got, err, test.want)
			}
		})
	}
}

func managementCalls(ctx context.Context) map[string]func(*Client) error {
	return map[string]func(*Client) error{
		"monitoring":        func(c *Client) error { return c.SetMonitoringConfig(ctx, MonitoringConfig{}) },
		"permissions":       func(c *Client) error { _, err := c.GetPermissions(ctx, PermissionOptions{}); return err },
		"truncate":          func(c *Client) error { return c.Truncate(ctx, "db", TruncateRequest{AllTables: true}) },
		"start compaction":  func(c *Client) error { _, err := c.StartCompaction(ctx, "db"); return err },
		"compaction status": func(c *Client) error { _, err := c.GetCompaction(ctx, "db", "1"); return err },
		"start backup":      func(c *Client) error { _, err := c.StartBackup(ctx, "db", BackupRequest{}); return err },
		"backup status":     func(c *Client) error { _, err := c.GetBackup(ctx, "db", "b"); return err },
		"backup list":       func(c *Client) error { _, err := c.ListBackups(ctx, "db"); return err },
		"direct backup":     func(c *Client) error { _, err := c.Backup(ctx, "db", io.Discard); return err },
		"backup file info":  func(c *Client) error { _, err := c.GetBackupFileInfo(ctx, "db", "b"); return err },
		"download": func(c *Client) error {
			_, err := c.DownloadBackup(ctx, "db", "b", io.Discard, BackupDownloadOptions{})
			return err
		},
		"restore": func(c *Client) error { return c.Restore(ctx, "db", strings.NewReader("backup")) },
		"start upload": func(c *Client) error {
			_, err := c.StartRestoreUpload(ctx, "db", RestoreUploadRequest{SizeBytes: 6})
			return err
		},
		"upload status": func(c *Client) error { _, err := c.GetRestoreUpload(ctx, "db", "u"); return err },
		"append upload": func(c *Client) error {
			_, err := c.AppendRestoreUpload(ctx, "db", "u", 0, strings.NewReader("backup"))
			return err
		},
		"complete upload": func(c *Client) error { _, err := c.CompleteRestoreUpload(ctx, "db", "u"); return err },
		"cancel upload":   func(c *Client) error { return c.CancelRestoreUpload(ctx, "db", "u") },
	}
}

func TestManagementErrorsAndCancellation(t *testing.T) {
	for _, status := range []int{401, 403, 404, 409, 413, 500} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				w.WriteHeader(status)
				_, _ = io.WriteString(w, `{"error":{"code":"rejected","message":"request rejected"}}`)
			}))
			defer server.Close()
			client, _ := NewClient(Config{BaseURL: server.URL})
			for name, call := range managementCalls(context.Background()) {
				t.Run(name, func(t *testing.T) {
					before := requests.Load()
					err := call(client)
					var apiErr *APIError
					if !errors.As(err, &apiErr) || apiErr.StatusCode != status {
						t.Fatalf("error = %v", err)
					}
					if name != "backup file info" && name != "upload status" && (apiErr.Code != "rejected" || apiErr.Message != "request rejected") {
						t.Fatalf("API error = %#v", apiErr)
					}
					if requests.Load() != before+1 {
						t.Fatal("request retried")
					}
				})
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			before := requests.Load()
			for name, call := range managementCalls(ctx) {
				if err := call(client); !errors.Is(err, context.Canceled) {
					t.Errorf("%s: %v", name, err)
				}
			}
			if requests.Load() != before {
				t.Fatal("canceled requests reached server")
			}
		})
	}
}

func TestManagementValidationBeforeRequest(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests.Add(1); w.WriteHeader(500) }))
	defer server.Close()
	client, _ := NewClient(Config{BaseURL: server.URL})
	ctx := context.Background()
	now := time.Now()
	calls := []func() error{
		func() error { _, err := client.GetPermissions(ctx, PermissionOptions{Table: "t"}); return err },
		func() error { return client.Truncate(ctx, "db", TruncateRequest{}) },
		func() error {
			return client.Truncate(ctx, "db", TruncateRequest{AllTables: true, Tables: []string{"t"}})
		},
		func() error { return client.Truncate(ctx, "db", TruncateRequest{Tables: []string{""}}) },
		func() error {
			return client.Truncate(ctx, "db", TruncateRequest{AllTables: true, Since: &now, Until: &now})
		},
		func() error { _, err := client.Backup(ctx, "db", nil); return err },
		func() error {
			_, err := client.DownloadBackup(ctx, "db", "b", io.Discard, BackupDownloadOptions{Offset: -1})
			return err
		},
		func() error { return client.Restore(ctx, "db", nil) },
		func() error { _, err := client.StartRestoreUpload(ctx, "db", RestoreUploadRequest{}); return err },
		func() error {
			_, err := client.StartRestoreUpload(ctx, "db", RestoreUploadRequest{SizeBytes: 3, PartSizes: []int64{2, 2}})
			return err
		},
		func() error {
			_, err := client.StartRestoreUpload(ctx, "db", RestoreUploadRequest{SizeBytes: 3, PartSizes: []int64{0, 3}})
			return err
		},
		func() error {
			_, err := client.StartRestoreUpload(ctx, "db", RestoreUploadRequest{SizeBytes: 3, PartSizes: []int64{2}})
			return err
		},
		func() error {
			_, err := client.AppendRestoreUpload(ctx, "db", "u", -1, strings.NewReader("x"))
			return err
		},
		func() error { _, err := client.AppendRestoreUpload(ctx, "db", "u", 0, nil); return err },
	}
	for i, call := range calls {
		if call() == nil {
			t.Errorf("call %d should fail", i)
		}
	}
	if requests.Load() != 0 {
		t.Fatalf("invalid inputs made %d requests", requests.Load())
	}
}
