package etsdb

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"
)

func TestAdminSnapshots(t *testing.T) {
	snapshot := time.Date(2026, 12, 19, 8, 0, 0, 123456789, time.UTC)
	operations := map[string]OperationStats{
		"query": {RequestsTotal: 9007199254740993, ErrorsTotal: 2, Active: 3, CommittedRecordsTotal: 4, ReturnedRowsTotal: 5},
	}
	maintenance := map[string]MaintenanceStats{
		"compaction": {Running: true, Runs: 6, Errors: 1, LastStarted: snapshot},
	}
	tests := []struct {
		name string
		path string
		body string
		call func(*Client) (any, error)
		want any
	}{
		{
			name: "health", path: "/health", body: `{"status":"ok"}`,
			call: func(c *Client) (any, error) { return c.GetHealth(context.Background()) },
			want: &HealthStatus{Status: "ok"},
		},
		{
			name: "instance", path: "/stats",
			body: `{"run_id":"run-1","snapshot_at":"2026-12-19T08:00:00.123456789Z","uptime":"2h0m16.2501515s","databases":2,"deleting_databases":1,"lsm_bytes":9007199254740993,"value_log_bytes":9223372036854775807,"operations":{"query":{"requests_total":9007199254740993,"errors_total":2,"active":3,"committed_records_total":4,"returned_rows_total":5}},"maintenance":{"compaction":{"running":true,"runs":6,"errors":1,"last_started":"2026-12-19T08:00:00.123456789Z","last_finished":"0001-01-01T00:00:00Z"}},"future_field":true}`,
			call: func(c *Client) (any, error) { return c.GetStats(context.Background()) },
			want: &StoreStats{
				RunID: "run-1", SnapshotAt: snapshot, Uptime: "2h0m16.2501515s",
				Databases: 2, DeletingDatabases: 1, LSMBytes: 9007199254740993, ValueLogBytes: 9223372036854775807,
				Operations: operations, Maintenance: maintenance,
			},
		},
		{
			name: "database", path: "/databases/plant%2FA/stats",
			body: `{"id":18446744073709551615,"name":"plant/A","state":"active","run_id":"run-1","snapshot_at":"2026-12-19T08:00:00.123456789Z","storage":{"estimated_storage_bytes":18446744073709551615,"matched_ssts":7,"observed_at":"2026-12-19T08:00:00.123456789Z","valid":true},"operations":{"query":{"requests_total":9007199254740993,"errors_total":2,"active":3,"committed_records_total":4,"returned_rows_total":5}},"maintenance":{"compaction":{"running":true,"runs":6,"errors":1,"last_started":"2026-12-19T08:00:00.123456789Z","last_finished":"0001-01-01T00:00:00Z"}}}`,
			call: func(c *Client) (any, error) { return c.GetDatabaseStats(context.Background(), "plant/A") },
			want: &DatabaseStats{
				ID: 18446744073709551615, Name: "plant/A", State: "active", RunID: "run-1", SnapshotAt: snapshot,
				Storage:    DatabaseStorageStats{EstimatedStorageBytes: 18446744073709551615, MatchedSSTs: 7, ObservedAt: snapshot, Valid: true},
				Operations: operations, Maintenance: maintenance,
			},
		},
		{
			name: "monitoring disabled", path: "/monitoring",
			body: `{"enabled":false,"interval":"10s","retention":"168h0m0s"}`,
			call: func(c *Client) (any, error) { return c.GetMonitoringConfig(context.Background()) },
			want: &MonitoringConfig{Enabled: false, Interval: "10s", Retention: "168h0m0s"},
		},
		{
			name: "monitoring enabled", path: "/monitoring",
			body: `{"enabled":true,"interval":"1s","retention":"24h0m0s"}`,
			call: func(c *Client) (any, error) { return c.GetMonitoringConfig(context.Background()) },
			want: &MonitoringConfig{Enabled: true, Interval: "1s", Retention: "24h0m0s"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.EscapedPath() != "/proxy/etsdb/api/v1"+test.path || r.URL.RawQuery != "" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
				}
				username, password, ok := r.BasicAuth()
				if !ok || username != "reader" || password != "secret" {
					t.Error("missing basic authentication")
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprint(w, test.body)
			}))
			defer server.Close()
			client, err := NewClient(Config{BaseURL: server.URL + "/proxy/", Username: "reader", Password: "secret"})
			if err != nil {
				t.Fatal(err)
			}
			got, err := test.call(client)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("response = %#v, want %#v", got, test.want)
			}
		})
	}
}

func TestDatabaseStatsEscapesNames(t *testing.T) {
	for name, escaped := range map[string]string{".": "%2E", "..": "%2E%2E", "工厂/A?": "%E5%B7%A5%E5%8E%82%2FA%3F"} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if got, want := r.URL.EscapedPath(), "/etsdb/api/v1/databases/"+escaped+"/stats"; got != want {
					t.Errorf("path = %q, want %q", got, want)
				}
				_, _ = fmt.Fprint(w, `{}`)
			}))
			defer server.Close()
			client, err := NewClient(Config{BaseURL: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.GetDatabaseStats(context.Background(), name); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAdminErrors(t *testing.T) {
	calls := map[string]func(*Client, context.Context) (any, error){
		"health":     func(c *Client, ctx context.Context) (any, error) { return c.GetHealth(ctx) },
		"instance":   func(c *Client, ctx context.Context) (any, error) { return c.GetStats(ctx) },
		"database":   func(c *Client, ctx context.Context) (any, error) { return c.GetDatabaseStats(ctx, "db") },
		"monitoring": func(c *Client, ctx context.Context) (any, error) { return c.GetMonitoringConfig(ctx) },
	}
	for name, call := range calls {
		for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, http.StatusServiceUnavailable} {
			t.Run(fmt.Sprintf("%s/%d", name, status), func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(status)
					_, _ = fmt.Fprint(w, `{"error":{"code":"unavailable","message":"endpoint unavailable"}}`)
				}))
				defer server.Close()
				client, err := NewClient(Config{BaseURL: server.URL})
				if err != nil {
					t.Fatal(err)
				}
				result, err := call(client, context.Background())
				var apiErr *APIError
				if !errors.As(err, &apiErr) || apiErr.StatusCode != status || apiErr.Code != "unavailable" || apiErr.Message != "endpoint unavailable" {
					t.Fatalf("error = %#v, want APIError with status %d", err, status)
				}
				if !reflect.ValueOf(result).IsNil() {
					t.Fatalf("result = %#v, want nil on error", result)
				}
			})
		}
		t.Run(name+"/malformed", func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = fmt.Fprint(w, `{"invalid":`)
			}))
			defer server.Close()
			client, err := NewClient(Config{BaseURL: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			result, err := call(client, context.Background())
			if err == nil || !reflect.ValueOf(result).IsNil() {
				t.Fatalf("result = %#v, error = %v, want nil and decode error", result, err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if _, err := call(client, ctx); !errors.Is(err, context.Canceled) {
				t.Fatalf("error = %v, want context.Canceled", err)
			}
		})
	}
}

func TestHealthCompatibility(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		wantStatus string
		wantError  bool
	}{
		{name: "healthy", body: `{"status":"ok"}`, wantStatus: "ok"},
		{name: "degraded", body: `{"status":"degraded"}`, wantStatus: "degraded"},
		{name: "malformed", body: `{"status":`, wantError: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = fmt.Fprint(w, test.body)
			}))
			defer server.Close()
			client, err := NewClient(Config{BaseURL: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			status, detailErr := client.GetHealth(context.Background())
			healthErr := client.Health(context.Background())
			if (detailErr != nil) != test.wantError {
				t.Fatalf("GetHealth error = %v, want error = %v", detailErr, test.wantError)
			}
			if (healthErr != nil) != test.wantError {
				t.Fatalf("Health error = %v, want error = %v", healthErr, test.wantError)
			}
			if test.wantError {
				if status != nil {
					t.Fatalf("GetHealth status = %#v, want nil on error", status)
				}
				return
			}
			if status == nil || status.Status != test.wantStatus {
				t.Fatalf("GetHealth status = %#v, want %q", status, test.wantStatus)
			}
		})
	}
}
