package etsdb

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type wrappedDefaultTransport struct {
	http.RoundTripper
}

func TestCustomDefaultTransport(t *testing.T) {
	original := http.DefaultTransport
	http.DefaultTransport = wrappedDefaultTransport{original}
	t.Cleanup(func() { http.DefaultTransport = original })

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintln(w, `{"status":"ok"}`)
	}))
	defer server.Close()
	client, err := NewClient(Config{BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	if client.httpClient.Transport != http.DefaultTransport {
		t.Fatal("custom default transport was not preserved")
	}
	if err := client.Health(context.Background()); err != nil {
		t.Fatal(err)
	}

	if client, err := NewClient(Config{BaseURL: server.URL, InsecureSkipVerify: true}); err == nil || client != nil {
		t.Fatalf("unsupported TLS override: client=%v err=%v", client, err)
	}
	customClient := server.Client()
	if client, err := NewClient(Config{BaseURL: server.URL, HTTPClient: customClient, InsecureSkipVerify: true}); err != nil || client.httpClient != customClient {
		t.Fatalf("explicit HTTP client: client=%v err=%v", client, err)
	}
}

func TestDefaultTransportTLSConfigIsCloned(t *testing.T) {
	original := http.DefaultTransport
	transport := original.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{ServerName: "etsdb.example", MinVersion: tls.VersionTLS12}
	http.DefaultTransport = transport
	t.Cleanup(func() { http.DefaultTransport = original })
	client, err := NewClient(Config{BaseURL: "https://etsdb.example", InsecureSkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	cloned := client.httpClient.Transport.(*http.Transport)
	if cloned == transport || cloned.TLSClientConfig == transport.TLSClientConfig {
		t.Fatal("default transport or TLS config was shared")
	}
	if !cloned.TLSClientConfig.InsecureSkipVerify || cloned.TLSClientConfig.ServerName != "etsdb.example" || cloned.TLSClientConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("TLS settings not preserved: %+v", cloned.TLSClientConfig)
	}
	if transport.TLSClientConfig.InsecureSkipVerify {
		t.Fatal("default TLS settings were mutated")
	}
}

func TestWriteEscapesDatabaseAndUsesBearerToken(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got, want := r.URL.EscapedPath(), "/etsdb/api/v1/databases/plant%2FA/write"; got != want {
			t.Errorf("path = %q, want %q", got, want)
		}
		if got, want := r.Header.Get("Authorization"), "Bearer secret"; got != want {
			t.Errorf("authorization = %q, want %q", got, want)
		}
		if got, want := r.Header.Get("Content-Type"), "application/json"; got != want {
			t.Errorf("content type = %q, want %q", got, want)
		}
		var body struct {
			Timestamp string `json:"timestamp"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request body: %v", err)
		} else if got, want := body.Timestamp, "2026-04-08T08:00:00+08:00"; got != want {
			t.Errorf("timestamp = %q, want %q", got, want)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client, err := NewClient(Config{BaseURL: server.URL, BearerToken: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	err = client.Write(context.Background(), "plant/A", Point{
		Table:     "temperature",
		Timestamp: timePointer(time.Date(2026, 4, 8, 8, 0, 0, 0, time.FixedZone("UTC+8", 8*60*60))),
		Fields:    map[string]any{"value": 42},
	})
	if err != nil {
		t.Fatal(err)
	}
}

func timePointer(value time.Time) *time.Time { return &value }

func TestQueryDecodesJSONNumbersWithoutLosingPrecision(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Since string `json:"since"`
			Until string `json:"until"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode query request: %v", err)
		} else {
			if request.Since != "2026-04-08T08:00:00+08:00" || request.Until != "2026-04-08T09:00:00+08:00" {
				t.Errorf("query bounds = %q to %q", request.Since, request.Until)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintln(w, `{"series":[{"table":"t","series_id":"s","columns":["time","n"],"values":[["2026-01-01T00:00:00Z",9007199254740993]]}]}`)
	}))
	defer server.Close()
	client, err := NewClient(Config{BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	since := time.Date(2026, 4, 8, 8, 0, 0, 0, time.FixedZone("UTC+8", 8*60*60))
	until := since.Add(time.Hour)
	result, err := client.Query(context.Background(), "db", QueryRequest{Table: "t", Since: &since, Until: &until})
	if err != nil {
		t.Fatal(err)
	}
	got, ok := result.Series[0].Values[0][1].(json.Number)
	if !ok || got.String() != "9007199254740993" {
		t.Fatalf("value = %#v, want exact json.Number", result.Series[0].Values[0][1])
	}
}

func TestQueryStreamRequiresEndFrame(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got, want := r.Header.Get("Accept"), "application/x-ndjson"; got != want {
			t.Errorf("accept = %q, want %q", got, want)
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = fmt.Fprintln(w, `{"type":"series","table":"t","series_id":"s","columns":["time","n"]}`)
		_, _ = fmt.Fprintln(w, `{"type":"rows","values":[["2026-01-01T00:00:00Z",7]]}`)
	}))
	defer server.Close()
	client, err := NewClient(Config{BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	err = client.QueryStream(context.Background(), "db", QueryRequest{Table: "t"}, func(series SeriesInfo, values [][]any) error {
		if series.Table != "t" || len(values) != 1 {
			t.Fatalf("unexpected frame: %#v, %#v", series, values)
		}
		rows += len(values)
		return nil
	})
	if !errors.Is(err, ErrIncompleteStream) {
		t.Fatalf("error = %v, want ErrIncompleteStream", err)
	}
	if rows != 1 {
		t.Fatalf("consumed rows = %d, want 1", rows)
	}
}

func TestQueryStreamConsumesEndFrame(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = fmt.Fprintln(w, `{"type":"series","table":"t","series_id":"s","columns":["time","n"]}`)
		_, _ = fmt.Fprintln(w, `{"type":"rows","values":[["2026-01-01T00:00:00Z",7]]}`)
		_, _ = fmt.Fprintln(w, `{"type":"end"}`)
	}))
	defer server.Close()
	client, err := NewClient(Config{BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	err = client.QueryStream(context.Background(), "db", QueryRequest{Table: "t"}, func(series SeriesInfo, values [][]any) error {
		rows += len(values)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("consumed rows = %d, want 1", rows)
	}
}

func TestQueryStreamReturnsAtEndFrameBeforeConnectionCloses(t *testing.T) {
	responseSent := make(chan struct{})
	finishHandler := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = fmt.Fprintln(w, `{"type":"end"}`)
		w.(http.Flusher).Flush()
		close(responseSent)
		<-finishHandler
	}))
	defer func() {
		close(finishHandler)
		server.Close()
	}()
	client, err := NewClient(Config{BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- client.QueryStream(context.Background(), "db", QueryRequest{Table: "t"}, func(SeriesInfo, [][]any) error {
			return nil
		})
	}()
	<-responseSent
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("QueryStream waited for the HTTP connection to close after end frame")
	}
}

func TestAPIErrorPreservesCodeAndStatus(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = fmt.Fprintln(w, `{"error":{"code":"field_type_conflict","message":"field type changed"}}`)
	}))
	defer server.Close()
	client, err := NewClient(Config{BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	err = client.Write(context.Background(), "db", Point{Table: "t", Fields: map[string]any{"x": 1}})
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error type = %T, want *APIError", err)
	}
	if apiErr.StatusCode != http.StatusConflict || apiErr.Code != "field_type_conflict" || !strings.Contains(apiErr.Error(), "field type changed") {
		t.Fatalf("unexpected API error: %#v", apiErr)
	}
}

func TestTimeoutWithCustomHTTPClientDoesNotMutateIt(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer server.Close()
	httpClient := &http.Client{Timeout: 5 * time.Second}
	client, err := NewClient(Config{BaseURL: server.URL, HTTPClient: httpClient, Timeout: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if httpClient.Timeout != 5*time.Second {
		t.Fatalf("custom HTTP client timeout mutated to %s", httpClient.Timeout)
	}
	err = client.Health(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context deadline exceeded", err)
	}
}

func TestInsecureSkipVerifyOption(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintln(w, `{"status":"ok"}`)
	}))
	defer server.Close()

	client, err := NewClient(Config{BaseURL: server.URL, InsecureSkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Health(context.Background()); err != nil {
		t.Fatalf("Health with InsecureSkipVerify: %v", err)
	}

	verifiedClient, err := NewClient(Config{BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	if err := verifiedClient.Health(context.Background()); err == nil {
		t.Fatal("Health succeeded with an untrusted certificate and verification enabled")
	}
}
