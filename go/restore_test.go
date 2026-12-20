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
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func uploadResponseHeaders(w http.ResponseWriter, offset, state string) {
	w.Header().Set("Upload-Offset", offset)
	w.Header().Set("Upload-Length", "6")
	w.Header().Set("Upload-Expires", "Sat, 19 Dec 2026 09:00:00 GMT")
	w.Header().Set("Upload-State", state)
}

func TestRestoreUploadLifecycle(t *testing.T) {
	step := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer token" {
			t.Error("missing token")
		}
		prefix := "/proxy/etsdb/api/v1/databases/plant%2FA/restore"
		step++
		switch step {
		case 1:
			if r.Method != "POST" || r.URL.EscapedPath() != prefix || r.Header.Get("Content-Type") != "application/octet-stream" {
				t.Errorf("direct restore = %s %s", r.Method, r.URL)
			}
			body, _ := io.ReadAll(r.Body)
			if string(body) != "backup" {
				t.Errorf("body=%q", body)
			}
			w.WriteHeader(201)
		case 2:
			if r.Method != "POST" || r.URL.EscapedPath() != prefix+"/uploads" || r.Header.Get("Content-Type") != "application/json" {
				t.Errorf("start = %s %s", r.Method, r.URL)
			}
			var request RestoreUploadRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.SizeBytes != 6 || !reflect.DeepEqual(request.PartSizes, []int64{2, 4}) {
				t.Errorf("request=%+v err=%v", request, err)
			}
			w.Header().Set("Location", "/etsdb/api/v1/databases/plant%2FA/restore/uploads/u1")
			uploadResponseHeaders(w, "0", "uploading")
			w.WriteHeader(201)
		case 3:
			if r.Method != "HEAD" || r.URL.EscapedPath() != prefix+"/uploads/u1" {
				t.Errorf("status=%s %s", r.Method, r.URL)
			}
			uploadResponseHeaders(w, "0", "uploading")
			w.WriteHeader(204)
		case 4, 5:
			if r.Method != "PATCH" || r.URL.EscapedPath() != prefix+"/uploads/u1" || r.Header.Get("Content-Type") != "application/octet-stream" {
				t.Errorf("append=%s %s", r.Method, r.URL)
			}
			body, _ := io.ReadAll(r.Body)
			if step == 4 {
				if string(body) != "ba" || r.Header.Get("Upload-Offset") != "0" {
					t.Errorf("first chunk=%q %v", body, r.Header)
				}
				uploadResponseHeaders(w, "2", "uploading")
			} else {
				if string(body) != "ckup" || r.Header.Get("Upload-Offset") != "2" {
					t.Errorf("second chunk=%q %v", body, r.Header)
				}
				uploadResponseHeaders(w, "6", "uploading")
			}
			w.WriteHeader(204)
		case 6, 7:
			if r.Method != "POST" || r.URL.EscapedPath() != prefix+"/uploads/u1/complete" {
				t.Errorf("complete=%s %s", r.Method, r.URL)
			}
			uploadResponseHeaders(w, "6", "restored")
			w.WriteHeader(201)
		case 8:
			if r.Method != "DELETE" || r.URL.EscapedPath() != prefix+"/uploads/u1" {
				t.Errorf("cancel=%s %s", r.Method, r.URL)
			}
			w.WriteHeader(204)
		default:
			t.Error("unexpected extra request")
		}
	}))
	defer server.Close()
	client, _ := NewClient(Config{BaseURL: server.URL + "/proxy", BearerToken: "token"})
	ctx := context.Background()
	if err := client.Restore(ctx, "plant/A", strings.NewReader("backup")); err != nil {
		t.Fatal(err)
	}
	upload, err := client.StartRestoreUpload(ctx, "plant/A", RestoreUploadRequest{SizeBytes: 6, PartSizes: []int64{2, 4}})
	if err != nil {
		t.Fatal(err)
	}
	if upload.ID != "u1" || upload.Offset != 0 || upload.SizeBytes != 6 || upload.State != "uploading" || !upload.ExpiresAt.Equal(time.Date(2026, 12, 19, 9, 0, 0, 0, time.UTC)) {
		t.Fatalf("upload=%+v", upload)
	}
	if _, err := client.GetRestoreUpload(ctx, "plant/A", upload.ID); err != nil {
		t.Fatal(err)
	}
	upload, err = client.AppendRestoreUpload(ctx, "plant/A", upload.ID, 0, strings.NewReader("ba"))
	if err != nil || upload.Offset != 2 {
		t.Fatalf("first append=%+v %v", upload, err)
	}
	upload, err = client.AppendRestoreUpload(ctx, "plant/A", upload.ID, upload.Offset, strings.NewReader("ckup"))
	if err != nil || upload.Offset != 6 {
		t.Fatalf("second append=%+v %v", upload, err)
	}
	for range 2 {
		upload, err = client.CompleteRestoreUpload(ctx, "plant/A", upload.ID)
		if err != nil || upload.State != "restored" {
			t.Fatalf("complete=%+v %v", upload, err)
		}
	}
	if err := client.CancelRestoreUpload(ctx, "plant/A", upload.ID); err != nil {
		t.Fatal(err)
	}
	if step != 8 {
		t.Fatalf("steps=%d", step)
	}
}

func TestRestoreRejectsMalformedHeaders(t *testing.T) {
	for _, key := range []string{"Location", "Upload-Offset", "Upload-Length", "Upload-Expires", "Upload-State"} {
		t.Run(key, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				uploadResponseHeaders(w, "0", "uploading")
				w.Header().Set("Location", "/etsdb/api/v1/databases/db/restore/uploads/u1")
				w.Header().Del(key)
				w.WriteHeader(201)
			}))
			defer server.Close()
			client, _ := NewClient(Config{BaseURL: server.URL})
			result, err := client.StartRestoreUpload(context.Background(), "db", RestoreUploadRequest{SizeBytes: 6})
			if err == nil || result != nil {
				t.Fatalf("result=%+v err=%v", result, err)
			}
		})
	}
}

type trackedRestoreReader struct {
	io.Reader
	closed bool
}

func (r *trackedRestoreReader) Close() error { r.closed = true; return nil }

func TestRestoreKeepsCallerReaderOpen(t *testing.T) {
	for _, operation := range []string{"restore", "append"} {
		t.Run(operation, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if r.Method == http.MethodPatch {
					uploadResponseHeaders(w, "6", "uploading")
					w.WriteHeader(http.StatusNoContent)
					return
				}
				w.WriteHeader(http.StatusCreated)
			}))
			defer server.Close()
			client, _ := NewClient(Config{BaseURL: server.URL, Timeout: time.Second})
			source := &trackedRestoreReader{Reader: strings.NewReader("backup")}
			var err error
			if operation == "restore" {
				err = client.Restore(context.Background(), "db", source)
			} else {
				_, err = client.AppendRestoreUpload(context.Background(), "db", "u1", 0, source)
			}
			if err != nil {
				t.Fatal(err)
			}
			if source.closed {
				t.Fatal("caller reader was closed")
			}
		})
	}
}

type blockedUploadReader struct {
	*io.PipeReader
	started  chan struct{}
	once     sync.Once
	closes   atomic.Int32
	returned chan struct{}
}

func (r *blockedUploadReader) Read(p []byte) (int, error) {
	if r.returned != nil {
		defer close(r.returned)
	}
	r.once.Do(func() { close(r.started) })
	return r.PipeReader.Read(p)
}

func TestUploadInterruptsReaderOnEarlyResponse(t *testing.T) {
	for _, operation := range []string{"restore", "append"} {
		for _, status := range []int{http.StatusForbidden, http.StatusConflict, http.StatusRequestEntityTooLarge, 0} {
			t.Run(fmt.Sprintf("%s/%d", operation, status), func(t *testing.T) {
				reader, writer := io.Pipe()
				source := &blockedUploadReader{PipeReader: reader, started: make(chan struct{}), returned: make(chan struct{})}
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					select {
					case <-source.started:
					case <-r.Context().Done():
						return
					}
					if status == 0 {
						conn, _, err := w.(http.Hijacker).Hijack()
						if err != nil {
							t.Error(err)
							return
						}
						_ = conn.Close()
						return
					}
					w.Header().Set("Connection", "close")
					w.WriteHeader(status)
					w.(http.Flusher).Flush()
				}))
				t.Cleanup(func() {
					_ = reader.Close()
					_ = writer.Close()
					server.Close()
				})
				client, err := NewClient(Config{BaseURL: server.URL, Timeout: 3 * time.Second})
				if err != nil {
					t.Fatal(err)
				}
				if operation == "restore" {
					err = client.Restore(context.Background(), "db", source)
				} else {
					_, err = client.AppendRestoreUpload(context.Background(), "db", "upload", 0, source)
				}
				if err == nil || errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected early failure, got %v", err)
				}
				if status != 0 {
					var apiErr *APIError
					if !errors.As(err, &apiErr) || apiErr.StatusCode != status {
						t.Fatalf("API error = %v, want status %d", err, status)
					}
				}
				if got := source.closes.Load(); got != 1 {
					t.Fatalf("source Close calls = %d, want 1 before return", got)
				}
				select {
				case <-source.returned:
				case <-time.After(time.Second):
					t.Fatal("upload reader remained blocked after request failure")
				}
			})
		}
	}
}

func (r *blockedUploadReader) Close() error {
	r.closes.Add(1)
	return r.PipeReader.Close()
}

func TestUploadInterruptsBlockedReader(t *testing.T) {
	for _, operation := range []string{"restore", "append"} {
		for _, cause := range []string{"cancel", "config timeout", "HTTP client timeout"} {
			t.Run(operation+"/"+cause, func(t *testing.T) {
				reader, writer := io.Pipe()
				source := &blockedUploadReader{PipeReader: reader, started: make(chan struct{})}
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.Copy(io.Discard, r.Body)
				}))
				t.Cleanup(func() {
					_ = reader.Close()
					_ = writer.Close()
					server.Close()
				})
				config := Config{BaseURL: server.URL}
				if cause == "config timeout" {
					config.Timeout = 200 * time.Millisecond
				}
				if cause == "HTTP client timeout" {
					config.HTTPClient = &http.Client{Timeout: 200 * time.Millisecond}
				}
				client, err := NewClient(config)
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				result := make(chan error, 1)
				go func() {
					if operation == "restore" {
						result <- client.Restore(ctx, "db", source)
						return
					}
					_, err := client.AppendRestoreUpload(ctx, "db", "upload", 0, source)
					result <- err
				}()
				select {
				case <-source.started:
				case <-time.After(2 * time.Second):
					t.Fatal("upload did not start reading")
				}
				wantError := context.DeadlineExceeded
				if cause == "cancel" {
					wantError = context.Canceled
					cancel()
				}
				select {
				case err := <-result:
					if !errors.Is(err, wantError) {
						t.Fatalf("error = %v, want %v", err, wantError)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("upload remained blocked after cancellation or timeout")
				}
				if got := source.closes.Load(); got != 1 {
					t.Fatalf("source Close calls = %d, want 1 before return", got)
				}
			})
		}
	}
}

func TestRestoreUploadLocation(t *testing.T) {
	tests := []struct {
		name     string
		location string
		wantID   string
	}{
		{name: "origin relative", location: "/etsdb/api/v1/databases/db/restore/uploads/u1", wantID: "u1"},
		{name: "repeated proxy prefix", location: "/restore/uploads/proxy/etsdb/api/v1/databases/db/restore/uploads/u2", wantID: "u2"},
		{name: "absolute proxy location", location: "https://example.com/restore/uploads/proxy/etsdb/api/v1/databases/db/restore/uploads/u3", wantID: "u3"},
		{name: "escaped database and ID", location: "/etsdb/api/v1/databases/plant%2FA/restore/uploads/upload%3Aid", wantID: "upload:id"},
		{name: "missing route", location: "/etsdb/api/v1/databases/db/u1"},
		{name: "missing ID", location: "/etsdb/api/v1/databases/db/restore/uploads/"},
		{name: "extra path segment", location: "/etsdb/api/v1/databases/db/restore/uploads/u1/extra"},
		{name: "escaped slash in ID", location: "/etsdb/api/v1/databases/db/restore/uploads/u1%2Fextra"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/restore/uploads/proxy/etsdb/api/v1/databases/db/restore/uploads" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
				}
				w.Header().Set("Location", test.location)
				uploadResponseHeaders(w, "0", "uploading")
				w.WriteHeader(http.StatusCreated)
			}))
			defer server.Close()
			client, err := NewClient(Config{BaseURL: server.URL + "/restore/uploads/proxy"})
			if err != nil {
				t.Fatal(err)
			}
			upload, err := client.StartRestoreUpload(context.Background(), "db", RestoreUploadRequest{SizeBytes: 6})
			if test.wantID == "" {
				if err == nil || upload != nil {
					t.Fatalf("invalid location returned upload=%+v, error=%v", upload, err)
				}
				return
			}
			if err != nil || upload == nil || upload.ID != test.wantID {
				t.Fatalf("upload=%+v, error=%v, want ID %q", upload, err, test.wantID)
			}
		})
	}
}
