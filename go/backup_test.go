package etsdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestBackupTransfers(t *testing.T) {
	const data = "0123456789"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		username, password, ok := r.BasicAuth()
		if !ok || username != "user" || password != "password" {
			t.Error("missing basic auth")
		}
		if r.Header.Get("Accept") != "application/octet-stream" {
			t.Error("unexpected Accept")
		}
		if r.URL.EscapedPath() != "/proxy/etsdb/api/v1/databases/plant%2FA/backups/b%2F1/file" && r.URL.EscapedPath() != "/proxy/etsdb/api/v1/databases/plant%2FA/backup" {
			t.Errorf("path = %s", r.URL)
		}
		w.Header().Set("ETag", `"b1"`)
		w.Header().Set("Content-Length", "10")
		if r.Method == "HEAD" {
			return
		}
		if r.Header.Get("Range") != "" {
			if r.Header.Get("Range") != "bytes=4-" || r.Header.Get("If-Range") != `"b1"` {
				t.Error("unexpected resume headers")
			}
			w.Header().Set("Content-Range", "bytes 4-9/10")
			w.Header().Set("Content-Length", "6")
			w.WriteHeader(206)
			_, _ = io.WriteString(w, data[4:])
			return
		}
		_, _ = io.WriteString(w, data)
	}))
	defer server.Close()
	client, _ := NewClient(Config{BaseURL: server.URL + "/proxy", Username: "user", Password: "password"})
	ctx := context.Background()
	info, err := client.GetBackupFileInfo(ctx, "plant/A", "b/1")
	if err != nil || info.SizeBytes != 10 || info.ETag != `"b1"` {
		t.Fatalf("info=%+v err=%v", info, err)
	}
	var destination bytes.Buffer
	n, err := client.DownloadBackup(ctx, "plant/A", "b/1", &destination, BackupDownloadOptions{})
	if err != nil || n != 10 || destination.String() != data {
		t.Fatalf("full transfer = %d %q %v", n, destination.String(), err)
	}
	destination.Reset()
	destination.WriteString(data[:4])
	n, err = client.DownloadBackup(ctx, "plant/A", "b/1", &destination, BackupDownloadOptions{Offset: 4, IfRange: info.ETag})
	if err != nil || n != 6 || destination.String() != data {
		t.Fatalf("resumed transfer = %d %q %v", n, destination.String(), err)
	}
	destination.Reset()
	n, err = client.Backup(ctx, "plant/A", &destination)
	if err != nil || n != 10 || destination.String() != data {
		t.Fatalf("direct transfer = %d %q %v", n, destination.String(), err)
	}
}

func TestBackupRejectsInvalidResumeBeforeWriting(t *testing.T) {
	for _, test := range []struct {
		status       int
		contentRange string
		length       string
	}{
		{200, "", "6"}, {206, "", "6"}, {206, "bytes 3-8/9", "6"},
		{206, "bytes 4-10/10", "7"}, {206, "bytes 4-8/10", "5"},
		{206, "bytes 4-9/10", "5"}, {206, "bytes 4-9/*", "6"},
	} {
		t.Run(fmt.Sprintf("%d/%s/%s", test.status, test.contentRange, test.length), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Range", test.contentRange)
				w.Header().Set("Content-Length", test.length)
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, "abcde")
			}))
			defer server.Close()
			client, _ := NewClient(Config{BaseURL: server.URL})
			var out bytes.Buffer
			n, err := client.DownloadBackup(context.Background(), "db", "b", &out, BackupDownloadOptions{Offset: 4})
			if err == nil || n != 0 || out.Len() != 0 {
				t.Fatalf("invalid resume wrote %d bytes, error=%v", n, err)
			}
		})
	}
}

func TestBackupShortBody(t *testing.T) {
	for _, chunked := range []bool{false, true} {
		t.Run(fmt.Sprint(chunked), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Range", "bytes 4-9/10")
				if !chunked {
					w.Header().Set("Content-Length", "6")
				}
				w.WriteHeader(206)
				w.(http.Flusher).Flush()
				_, _ = io.WriteString(w, "ab")
			}))
			defer server.Close()
			client, _ := NewClient(Config{BaseURL: server.URL})
			n, err := client.DownloadBackup(context.Background(), "db", "b", io.Discard, BackupDownloadOptions{Offset: 4})
			if !errors.Is(err, io.ErrUnexpectedEOF) || n != 2 {
				t.Fatalf("count=%d error=%v", n, err)
			}
		})
	}
}

var errTestWriter = errors.New("destination failed")

type failingBackupWriter struct{}

func (failingBackupWriter) Write(p []byte) (int, error) { return 0, errTestWriter }

func TestBackupWriterFailureAndTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		if strings.Contains(r.URL.Path, "slow") {
			<-r.Context().Done()
			return
		}
		_, _ = io.WriteString(w, "backup")
	}))
	defer server.Close()
	client, _ := NewClient(Config{BaseURL: server.URL, Timeout: 100 * time.Millisecond})
	if _, err := client.Backup(context.Background(), "db", failingBackupWriter{}); !errors.Is(err, errTestWriter) {
		t.Fatalf("writer error = %v", err)
	}
	if _, err := client.Backup(context.Background(), "slow", io.Discard); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout error = %v", err)
	}
}

type cancelBackupWriter struct{ cancel context.CancelFunc }

func (w cancelBackupWriter) Write(p []byte) (int, error) {
	w.cancel()
	return len(p), nil
}

func TestBackupCancellationDuringTransfer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "chunk")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer server.Close()
	client, _ := NewClient(Config{BaseURL: server.URL})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	n, err := client.Backup(ctx, "db", cancelBackupWriter{cancel: cancel})
	if n != 5 || !errors.Is(err, context.Canceled) {
		t.Fatalf("transferred=%d error=%v", n, err)
	}
}
