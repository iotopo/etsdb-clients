package etsdb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// BackupRequest selects a full or incremental backup. An empty Kind means full.
// Incremental backups require the ID of a successful chainable base backup.
type BackupRequest struct {
	Kind         string `json:"kind,omitempty"`
	BaseBackupID string `json:"base_backup_id,omitempty"`
	Chainable    bool   `json:"chainable,omitempty"`
}

// BackupTask is the server-side backup status. State is running, succeeded, or failed.
type BackupTask struct {
	ID           string     `json:"backup_id"`
	Database     string     `json:"database"`
	Kind         string     `json:"kind"`
	BaseBackupID string     `json:"base_backup_id,omitempty"`
	Chainable    bool       `json:"chainable,omitempty"`
	State        string     `json:"state"`
	ErrorCode    string     `json:"error_code,omitempty"`
	SizeBytes    int64      `json:"size_bytes,omitempty"`
	Download     string     `json:"download,omitempty"`
	ExpiresAt    *time.Time `json:"expires_at,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
	CompletedAt  *time.Time `json:"completed_at,omitempty"`
}

// BackupFileInfo describes a completed backup file. SizeBytes is -1 if unknown.
type BackupFileInfo struct {
	SizeBytes int64
	ETag      string
}

// BackupDownloadOptions resumes a download at Offset. The destination must
// already be positioned at that offset. IfRange may contain the original ETag.
// A response that does not honor a nonzero offset fails before writing any bytes.
type BackupDownloadOptions struct {
	Offset  int64
	IfRange string
}

// StartBackup starts a server-side backup. Canceling ctx only cancels this request.
func (c *Client) StartBackup(ctx context.Context, database string, options BackupRequest) (*BackupTask, error) {
	var response BackupTask
	if err := c.do(ctx, http.MethodPost, []string{"databases", database, "backups"}, nil, options, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

// GetBackup returns a backup task's status, including its expiration time.
func (c *Client) GetBackup(ctx context.Context, database, backupID string) (*BackupTask, error) {
	var response BackupTask
	if err := c.do(ctx, http.MethodGet, []string{"databases", database, "backups", backupID}, nil, nil, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

// ListBackups returns unexpired tasks for the current database instance,
// ordered by creation time from newest to oldest by the server.
func (c *Client) ListBackups(ctx context.Context, database string) ([]BackupTask, error) {
	var response struct {
		Backups []BackupTask `json:"backups"`
	}
	if err := c.do(ctx, http.MethodGet, []string{"databases", database, "backups"}, nil, nil, &response); err != nil {
		return nil, err
	}
	return response.Backups, nil
}

// Backup creates a synchronous full backup and streams it to destination.
// The returned count includes bytes written before an error. On failure the
// destination may contain a partial file. Use StartBackup for long-running work.
func (c *Client) Backup(ctx context.Context, database string, destination io.Writer) (int64, error) {
	if destination == nil {
		return 0, errors.New("etsdb: backup destination is required")
	}
	var written int64
	err := c.transfer(ctx, http.MethodGet, []string{"databases", database, "backup"}, nil, nil, http.StatusOK, func(response *http.Response) error {
		var err error
		written, err = io.Copy(destination, response.Body)
		return err
	})
	return written, err
}

// GetBackupFileInfo reads a completed backup's size and ETag without downloading it.
func (c *Client) GetBackupFileInfo(ctx context.Context, database, backupID string) (*BackupFileInfo, error) {
	var info BackupFileInfo
	err := c.transfer(ctx, http.MethodHead, []string{"databases", database, "backups", backupID, "file"}, nil, nil, http.StatusOK, func(response *http.Response) error {
		info = BackupFileInfo{SizeBytes: response.ContentLength, ETag: response.Header.Get("ETag")}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &info, nil
}

// DownloadBackup streams a completed backup to destination, optionally resuming.
// The returned count includes bytes written before an error. Callers manage
// partial files and may wrap destination to report progress.
func (c *Client) DownloadBackup(ctx context.Context, database, backupID string, destination io.Writer, options BackupDownloadOptions) (int64, error) {
	if destination == nil || options.Offset < 0 {
		return 0, errors.New("etsdb: backup destination and nonnegative offset are required")
	}
	headers := make(http.Header)
	status := http.StatusOK
	if options.Offset > 0 {
		headers.Set("Range", fmt.Sprintf("bytes=%d-", options.Offset))
		if options.IfRange != "" {
			headers.Set("If-Range", options.IfRange)
		}
		status = http.StatusPartialContent
	}
	var written int64
	err := c.transfer(ctx, http.MethodGet, []string{"databases", database, "backups", backupID, "file"}, nil, headers, status, func(response *http.Response) error {
		expectedLength := response.ContentLength
		if options.Offset > 0 {
			var err error
			expectedLength, err = backupRangeLength(response, options.Offset)
			if err != nil {
				return err
			}
		}
		var err error
		written, err = io.Copy(destination, response.Body)
		if err == nil && expectedLength >= 0 && written != expectedLength {
			return io.ErrUnexpectedEOF
		}
		return err
	})
	return written, err
}

func backupRangeLength(response *http.Response, offset int64) (int64, error) {
	value := response.Header.Get("Content-Range")
	bounds, totalText, ok := strings.Cut(strings.TrimPrefix(value, "bytes "), "/")
	startText, endText, hasEnd := strings.Cut(bounds, "-")
	start, startErr := strconv.ParseInt(startText, 10, 64)
	end, endErr := strconv.ParseInt(endText, 10, 64)
	total, totalErr := strconv.ParseInt(totalText, 10, 64)
	if !strings.HasPrefix(value, "bytes ") || !ok || !hasEnd || startErr != nil || endErr != nil || totalErr != nil || start != offset || end < start || total <= end {
		return 0, fmt.Errorf("etsdb: invalid backup Content-Range %q", value)
	}
	if end != total-1 || (response.ContentLength >= 0 && response.ContentLength != end-start+1) {
		return 0, fmt.Errorf("etsdb: incomplete backup Content-Range %q", value)
	}
	return total - offset, nil
}

// transfer keeps the timeout alive until the response body has been consumed.
// It never retries requests, including uploads and restore completion.
func (c *Client) transfer(ctx context.Context, method string, segments []string, body io.Reader, headers http.Header, status int, consume func(*http.Response) error) error {
	requestContext, cancel := c.withTimeout(ctx)
	defer cancel()
	// Mirror the HTTP client's deadline so it can also interrupt a blocked Read.
	if c.httpClient.Timeout > 0 {
		var cancelHTTPTimeout context.CancelFunc
		requestContext, cancelHTTPTimeout = context.WithTimeout(requestContext, c.httpClient.Timeout)
		defer cancelHTTPTimeout()
	}
	if source, ok := body.(io.ReadCloser); ok {
		upload := &uploadReader{source: source}
		closed := make(chan struct{})
		stopClosing := context.AfterFunc(requestContext, func() {
			_ = source.Close()
			close(closed)
		})
		defer func() {
			if stopClosing() {
				if !upload.exhausted.Load() {
					_ = source.Close()
				}
			} else {
				<-closed
			}
		}()
		// Keep fully consumed sources open. Early responses and transport errors
		// must also interrupt Read, even when the request context is still live.
		body = upload
	}
	request, err := c.newBodyRequest(requestContext, method, segments, nil, body, "", "application/octet-stream")
	if err != nil {
		return err
	}
	for key, values := range headers {
		request.Header.Del(key)
		for _, value := range values {
			request.Header.Add(key, value)
		}
	}
	response, err := c.httpClient.Do(request)
	if err != nil {
		return fmt.Errorf("etsdb: %s %s: %w", method, request.URL.Redacted(), err)
	}
	defer response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return apiErrorFromResponse(response)
	}
	if response.StatusCode != status {
		return fmt.Errorf("etsdb: unexpected HTTP status %d, want %d", response.StatusCode, status)
	}
	if consume != nil {
		if err := consume(response); err != nil {
			return fmt.Errorf("etsdb: %s response: %w", method, err)
		}
	}
	return nil
}

// uploadReader tracks completion without giving the transport ownership of the
// caller's Close method. Read runs in the transport's goroutine.
type uploadReader struct {
	source    io.Reader
	exhausted atomic.Bool
}

func (r *uploadReader) Read(p []byte) (int, error) {
	n, err := r.source.Read(p)
	if err == io.EOF {
		r.exhausted.Store(true)
	}
	return n, err
}
