package etsdb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// RestoreUploadRequest allocates a resumable upload. For an incremental chain,
// PartSizes lists each file's length in full-to-incremental order and sums to
// SizeBytes. Upload those files consecutively into the same session.
type RestoreUploadRequest struct {
	SizeBytes int64   `json:"size_bytes"`
	PartSizes []int64 `json:"part_sizes,omitempty"`
}

// RestoreUpload is the status returned in the server's upload headers.
// State may be uploading, restored, failed, canceled, or durability_uncertain.
type RestoreUpload struct {
	ID        string
	Offset    int64
	SizeBytes int64
	ExpiresAt time.Time
	State     string
}

// Restore streams a full backup into a new database. A fully consumed source
// stays open on normal completion. Early termination, cancellation, or timeout
// closes an io.ReadCloser to interrupt Read.
// A blocking source without Close must support cancellation in its Read method.
// Use resumable uploads for large files or incremental chains.
func (c *Client) Restore(ctx context.Context, database string, source io.Reader) error {
	if source == nil {
		return errors.New("etsdb: restore source is required")
	}
	headers := http.Header{"Content-Type": {"application/octet-stream"}}
	return c.transfer(ctx, http.MethodPost, []string{"databases", database, "restore"}, source, headers, http.StatusCreated, nil)
}

// StartRestoreUpload creates an upload session without restoring a database.
func (c *Client) StartRestoreUpload(ctx context.Context, database string, options RestoreUploadRequest) (*RestoreUpload, error) {
	if options.SizeBytes <= 0 {
		return nil, errors.New("etsdb: restore size must be positive")
	}
	if len(options.PartSizes) > 0 {
		remaining := options.SizeBytes
		for _, size := range options.PartSizes {
			if size <= 0 || size > remaining {
				return nil, errors.New("etsdb: backup part sizes must be positive and sum to restore size")
			}
			remaining -= size
		}
		if remaining != 0 {
			return nil, errors.New("etsdb: backup part sizes must sum to restore size")
		}
	}
	body, err := json.Marshal(options)
	if err != nil {
		return nil, fmt.Errorf("etsdb: encode restore upload: %w", err)
	}
	headers := http.Header{"Content-Type": {"application/json"}}
	var result *RestoreUpload
	err = c.transfer(ctx, http.MethodPost, []string{"databases", database, "restore", "uploads"}, bytes.NewReader(body), headers, http.StatusCreated, func(response *http.Response) error {
		location, err := url.Parse(response.Header.Get("Location"))
		if err != nil {
			return fmt.Errorf("etsdb: invalid upload location: %w", err)
		}
		escapedPath := location.EscapedPath()
		const uploadPath = "/restore/uploads/"
		index := strings.LastIndex(escapedPath, uploadPath)
		if index < 0 {
			return errors.New("etsdb: missing upload path in Location")
		}
		idText := escapedPath[index+len(uploadPath):]
		id, err := url.PathUnescape(idText)
		if err != nil || id == "" || strings.Contains(id, "/") {
			return errors.New("etsdb: missing or invalid upload ID in Location")
		}
		result, err = restoreUploadFromResponse(response, id)
		return err
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// GetRestoreUpload retrieves the acknowledged offset and session state.
// After a failed or interrupted append, query this before sending more bytes.
func (c *Client) GetRestoreUpload(ctx context.Context, database, uploadID string) (*RestoreUpload, error) {
	return c.restoreUploadRequest(ctx, http.MethodHead, database, uploadID, nil, nil, http.StatusNoContent, false)
}

// AppendRestoreUpload sends one chunk at the last acknowledged offset.
// source must end at the chunk boundary and stays open when fully consumed.
// Early termination, cancellation, or timeout closes an io.ReadCloser to
// interrupt Read. A blocking source without Close must support cancellation
// in its Read method.
// Concurrent appends to the same session are rejected by the server.
func (c *Client) AppendRestoreUpload(ctx context.Context, database, uploadID string, offset int64, source io.Reader) (*RestoreUpload, error) {
	if offset < 0 || source == nil {
		return nil, errors.New("etsdb: restore chunk source and nonnegative offset are required")
	}
	headers := http.Header{
		"Content-Type":  {"application/octet-stream"},
		"Upload-Offset": {strconv.FormatInt(offset, 10)},
	}
	return c.restoreUploadRequest(ctx, http.MethodPatch, database, uploadID, source, headers, http.StatusNoContent, false)
}

// CompleteRestoreUpload restores the uploaded file or chain. Completion is
// repeatable after success. If the request fails, query session state before
// retrying because the server may already have finished restoring.
func (c *Client) CompleteRestoreUpload(ctx context.Context, database, uploadID string) (*RestoreUpload, error) {
	return c.restoreUploadRequest(ctx, http.MethodPost, database, uploadID, nil, nil, http.StatusCreated, true)
}

// CancelRestoreUpload deletes an upload session and releases its temporary file.
// Canceling a request context alone does not delete the session.
func (c *Client) CancelRestoreUpload(ctx context.Context, database, uploadID string) error {
	return c.transfer(ctx, http.MethodDelete, []string{"databases", database, "restore", "uploads", uploadID}, nil, nil, http.StatusNoContent, nil)
}

func (c *Client) restoreUploadRequest(ctx context.Context, method, database, uploadID string, body io.Reader, headers http.Header, status int, complete bool) (*RestoreUpload, error) {
	segments := []string{"databases", database, "restore", "uploads", uploadID}
	if complete {
		segments = append(segments, "complete")
	}
	var result *RestoreUpload
	err := c.transfer(ctx, method, segments, body, headers, status, func(response *http.Response) error {
		var err error
		result, err = restoreUploadFromResponse(response, uploadID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func restoreUploadFromResponse(response *http.Response, id string) (*RestoreUpload, error) {
	offset, offsetErr := strconv.ParseInt(response.Header.Get("Upload-Offset"), 10, 64)
	length, lengthErr := strconv.ParseInt(response.Header.Get("Upload-Length"), 10, 64)
	expires, expiresErr := http.ParseTime(response.Header.Get("Upload-Expires"))
	state := response.Header.Get("Upload-State")
	if offsetErr != nil || lengthErr != nil || expiresErr != nil || offset < 0 || length <= 0 || offset > length || state == "" {
		return nil, errors.New("etsdb: invalid restore upload response headers")
	}
	return &RestoreUpload{ID: id, Offset: offset, SizeBytes: length, ExpiresAt: expires, State: state}, nil
}
