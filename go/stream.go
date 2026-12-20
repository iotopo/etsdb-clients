package etsdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

// ErrIncompleteStream indicates that an NDJSON query ended without its end frame.
var ErrIncompleteStream = errors.New("etsdb: query stream ended before the end frame")

type streamFrame struct {
	Type     string            `json:"type"`
	Table    string            `json:"table"`
	SeriesID string            `json:"series_id"`
	Tags     map[string]string `json:"tags"`
	Columns  []string          `json:"columns"`
	Values   [][]any           `json:"values"`
	Error    *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// QueryStream consumes a query using the server's NDJSON response format.
// consume receives each rows frame with the metadata for its current series.
// It returns successfully only after receiving the stream's end frame.
func (c *Client) QueryStream(ctx context.Context, database string, query QueryRequest, consume func(SeriesInfo, [][]any) error) error {
	if consume == nil {
		return errors.New("etsdb: QueryStream requires a consume callback")
	}
	requestContext, cancel := c.withTimeout(ctx)
	defer cancel()
	request, err := c.newRequest(requestContext, http.MethodPost, []string{"databases", database, "query"}, nil, query, "application/x-ndjson")
	if err != nil {
		return err
	}
	response, err := c.httpClient.Do(request)
	if err != nil {
		return fmt.Errorf("etsdb: POST %s: %w", request.URL.Redacted(), err)
	}
	defer response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return apiErrorFromResponse(response)
	}

	decoder := json.NewDecoder(response.Body)
	decoder.UseNumber()
	var current *SeriesInfo
	for {
		var frame streamFrame
		err := decoder.Decode(&frame)
		if errors.Is(err, io.EOF) {
			return ErrIncompleteStream
		}
		if err != nil {
			return fmt.Errorf("etsdb: decode query stream: %w", err)
		}
		switch frame.Type {
		case "series":
			current = &SeriesInfo{Table: frame.Table, SeriesID: frame.SeriesID, Tags: frame.Tags, Columns: frame.Columns}
		case "rows":
			if current == nil {
				return errors.New("etsdb: query stream rows frame has no series metadata")
			}
			if err := consume(*current, frame.Values); err != nil {
				return err
			}
		case "error":
			if frame.Error == nil {
				return errors.New("etsdb: query stream contains an invalid error frame")
			}
			return &APIError{StatusCode: response.StatusCode, Code: frame.Error.Code, Message: frame.Error.Message}
		case "end":
			return nil
		default:
			return fmt.Errorf("etsdb: unknown query stream frame type %q", frame.Type)
		}
	}
}
