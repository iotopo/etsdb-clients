package etsdb

import "time"

// HealthStatus is the status returned by the health endpoint.
type HealthStatus struct {
	Status string `json:"status"`
}

// StoreStats is an instance statistics snapshot exposed by the HTTP API.
// Uptime uses the server's duration string format, such as "2h0m16.25s".
type StoreStats struct {
	RunID             string                      `json:"run_id"`
	SnapshotAt        time.Time                   `json:"snapshot_at"`
	Uptime            string                      `json:"uptime"`
	Databases         int                         `json:"databases"`
	DeletingDatabases int                         `json:"deleting_databases"`
	LSMBytes          int64                       `json:"lsm_bytes"`
	ValueLogBytes     int64                       `json:"value_log_bytes"`
	Operations        map[string]OperationStats   `json:"operations"`
	Maintenance       map[string]MaintenanceStats `json:"maintenance"`
}

// DatabaseStats is a database statistics snapshot exposed by the HTTP API.
type DatabaseStats struct {
	ID          uint64                      `json:"id"`
	Name        string                      `json:"name"`
	State       string                      `json:"state"`
	RunID       string                      `json:"run_id"`
	SnapshotAt  time.Time                   `json:"snapshot_at"`
	Storage     DatabaseStorageStats        `json:"storage"`
	Operations  map[string]OperationStats   `json:"operations"`
	Maintenance map[string]MaintenanceStats `json:"maintenance"`
}

// DatabaseStorageStats describes the database's estimated storage usage.
// Valid reports whether the estimate is available.
type DatabaseStorageStats struct {
	EstimatedStorageBytes uint64    `json:"estimated_storage_bytes"`
	MatchedSSTs           uint64    `json:"matched_ssts"`
	ObservedAt            time.Time `json:"observed_at"`
	Valid                 bool      `json:"valid"`
}

// OperationStats contains the operation counters exposed by the HTTP API.
type OperationStats struct {
	RequestsTotal         uint64 `json:"requests_total"`
	ErrorsTotal           uint64 `json:"errors_total"`
	Active                int64  `json:"active"`
	CommittedRecordsTotal uint64 `json:"committed_records_total"`
	ReturnedRowsTotal     uint64 `json:"returned_rows_total"`
}

// MaintenanceStats describes one background maintenance task.
type MaintenanceStats struct {
	Running      bool      `json:"running"`
	Runs         uint64    `json:"runs"`
	Errors       uint64    `json:"errors"`
	LastStarted  time.Time `json:"last_started"`
	LastFinished time.Time `json:"last_finished"`
}

// MonitoringConfig controls persisted internal metric sampling.
// Interval and Retention use the server's duration string format.
type MonitoringConfig struct {
	Enabled   bool   `json:"enabled"`
	Interval  string `json:"interval"`
	Retention string `json:"retention"`
}

// Aggregate selects a field aggregation in a query.
type Aggregate string

const (
	AggregateNone   Aggregate = ""
	AggregateAvg    Aggregate = "avg"
	AggregateMean   Aggregate = "mean"
	AggregateMin    Aggregate = "min"
	AggregateMax    Aggregate = "max"
	AggregateFirst  Aggregate = "first"
	AggregateLast   Aggregate = "last"
	AggregateSum    Aggregate = "sum"
	AggregateCount  Aggregate = "count"
	AggregateSpread Aggregate = "spread"
	AggregateStddev Aggregate = "stddev"
	AggregateMedian Aggregate = "median"
)

// FillMode controls how missing aggregation windows are represented.
type FillMode string

const (
	FillDefault  FillMode = ""
	FillNone     FillMode = "none"
	FillNull     FillMode = "null"
	FillNumber   FillMode = "number"
	FillPrevious FillMode = "previous"
	FillLinear   FillMode = "linear"
)

// CreateDatabaseRequest defines a database to create.
type CreateDatabaseRequest struct {
	Name              string `json:"name"`
	Precision         string `json:"precision,omitempty"`
	Timezone          string `json:"timezone,omitempty"`
	Retention         string `json:"retention,omitempty"`
	CompressionWindow string `json:"compression_window,omitempty"`
}

// DatabaseInfo describes an ETSDB logical database.
type DatabaseInfo struct {
	ID                uint64    `json:"id"`
	Name              string    `json:"name"`
	Precision         string    `json:"precision"`
	Timezone          string    `json:"timezone"`
	Retention         string    `json:"retention"`
	CompressionWindow string    `json:"compression_window"`
	State             string    `json:"state"`
	System            bool      `json:"system"`
	ExpiredBefore     time.Time `json:"expired_before"`
}

// Point is a sample to write. A nil timestamp lets the server use its current
// time. Non-nil timestamps are serialized as RFC3339Nano with their offset.
type Point struct {
	Table     string            `json:"table"`
	Tags      map[string]string `json:"tags,omitempty"`
	Timestamp *time.Time        `json:"timestamp,omitempty"`
	Fields    map[string]any    `json:"fields"`
}

// QueryRequest describes a data query. Non-nil time bounds are serialized as
// RFC3339Nano with their offsets.
type QueryRequest struct {
	Table            string            `json:"table"`
	Tags             map[string]string `json:"tags,omitempty"`
	SeriesID         string            `json:"series_id,omitempty"`
	Since            *time.Time        `json:"since,omitempty"`
	Until            *time.Time        `json:"until,omitempty"`
	Interval         string            `json:"interval,omitempty"`
	Fields           []QueryField      `json:"fields,omitempty"`
	Fill             FillMode          `json:"fill,omitempty"`
	FillValue        any               `json:"fill_value,omitempty"`
	Limit            int64             `json:"limit,omitempty"`
	Offset           int64             `json:"offset,omitempty"`
	Reverse          bool              `json:"reverse,omitempty"`
	MaxMedianSamples int64             `json:"max_median_samples,omitempty"`
}

// QueryField selects a field and optional aggregation or transform.
type QueryField struct {
	Name      string            `json:"name"`
	Aggregate Aggregate         `json:"aggregate,omitempty"`
	Alias     string            `json:"alias,omitempty"`
	Transform *TransformOptions `json:"transform,omitempty"`
}

// TransformOptions configures a query transformation.
type TransformOptions struct {
	Function string `json:"function"`
	Unit     string `json:"unit,omitempty"`
}

// QueryResult contains a fully buffered JSON query response.
type QueryResult struct {
	Series []QuerySeries `json:"series"`
}

// QuerySeries contains the rows for one matching time series.
type QuerySeries struct {
	Table    string            `json:"table"`
	SeriesID string            `json:"series_id"`
	Tags     map[string]string `json:"tags"`
	Columns  []string          `json:"columns"`
	Values   [][]any           `json:"values"`
}

// SeriesInfo describes a series in a streamed query.
type SeriesInfo struct {
	Table    string            `json:"table"`
	SeriesID string            `json:"series_id"`
	Tags     map[string]string `json:"tags"`
	Columns  []string          `json:"columns"`
}

// DeleteRequest selects samples to remove.
type DeleteRequest struct {
	Table    string            `json:"table"`
	Tags     map[string]string `json:"tags,omitempty"`
	SeriesID string            `json:"series_id,omitempty"`
	Since    *time.Time        `json:"since,omitempty"`
	Until    *time.Time        `json:"until,omitempty"`
}

// TableListOptions filters and paginates a table listing.
type TableListOptions struct {
	Prefix   string
	Contains string
	Order    string
	Limit    int
	Cursor   string
}

// TablePage is one page from ListTables.
type TablePage struct {
	Tables []string `json:"tables"`
	Next   string   `json:"next,omitempty"`
}

// HistoryOptions filters and paginates table history.
type HistoryOptions struct {
	Since    *time.Time
	Until    *time.Time
	Reverse  bool
	Limit    int
	Cursor   string
	Tags     map[string]string
	SeriesID string
}

// HistoryPage is one page from GetHistory.
type HistoryPage struct {
	Items []PointResult `json:"items"`
	Next  string        `json:"next,omitempty"`
}

// PointResult is a sample returned by the latest-value or history endpoint.
type PointResult struct {
	Table     string            `json:"table"`
	SeriesID  string            `json:"series_id"`
	Tags      map[string]string `json:"tags,omitempty"`
	Timestamp time.Time         `json:"timestamp"`
	Fields    map[string]any    `json:"fields"`
}

// FieldSchema describes a field stored in a table.
type FieldSchema struct {
	ID   uint32 `json:"id"`
	Name string `json:"name"`
	Type string `json:"type"`
}
