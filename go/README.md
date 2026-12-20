# ETSDB Go HTTP Client

Go client for the ETSDB native HTTP API. The client uses `net/http` and the
standard JSON package. It does not add automatic retries.

Requires Go 1.25 or later. Once the repository is published, install with:

```sh
go get github.com/iotopo/etsdb-clients/go
```

This module is maintained in the `go/` directory of `iotopo/etsdb-clients`.

```go
import (
	"context"
	"time"

	etsdb "github.com/iotopo/etsdb-clients/go"
)

client, err := etsdb.NewClient(etsdb.Config{
	BaseURL:     "http://127.0.0.1:8381",
	BearerToken: token,
})
if err != nil {
	return err
}

ctx := context.Background()
timestamp := time.Now().UTC()
err = client.Write(ctx, "factory", etsdb.Point{
	Table:     "telemetry",
	Timestamp: &timestamp,
	Tags:      map[string]string{"device_id": "pump-001"},
	Fields:    map[string]any{"temperature": 24.5},
})
```

`BaseURL` is the server origin, optionally with a reverse-proxy path. The
client adds `/etsdb/api/v1`. Supply either `BearerToken` or `Username` and
`Password` for authentication. A custom `HTTPClient`, timeout, and additional
headers can also be configured.
For a client-created transport, `InsecureSkipVerify: true` disables TLS
certificate verification. Use it only when that behavior is intended. It does
not change TLS settings on a custom `HTTPClient`. A custom `http.DefaultTransport`
is preserved; to override its TLS verification, supply a configured `HTTPClient`.

Restore uploads leave fully consumed sources open. If an upload ends early,
including a server rejection, the client closes an `io.ReadCloser` source to
interrupt any pending read.

## Built-in user management

`GetCapabilities` reports whether the server uses built-in user management.
`Authentication.Required` is a pointer: false means an uninitialized built-in
Store, true means credentials are required, and nil means host-controlled
authentication. Unsupported endpoints return `*APIError` with status 404;
authentication failures are not treated as unsupported capabilities.

For first-time setup, create an anonymous client and initialize the administrator:

```go
anonymous, err := etsdb.NewClient(etsdb.Config{BaseURL: "http://127.0.0.1:8381"})
if err != nil {
    return err
}
created, err := anonymous.InitializeAuth(ctx, "admin")
if err != nil {
    return err
}
client, err := etsdb.NewClient(etsdb.Config{
    BaseURL: "http://127.0.0.1:8381",
    BearerToken: created.Secret,
})
```

Save the returned secret for later sessions. Initialization generates a Token
on the server and returns it once. It does not change the client's credentials.
The client does not automatically retry initialization or identity mutations.

| Method | Operation |
| --- | --- |
| `GetCurrentIdentity` | Current user and Token metadata |
| `ListUsers`, `GetUser` | Paginated users and individual user details |
| `CreateUser`, `UpdateUser`, `DeleteUser` | Create, edit, disable or delete users |
| `SetUserGrants` | Replace the user's role grants |
| `ListUserTokens`, `CreateUserToken`, `RevokeUserToken` | Token metadata, creation and revocation |

Pass `ListUsersOptions{After: page.Next}` to continue pagination. User edits,
grant replacement and deletion require the latest user version. Update fields
use pointers to distinguish omission from empty strings and false. A 409
response can indicate a stale version, a duplicate name, or protection of the
last usable administrator credential; refresh the user before editing again.
Only creation responses contain Token secrets; reads expose neither secrets
nor hashes. `CreateUserTokenRequest.ExpiresAt` is optional. User and Token IDs
are encoded as individual URL path segments.

`WriteBatch` sends all points in one request. The ETSDB API commits that batch
atomically and does not split oversized batches. Set a point's timestamp to
`nil` to use the server's current time. Write timestamps,
query bounds, delete bounds, and history bounds use `*time.Time`. The client
serializes explicit times as RFC3339Nano and retains their offsets.

`Query` buffers a JSON response. `QueryStream` requests NDJSON and calls the
consumer once per rows frame. It returns success only after receiving the
stream's `end` frame. `ErrIncompleteStream` indicates that the connection ended
before that frame.

Table names and history use cursor pagination. Pass the returned `Next` value
as `Cursor` on the next request, keeping the original filters.

`GetHealth` returns the health status. `Health` remains available for callers
that only need an error. `GetStats`, `GetDatabaseStats`, and
`GetMonitoringConfig` return typed instance statistics, database statistics,
and internal metric sampling configuration. Duration fields remain strings
in the server's format and can be parsed with `time.ParseDuration`.
Statistics counters use integer types to preserve precision. API failures,
including unavailable endpoints and insufficient permissions, return
`*APIError` with the HTTP status code.

## Management

`SetMonitoringConfig` updates internal metric sampling. `GetPermissions` returns
allowed action names for an instance, database, or table scope. Pass an empty
`PermissionOptions` for instance permissions.

`Truncate` accepts either `AllTables: true` or a nonempty `Tables` list, with
optional `Since` and `Until` bounds. `StartCompaction` and `GetCompaction` expose
manual compaction tasks. A task can finish with state `failed` and an `ErrorCode`
even when the status request itself succeeds.

### Backup and restore

`Backup` streams a synchronous full backup to an `io.Writer`. For asynchronous
backups, call `StartBackup`, poll `GetBackup` until the state is `succeeded` or
`failed`, and download the completed file with `DownloadBackup` before it expires.
`GetBackupFileInfo` returns the file size and ETag. An empty `BackupRequest`
selects a full backup. Use `Chainable: true` when creating a base for incremental
backups, then `Kind: "incremental"` and `BaseBackupID` for subsequent backups.

To resume a download, position the destination at its current length and pass
that length as `BackupDownloadOptions.Offset`, together with the original ETag
in `IfRange`. The client validates the returned range before writing bytes.
Download methods report the number of bytes written, including partial writes
on error. Callers manage partial files and can wrap readers or writers to report
transfer progress.

`Restore` streams a full backup from an `io.Reader` into a new database. For
resumable uploads, use the following sequence.

1. Call `StartRestoreUpload` with the total `SizeBytes`.
2. Send bounded chunks using `AppendRestoreUpload` and the acknowledged `Offset`.
3. After an interrupted append, call `GetRestoreUpload` and seek the source to the
   returned offset before continuing.
4. Call `CompleteRestoreUpload` after all bytes have been uploaded.
5. Call `CancelRestoreUpload` to discard an upload and release its temporary file.

For an incremental chain, set `PartSizes` to the lengths of the full backup and
each incremental file in order, and upload those files consecutively. Completion
restores the chain. If completion fails or its response is lost, query the session
state before retrying. The `durability_uncertain` state requires inspecting the
target database before taking further action.

The caller owns supplied readers and writers. Upload sources stay open on normal
completion. On cancellation or timeout, the client closes a source implementing
`io.ReadCloser` to unblock pending reads. Its `Close` must interrupt a concurrent
`Read`. A blocking source without `Close` must handle cancellation within `Read`.
Transfer methods use bounded-memory streaming. Context cancellation and configured
timeouts apply throughout each transfer. Canceling a request does not cancel a
server-side backup or compaction task, or remove an upload session. Long-running
transfers require appropriate `Config.Timeout` and `HTTPClient.Timeout` values.
Calls are never automatically retried.


## Development

Run from this directory:

```sh
go test ./...
go test -race ./...
go vet ./...
```
