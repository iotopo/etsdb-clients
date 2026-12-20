# ETSDB clients

Client libraries for the ETSDB native HTTP API. Each language has its own module,
package, and release lifecycle within this repository.

## Clients

| Language | Directory | Module | Requirement |
| --- | --- | --- | --- |
| Go | [go](go/README.md) | `github.com/iotopo/etsdb-clients/go` | Go 1.25+ |

The Go client uses the standard library and supports queries, NDJSON streaming,
database management, monitoring, backups, and resumable restoration.

## Development

Run Go checks from the module directory:

```sh
cd go
go test ./...
go test -race ./...
go vet ./...
```
