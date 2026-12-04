# link-seeder

Serves the bytes of a link resource (ID class `a71016d62482`) to
torrent-http-proxy: the descriptor comes from torrent-store, the bytes from the
link's source, and a piece cache on the node's shards stays subordinate to the
source. The process follows torrent-web-seeder's: urfave/cli, common-services,
its web server, log redaction, shard dirs with `.touch` and `.lock`, and the
stall guard are copies (each file names its source revision).

State of this skeleton: the store is not connected yet, so every read of a link
answers `424` with `X-Link-Error: off`. This is also what stays when
`TORRENT_STORE_SERVICE_HOST` is not set.

## What it answers

| Request | Answer |
|---|---|
| no `X-Info-Hash` and no ID in the path (the pod root) | `200`, body `link-seeder` |
| `?stats` or `?done` with an ID | `404` |
| `?warmup` with an ID | `200 text/event-stream`, no frames |
| any other read with an ID | `424`, `X-Link-Error: off`, `Retry-After: 30` |

No request creates a dir under `DATA_DIR`. Every `424` carries `Retry-After: 30`.

## Response codes (the full set, as the later tasks fill it in)

| State | Answer |
|---|---|
| no record | `404` |
| ban, stoplist | `404`, `X-Link-Error: blocked` |
| host denied (`LINK_DENY_HOSTS`, or a hop onto a denied host) | `424`, `off` |
| descriptor does not match the ID | `404`, `refused` |
| torrent-store or abuse-store failed, no cached descriptor | `424`, `verdict` |
| over 200 concurrent answers of one ID on the pod | `503`, `X-Seeder-Reason: busy` |
| build not ready | `424`, `building`, `Retry-After` |
| source refused: 404/410, 401/403, other length or validator, 200 on a Range, non-public address, port, own domain, label | `404`, `gone` / `denied` / `changed` / `no_range` / `refused` |
| source temporarily failed: timeout, 5xx, 429 | `424`, `unreachable` / `busy` |
| cut mid-body | connection drop (THP resumes with `Range` and requires `206`) |

Only `404`, `424 off` and the query answers above exist in this skeleton.

## Flags

| Flag | Env | Default | Meaning |
|---|---|---|---|
| `--host` | `WEB_HOST` | all | listening host |
| `--port` | `WEB_PORT` | `8080` | HTTP port |
| `--data-dir` | `DATA_DIR` | `os.TempDir()` | root of the shards (`<dir>*` as in the seeder) |
| `--stream-stall-timeout` | `STREAM_STALL_TIMEOUT` | `10m` | cancel a response with no progress for this long; `0` disables |
| probe, Prometheus, pprof, shutdown flags | as in common-services | `8081`, `8083`, `8082` | |

## Metrics

`link_seeder_recovered_panics_total` counts handlers that panicked and were
answered `500`.

## Build

```
go test -race -count=1 ./... && go vet ./...
go build -o link-seeder .
```
