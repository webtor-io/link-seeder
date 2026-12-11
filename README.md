# link-seeder

Serves the bytes of a link resource (ID class `a71016d62482`) to
torrent-http-proxy: the descriptor comes from torrent-store, the bytes from the
link's source, and a piece cache on the node's shards stays subordinate to the
source. The process follows torrent-web-seeder's: urfave/cli, common-services,
its web server, log redaction, shard dirs with `.touch` and `.lock`, and the
stall guard are copies (each file names its source revision).

Without `TORRENT_STORE_SERVICE_HOST` every read of a link answers `424` with
`X-Link-Error: off`; so does every read of a clip (below) without
`LINK_RESOLVER_LOCAL_SERVICE_HOST`.

## What it answers

In this order:

| Request | Answer |
|---|---|
| no `X-Info-Hash` and no ID in the path (the pod root) | `200`, body `link-seeder` |
| `X-Link-Seeder-Hop` set (our own request came back), or an ID that is not a link's | `404`, `refused`, before any verdict |
| `?stats` | `200 text/event-stream`, the status stream (below); the store's verdict is asked |
| `?done` | `404`, no verdict |
| `?warmup` | `200 text/event-stream`, no frames, no verdict |
| not `GET` or `HEAD` | `405` |
| verdict refused (table below) | its code |
| `poster.jpg` of a clip | its post's picture (Clips, below) |
| path other than the descriptor's `name` (THP sends the path decoded) | `404` |
| over 200 answers of the ID in progress on the pod | `503`, `X-Seeder-Reason: busy` |
| `HEAD` | `200` from the descriptor (length, type), no source request |
| `GET` | status decided by the source before the first byte, then the bytes |

The descriptor comes from torrent-store's `PullLink` and is kept 30 s per
ID (1000 IDs); an error is not kept. The map is a lazymap with its default
`Concurrency` of 10: at most 10 different IDs are pulled at once, readers of
an ID being pulled wait without a slot. A response already open asks the map
again before each chunk: a ban, a host denial or a deleted record reaches it
within those 30 s, at its next chunk, and cuts it (a failed pull cuts it too,
as it refuses a new read).

Only the first range of a `Range` header is served, and it is what the
source is asked for. A closed range of at most 256 KiB is asked as is and
written nowhere; any other read goes by 4 MiB chunks at aligned offsets, one
download per chunk on the pod, its readers reading the temp file
(`<dir>/link/.tmp-*`) as it grows. An `If-Range` other than our `ETag` drops
the `Range`. A cut mid-body drops the connection: THP resumes with
`bytes=N-`.

## Piece cache

`<dir>` is the ID's dir on its shard, as the seeder's (`GetDir`), under the
same cleaner: `.touch` before the dir, `.lock` held shared by every read of
the dir and every chunk download.

- A complete chunk download is renamed into `<dir>/link/<vk[:8]>.<n>` and
  read from there by later viewers, each through its own descriptor (a dir
  the cleaner removes under a reader is read on to the end). An exact range
  inside a chunk on disk is read from it too.
- A download runs on its own context: a viewer who leaves does not cut the
  others. The last one to leave cancels it if its client left before its
  range was read; one whose range was read leaves it to finish (within its
  30 s) into the cache, joinable until then. The download holds `.lock` of
  its own until its temp file is renamed or removed, so the response does
  not wait for it.
- A chunk is written only after the source's `206` passed every check; a
  chunk on disk of the wrong size (the last is shorter) is removed and
  fetched again, and so is one older than 24 h, or than the descriptor's
  `max-age`.
- The cache follows the source. A read from disk, at its start and at every
  chunk further in the stream, needs the source's word on the version at
  most 60 s old (per pod, in memory): any `206` of the source for the ID, or
  a check `Range: bytes=0-0` with `If-Match` (`If-Unmodified-Since` without
  a strong `ETag`). `gone`, `changed` or `denied` (from the check, a chunk
  download or an exact read) removes the ID's chunks on the node; any other
  refusal (`unreachable`, `busy`, `off`, …) is answered and nothing is read
  from disk, nothing removed. Every refusal of the source, `gone`, `changed`
  and `denied` too, is remembered (its class and time) for the status stream
  only, until the first sweep after it is 60 s old (sweeps run every 10
  min); not one from this pod's disk, nor one whose reader left before the
  source answered (a request's 30 s running out is kept: the source is
  slow). Each refused read logs one warning, `refused a link source read`,
  with `class`, `status` and `source`: the site of the hop (its registrable
  domain, eTLD+1 by the ICANN section of the public suffix list; a hosting
  platform's suffix, never its tenant; `ip` for an address), never the
  host, the path or the query -- a subdomain may be the user's own bucket.
  rest-api's link refusal line names its source the same way.
- fp is checked when chunk 0 is fetched: chunk 0 is not let out until its
  edges (64 KiB each end; the tail beyond the chunk by a request of its own,
  a file of one chunk whole) hash to the descriptor's `fp`, else `404
  changed`. A download of any later chunk waits until the version's edges
  matched on the pod (per ID, in memory): by chunk 0's download, or by a
  check of its own before the chunk's request (head and tail, 64 KiB each,
  one per ID at a time, the others wait for it). A mismatch is `404
  changed` and drops the ID's chunks on the node; `gone`, `changed` or
  `denied` forget the match, and so does the sweep once the ID's last
  confirmation is 60 s old. An exact read confirms the source, not the
  content: its bytes match nothing, and it waits for no match, but for an
  unpinned clip's (below). Chunks read from disk are not checked again:
  they were written after the match.
- A clip without a strong `ETag` (below) has its match held per locator,
  not per ID: a new locator may serve another encoding of the same length.
  Chunk 0's tail is read at chunk 0's locator; a later chunk, and an exact
  read, is asked only from a locator whose edges matched, and the check and
  the request go to the same locator. A locator replaced mid-read (expiry,
  or its CDN's `gone`/`denied`) is checked before its first byte goes out:
  one more edge check if it serves the same bytes, one per locator on the
  pod, which every read there waits for; a mismatch cuts the read at that
  chunk (`404 changed` when it is the read's first, and for an exact read),
  so no response joins chunks of two encodings, and THP's resume
  (`bytes=N-`) gets `404 changed` too. A refused check of a locator not
  located by that read relocates once, as a refused chunk does; so does a
  `gone` or `denied` of chunk 0's tail, and chunk 0 is then asked again with
  its tail at the new locator, so its head and tail come from one. A file,
  and a clip pinned by a strong `ETag`, keep one match per ID.
- Not written: reads with `X-Role: vault`, descriptors with `no-store`,
  answers of the source with `Cache-Control: no-store` or `private` (that
  chunk), the cache switched `off` (then not read either), and chunks past
  `PER_TORRENT_CACHE_BUDGET` per ID; those misses go through a temp file
  removed after the answer.
- Every 10 minutes `.tmp-*` files older than 10 minutes under
  `<shard>/a71016d62482*/link/` (left by a pod killed mid-download) are
  removed, and so is every chunk there older than 24 h, read or not: a
  source's bytes stay on the node at most a day.

## Limits at the edge

- Requests to sources: at most 64 open on a pod, at most 16 of them to one
  site (eTLD+1 of the hop, compared as `LINK_DENY_HOSTS` compares hosts).
  Chunk downloads, exact reads, the 60 s check, the status stream's check
  and the edge check's head all take a slot before the request and hold it
  until the body is closed; a redirect onto another site trades it for one
  of that site. fp's tail takes none: it runs under the slot of its chunk 0,
  or of the check's head, which waits for it. No slot free: `424 busy`
  before the first byte, a cut mid-stream. Nothing waits for a slot.
- A chunk download or an exact read lasts at most 30 s from its start:
  until the source's answer passed its checks that is `424 unreachable`,
  after it a cut, and the temp file is removed.
- A session (`X-Session-ID`, else `X-Uid`, else one budget per link ID
  shared by every request of it without either) may have asked sources for
  at most 16 MiB more than it was sent; the gap closes by 1 MiB a second,
  never below zero, so a viewer who seeks or reads unaligned ranges is not
  held, and one walking chunks gets at most 1 MiB/s past what it is sent.
  The decay's credit is kept apart from the bytes sent: a refund or a send
  after it cuts the credit to what the gap still is, so the same bytes are
  not credited twice, while bytes really sent (from disk too) keep theirs. A
  budget is made by the first request that asks a source, kept by the sha1
  of its key, at most 100 000 on a pod (a new one past it drops the one
  that moved longest ago). A new chunk download or exact read counts its
  length when it starts; joining a running download, a read from disk,
  fp's edges and the check count nothing. A download that does not complete
  (refused before its answer passed its checks, by the source or by chunk
  0's fp; cut; cancelled because its client left) counts only the bytes
  that came. Over the budget: `424 busy`, or a cut mid-stream (one Info
  line by ID and chunk, counted `requests_total{outcome="busy"}`). A budget
  whose last take that passed, refund or send is an hour old goes with the
  10-minute sweep: a refused take is no move.
- No readahead: a chunk is asked for only when a reader reaches it. Chunks
  are never held in memory.

## Status stream (?stats)

`GET ?stats` of a link ID answers `200 text/event-stream`, never `404`.
Each frame is `event: statupdate` and a `data:` line of
`{"total","completed","peers":0,"seeders":0,"leechers":0,"status","live":false,"source":{"host","state","rate","checked_at"},"pieces":[{"position","complete","priority":0}]}`,
all fields always present. `live` is `false` in every frame; `status` is `1`,
and `3` only in the one frame sent when the pod stops.

- `total` is the descriptor's size, `completed` the bytes of the ID's whole,
  fresh chunks of its version on the node (by `hit`'s rules, 0 with the cache
  off). `source.host` is the hostname of the descriptor's URL (of a clip,
  its page's), `""` until the store has given a descriptor. While the store refuses, `total` and
  `host` keep the last descriptor's and `completed` is 0. `source.state` is
  `""` (no answer yet), `ok` or the class `X-Link-Error` names; `rate` is
  bytes/s read from the source on this pod, the mean of the last 5 whole
  seconds; `checked_at` is the unix second of the source's last answer (0
  for none).
- `pieces` are the file's 4 MiB chunks in the seeder's form (positions from
  0, `priority` always 0), `complete` by the same rules as `completed`, which
  is the bytes of the complete ones. The first frame of a stream lists every
  chunk, complete or not; each later frame only the chunks whose state
  changed since that stream's last frame, an evicted chunk as
  `complete:false`, and `null` when none did. While the store refuses every
  chunk is `complete:false`; before it has given a descriptor there are
  none. The first frame is ~48 bytes a chunk: ~616 KB for a 50 GiB file
  (12 800 chunks), ~3.2 MB at the cap, 65 536 chunks (256 GiB). The size
  is the source's word, so a larger file has no pieces at all (`null` in
  every frame; web-ui draws its divider), and `completed` still counts its
  chunks.
- A frame is computed once a second per ID, shared by all its streams, and
  sent at the start, then only when a field or a chunk's state changed; each
  stream diffs the chunks against its own last frame. `event: ping` every
  10 s. A stream ends when the client leaves, after 30 minutes, or at
  shutdown (`CloseStats`, before the server drains). At 100% it goes on.
- The store's verdict comes first. A refusal (banned, denied host, no entry,
  store down) is the frame's class at once and is held 30 s; the source is
  not asked for it.
- While a stream of the ID is open, the source is checked at most once a
  minute per ID on the pod, any answer of a read counting. With no slot of
  the pod or site free the check is skipped and the last state stays.
- A refusal of the source is kept until the first sweep after it is 60 s old
  (sweeps every 10 min), so a stream opened later shows it with its old
  `checked_at` until its own check answers.
- The stream takes no `enter()` slot or session budget and does not touch
  `.touch`, `.lock` or the ID's dir. Rate and state are the pod's memory;
  `completed` is the node's shared disk.

## Clips

A clip is a link whose descriptor says `k: clip`: a public post's video, which
has no stable source address. Its bytes are read at a locator, a short-lived
CDN address that the link-resolver of this node makes on request.

- `Locate {plat, page, key, item, fmt}` goes to the resolver of the same node
  (Service `link-resolver-local`, `internalTrafficPolicy: Local`), so the
  extraction and the reading start from one address. The descriptor reads as a
  link of its page's host: `source.host` is the page's host.
- The locator is kept in the pod's memory by ID for at most 30 min, and one
  `Locate` of an ID runs at a time. It is checked at every request to the
  source, that is between chunks too.
- A CDN's `gone` or `denied` on an old locator causes one new `Locate` and one
  retry; the second answer is final.
- `Locate` picks the format: `no_format` answers `changed`. The length and the
  validator are checked as for any link.
- Of the locator's headers only six are carried: `User-Agent`, `Referer`,
  `Origin`, `Accept`, `Accept-Language`, `Sec-Fetch-Mode`. `User-Agent` is the
  locator's, else `Webtor/1 (+https://webtor.io)`. Its cookie goes to the
  locator's host only, and only over https: on every hop elsewhere it is
  dropped, and a hop over http onto the locator's host is refused `denied`
  before it is dialed.
- Chunks are written only under a strong `ETag`; without one every miss is read
  through, and fp's edges are checked at every locator its chunks or exact
  reads come from (Piece cache, above). A file's exact read needs no check:
  `If-Match` or `If-Unmodified-Since` holds every request to one version.
  An unpinned clip's other encoding has the same length and `Last-Modified`,
  so a player's small ranges across responses could join two encodings: each
  exact read at a locator waits for its edges (head and tail, 64 KiB each) to
  match. A match is checked once per locator; a mismatch is not kept, so at a
  locator serving another encoding every read checks again before its `404
  changed`, until the locator expires. `cache: off` applies as to any link.
- A refusal of `Locate` is the ID's answer on the pod without a new call:
  `gone`, `changed`, `off`, `denied` and `refused` for 60 s, `unreachable` for
  30 s, `busy` until its `Retry-After`. Each call is an engine run that spends
  the platform's budget.
- `GET` or `HEAD /<ID>/poster.jpg` of a clip is its post's picture, the
  locator's `thumb`. It comes after the store's verdict (ban, stoplist and
  host denials apply) and takes no `enter()` slot. The picture is read with
  the source client (every hop judged, https only, at most 5 redirects, no
  cookie and none of the locator's headers, `Webtor/1 (+https://webtor.io)`,
  15 s), as `Range: bytes=0-1048575`: only the whole object, of at most
  1 MiB, is taken, of any version: a `206` of all of it, or a `200` (a
  server that ignores `Range`) whose `Content-Length`, if any, is at most
  1 MiB; a body past 1 MiB is refused. Its type is read from its first
  bytes: `image/jpeg`, `image/png` or `image/webp`. Answer: `200` with that
  `Content-Type`, `X-Content-Type-Options: nosniff`, `Cache-Control:
  no-store` (`HEAD` without the body); `404` for no `thumb`, `Locate`'s
  `gone`/`changed`/`refused`/`denied`, the picture's 4xx, a bad redirect, a
  denied host, an answer that is not the whole picture or not one of the
  three types; `424` with `Retry-After` for `Locate`'s `busy`, `unreachable`
  or `off`, and the picture's 5xx, 429, timeout or no free slot. The picture
  or its refusal is kept on the locator: one read per locator (30 min). It
  uses the locator in memory or locates as a read does, and never locates
  again nor drops the locator on the picture's refusal. The `thumb` address
  is never logged nor sent anywhere: the refusal line names its host. A
  link's own file is never named `poster.jpg` (a name ends in its media
  type's extension).
- `Locate` is never called for `?stats`, `?warmup`, `?done` or `HEAD` of the
  file (it is for `HEAD` of `poster.jpg`, which needs the picture). A `?stats`
  check asks the source only through a locator already in memory. That
  locator's `gone` or `denied` may be its expiry: the locator is dropped and
  the answer is not taken for the clip's state. Any other answer is taken for
  it, as for a file, and `changed` also drops the version's chunks.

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
| no source slot on the pod or for the site, session budget spent | `424`, `busy` |
| this pod's disk failed (a chunk's temp file not made or not written; chunk 0's fp head and every other chunk's first byte are on disk before the status) | `500`, one Error line |
| cut mid-body (also: 30 s per chunk, no slot or budget for the next chunk, a verdict refused at the next chunk) | connection drop (THP resumes with `Range` and requires `206`); a cut before a chunk (busy, verdict, source refusal) logs one Info line by ID, chunk and class and counts `requests_total` by that class, not `ok` |

`Locate`'s refusals answer by their class:

| `Locate` | Answer |
|---|---|
| `unsupported`, `unavailable`, `login`, `geo` | `404`, `gone` |
| `no_format` | `404`, `changed` |
| `refused` (a post's 403: on its own it opens no breaker) | `404`, `denied` |
| `local`, `signed` (the page matches a `secret` pattern now) | `404`, `refused` |
| `off` | `424`, `off` |
| `rate_limited`, `resolver_busy`, `platform_breaker` | `424`, `busy`, `Retry-After` |
| `network`, `timeout`, `broken`, `norange`, any other class, a failed call | `424`, `unreachable` |

`Retry-After` is 900 for `rate_limited`, else the resolver's
`retry_after` (30 when it is not a number or is not above 0, at most 900). It
holds on the pod: until it passes, `Locate` of that ID is not called.

All but `building` (Э5) are answered now.

## Flags

| Flag | Env | Default | Meaning |
|---|---|---|---|
| `--host` | `WEB_HOST` | all | listening host |
| `--port` | `WEB_PORT` | `8080` | HTTP port |
| `--data-dir` | `DATA_DIR` | `os.TempDir()` | root of the shards (`<dir>*` as in the seeder) |
| `--stream-stall-timeout` | `STREAM_STALL_TIMEOUT` | `10m` | cancel a response with no progress for this long; `0` disables |
| `--per-torrent-cache-budget` | `PER_TORRENT_CACHE_BUDGET` | `50GB` (2³⁰ per GB) | most chunks of one link kept on disk, the seeder's torrent budget; `0` is no ceiling |
| `--link-deny-hosts-file` | `LINK_DENY_HOSTS_FILE` | none: no host denied | file of hosts whose links are refused (key `LINK_DENY_HOSTS` of ConfigMap `links`), re-read every 30s; `*` refuses every link; checked on every hop |
| `--link-cache-file` | `LINK_CACHE_FILE` | none: the cache is on | file of the cache switch (key `cache` of ConfigMap `links`), re-read every 30s; `off` turns the piece cache off |
| `--link-own-hosts` | `LINK_OWN_HOSTS` | none | our own hosts, comma-separated; a source or a redirect onto their sites (eTLD+1) is refused |
| `--torrent-store-host` | `TORRENT_STORE_SERVICE_HOST`, `TORRENT_STORE_HOST` | none: every link read answers `424 off` | torrent-store gRPC host |
| `--torrent-store-port` | `TORRENT_STORE_SERVICE_PORT`, `TORRENT_STORE_PORT` | `50051` | torrent-store gRPC port |
| `--link-sources-allow-private` | `LINK_SOURCES_ALLOW_PRIVATE` | `false` | lets sources on private networks (RFC 1918, `fc00::/7`) be read; loopback, link-local and the other local classes stay refused |
| `--link-resolver-local-host` | `LINK_RESOLVER_LOCAL_SERVICE_HOST` | none: every clip read answers `424 off` | set by Kubernetes from the Service `link-resolver-local` |
| `--link-resolver-local-port` | `LINK_RESOLVER_LOCAL_SERVICE_PORT` | `50051` | no `LINK_RESOLVER_LOCAL_PORT` fallback: Kubernetes puts `tcp://…` there |
| probe, Prometheus, pprof, shutdown flags | as in common-services | `8081`, `8083`, `8082` | |

Sources are read on ports 80 and 443 only, at public addresses (judged at
connect, after name resolution), with at most 5 redirects, each hop checked.

Start lines of the dependencies:

```
link deny hosts: off, LINK_DENY_HOSTS_FILE is not set
link deny hosts: <path>, re-read every 30s
link cache switch: off, LINK_CACHE_FILE is not set (the cache is on)
link cache switch: <path>, re-read every 30s
link store: off, TORRENT_STORE_SERVICE_HOST is not set (every link read answers 424 off)
clips: off, LINK_RESOLVER_LOCAL_SERVICE_HOST is not set
clips: on, link-resolver-local <host>:<port>
```

A torrent-store without `PullLink` (below 2.2) logs once
`torrent-store has no PullLink, links are off`, and reads answer `424 off`.

## Metrics

`link_seeder_recovered_panics_total` counts handlers that panicked and were
answered `500`.

All `link_seeder_*` series with known labels start at 0:
`requests_total{outcome}` (the class of a refusal as `X-Link-Error` names it,
else `ok`, `not_found`, `overloaded`, `method`, `error` for a failure of the
pod's disk; a `?stats` stream and `?warmup` count in none),
`upstream_requests_total{kind,outcome}` (`chunk`, `exact`, `check`, `head`,
`tail`, `watch`, `poster`), `bytes_total{dir,from,viewer}` (`viewer` is `self` when
the session is the one that fetched the chunk, `unknown` when the pod's
memory no longer holds who did), `upstream_ttfb_seconds`, `inflight`,
`cache_chunks_total{op}`, `locate_total{outcome}` (`ok`, `gone`, `denied`, `changed`,
`refused`, `off`, `unreachable`, `busy`; one per `Locate` call), `fp_mismatch_total{at}` (`id`: a
match that holds for the ID; `locator`: a clip without a strong `ETag`, at one locator), `cache_bytes{shard,kind}`
(counted every 10 minutes) and `hot_bytes_total{resource_id}` (IDs past 1 GiB
sent in a UTC day, at most 5).

## Build

```
go test -race -count=1 ./... && go vet ./...
go build -o link-seeder .
```
