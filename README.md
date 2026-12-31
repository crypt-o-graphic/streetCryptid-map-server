# streetCryptid map server

A privacy-quantized map tile API for the streetCryptid app. One custom Go server
is the **only** public map endpoint; [Martin](https://github.com/maplibre/martin)
runs as a private localhost-only sidecar serving a world-wide OpenMapTiles
`planet.pmtiles` dataset (z0–14).

The server enforces a hard privacy boundary that **cannot be weakened by
configuration**: raw XYZ is public only for z0–10, and fine detail (z11–14) is
reachable exclusively through a fixed-z10 privacy bundle. The API learns a
request's ~25 km z10 ancestor but never which child tile the user is looking at.

> This provides coarse location quantization, not anonymity or private
> information retrieval.

## How it works

```
Ingress / Service (only :8080)
        │
        ▼
   map-api :8080 ──┐
        │          ├── persistent checksummed bundle cache (PVC)
        │          └── direct read-only active PMTiles (fine bundles)
        ▼
  localhost:3000  Martin sidecar ── read-only active planet release
        ▲
 init container (bootstrap) ── activates a verified release on the tile PVC
 updater sidecar ─────────── stages verified releases, patches this Deployment
```

### Public API

| Method | Path | Zoom | Behavior |
| ------ | ---- | ---- | -------- |
| `GET`/`HEAD` | `/planet/{z}/{x}/{y}` | 0–10 | Proxies Martin MVT bytes, gzip-encoded as stored when the client accepts gzip (inflated otherwise); `Cache-Control: public, max-age=86400`, `Vary: Accept-Encoding`. |
| `GET`/`HEAD` | `/planet/{z}/{x}/{y}` | 11–14 | **404 without contacting Martin.** |
| `GET` | `/planet/bundle/v1/{x10}/{y10}/{tileZoom}` | 11–14 | Returns the complete descendant set as one SCB1 bundle. |
| `GET`/`HEAD` | `/planet/bundle/v2/{x10}/{y10}/{tileZoom}` | 11–14 | Progressive SCB2 stages; complete cached representations support byte ranges. |
| `GET`/`HEAD` | `/planet/bundle/v3/{x10}/{y10}/{tileZoom}` | 11–14 | Progressive SCB3: per-tile gzip entries, z14 split into structure and labels stages; byte ranges as v2. |
| `GET`/`HEAD` | `/planet/bundle/v4/{x10}/{y10}/{tileZoom}` | 11–14 | Progressive SCB4: v3's framing over slimmed tiles, ground before buildings and labels; byte ranges as v2. |
| `GET`/`HEAD` | `/terrain/{z}/{x}/{y}` | 0–10 | One Terrarium WebP DEM tile (204 over open sea). **404 above z10**, and on every terrain route when no terrain archive is installed. |
| `GET` | `/terrain/bundle/v1/{x10}/{y10}/{tileZoom}` | 11–12 | Every DEM tile under the z10 anchor as one SCB1 bundle (raw entries, each an image). |
| `GET` | `/livez` `/readyz` `/metrics` | — | Health + Prometheus metrics (metrics is cluster-internal). |

A z`N` bundle contains every descendant under the fixed z10 anchor:
z11→4, z12→16, z13→64, z14→256 entries, deterministic row-major order. The wire
format (`SCB1`) is the server side of the app parser in
`streetCryptid/src/features/map/tiles/tile-bundle.ts` — the golden fixture in
`testdata/scb1-z11.golden` locks the byte layout.

Fine bundles read the active PMTiles file **directly**, without per-descendant
HTTP fanout through Martin. Martin still serves raw z0–10 and supplies the
readiness catalog. The v1 media type, outer gzip, SCB1 layout, deterministic
descendant ordering, and ETag format are unchanged.

### Progressive/resumable SCB2

V2 accepts only the same fixed z10 anchor and requested zoom. Query parameters
(including child hints), request bodies, and non-z10 anchors are not supported.
It never accepts a viewport, child tile, or target-dependent priority.

The response is `application/vnd.streetcryptid.tile-stream`, with
`Cache-Control: public, max-age=86400, no-transform` and **no HTTP
Content-Encoding**. Gzip belongs to each stage, not to the HTTP representation.
All integers below are unsigned big-endian:

| Header offset | Bytes | Value |
| --- | --- | --- |
| 0 | 4 | ASCII `SCB2` |
| 4 | 1 | Version `2` |
| 5 | 1 | Anchor zoom `10` |
| 6 | 1 | Requested tile zoom |
| 7 | 1 | Reserved `0` |
| 8 | 4 | Anchor x10 |
| 12 | 4 | Anchor y10 |
| 16 | 4 | Stage count |

The header is exactly 20 bytes. Requested z14 has stages **[13, 14]**; all other
requests have one stage **[tileZoom]**. Each frame has a 40-byte prefix:
compressed length at offset 0 (4 bytes), raw SCB1 length at offset 4 (4 bytes),
and SHA-256 of the raw SCB1 at offset 8 (32 bytes). The complete gzip-compressed
SCB1 payload immediately follows. Each stage contains **all** descendants of
the same anchor, validated in row-major order. Raw stages are capped at 64 MiB,
compressed stages at 65 MiB, and the full stream at
`2 * (65 MiB + 40) + 20` bytes.

On an ordinary cold GET, the header and complete z13 overview are written and
flushed **before** starting z14. Concurrent requests for that same stream share
the build; followers can receive the completed representation. A disconnected
client does not cancel the bounded build. A failure after streaming starts
aborts the HTTP stream; clients must require every expected stage, check each
raw length and digest, and never treat a truncated prefix as a complete bundle.
Only a successful full representation enters the v2 cache.

Completed responses advertise `Accept-Ranges: bytes` and support a **single**
`Range: bytes=...` via Go's `http.ServeContent`: closed, open-ended and suffix
ranges, 206/Content-Range, 416 for unsatisfiable ranges, HEAD and conditional
GET. Multipart ranges are ignored (a full 200 response). A cold Range request
may build the whole representation before answering. Resume with the stored
**strong ETag** in `If-Range`; a changed dataset or codec, weak ETag, or date
validator produces a full 200 rather than mixing versions. There is no
Last-Modified validator. The v2 ETag/cache namespace includes the release label,
artifact SHA-256, z10 anchor, requested zoom and
`v2-scb1-gzip-go1.26-r1`. Gzip has timestamp zero; bump the codec identifier when
compressor/encoding changes alter bytes.

A resume at exactly the completed representation length returns 416 with the
current strong ETag and `Content-Range: bytes */N`, including on a cold cache.
This lets a client recognize a fully saved transfer after a crash, but only
when both the saved ETag and byte count match. SCB2 preserves the ETag on 416
without changing Go's global error-header policy; that error response uses
`Cache-Control: no-store, no-transform` and no Content-Encoding. A changed
If-Range still returns the full 200 representation, even at the old end offset.

V2 includes public CORS response headers and an OPTIONS preflight allowing
Range/If-Range/If-None-Match, with ETag/range/length headers exposed. The server
sends `X-Accel-Buffering: no`; any ingress/CDN must also honor no-transform and
avoid response buffering/compression on this route for early stages to arrive
progressively. Proxy timeouts must cover the configured build duration.

Cross-language conformance fixtures for **10/164/357/11**, four empty sentinels:
`testdata/scb2-z11-empty.json` contains raw SCB1, gzip, raw SHA-256 and full SCB2
as hex; `testdata/scb2-z11-empty.scb2` is the exact binary response.
The golden test regenerates them only with `UPDATE_SCB2_FIXTURE=1`.

For local app integration, run the production HTTP handler, direct PMTiles
reader and cache against a tiny generated empty archive (no planet download,
sidecar installation, or deployment):

```powershell
Set-Location C:\Users\june\streetCryptid-map-server
go run .\cmd\fixture-server -listen 127.0.0.1:8089
```

The golden endpoint is `http://127.0.0.1:8089/planet/bundle/v2/164/357/11`
(107 bytes); z14 returns empty, complete stages [13,14]. The command refuses
non-loopback bindings. It uses a temporary cache by default; `-cache-dir` can
select an isolated persistent fixture cache for restart testing. `/readyz`
checks a local empty Martin stub; fine bundles always use the real PMTiles
reader. The fixture command is not included in the production image.

With an existing app checkout and its dependencies installed, a second terminal
can run the cross-language check without modifying app source:

```powershell
bun run .\scripts\check-app-conformance.ts C:\Users\june\streetCryptid http://127.0.0.1:8089
```

This imports the app's actual `TileStreamDecoder`, `StreamingBundleSource` and
`SqliteBundleResumeStore`. It checks golden decoding under byte fragmentation,
live HTTP bytes, SQLite close/reopen prefix resumes, 206, matching end-offset
416, changed-ETag full replacement, and complete z13/z14 stage delivery.
It uses host Bun fetch, SHA-256 and SQLite adapters, not the device-native
Expo implementations. No Bun dependencies are added to the Go server.

### Progressive SCB3

V3 is served alongside v1 and v2, which keep working unchanged. It shares
v2's request validation (fixed z10 anchor and requested zoom; no query string
or body), its response headers (`Cache-Control: public, max-age=86400,
no-transform`, strong ETag, `Accept-Ranges: bytes`, CORS, `X-Accel-Buffering:
no`), its Range / If-Range / 416 behaviour, progressive flushing, build
admission and "only a complete stream is cached" rule. The media type is
`application/vnd.streetcryptid.tile-stream3`.

Two things differ. There is **no gzip around a stage**: each tile entry is its
own gzip member, copied byte for byte from the PMTiles archive (an uncompressed
archive is gzipped per tile), so the app inflates only the tiles it draws. And
the **z14 stage is split by MVT layer** into a `structure` stage and a `labels`
stage, so streets and buildings arrive before house numbers and POIs. Both
stages still contain every descendant in the same row-major order; the split
changes what is inside an entry, never which entries exist. A tile is a
protobuf whose only field is `repeated Layer layers = 3`, so concatenating the
inflated structure and labels entries gives back a tile with every layer.

| Header offset | Bytes | Value |
| --- | --- | --- |
| 0 | 4 | ASCII `SCB3` |
| 4 | 1 | Version `3` |
| 5 | 1 | Anchor zoom `10` |
| 6 | 1 | Requested tile zoom (11–14) |
| 7 | 1 | Reserved `0` |
| 8 | 4 | Anchor x10 |
| 12 | 4 | Anchor y10 |
| 16 | 4 | Stage count |

| Requested zoom | Stages, in order (zoom, part) |
| --- | --- |
| 11, 12, 13 | (z, 0 full) |
| 14 | (13, 0 full), (14, 1 structure), (14, 2 labels) |

Part `0` is every layer, `1` every layer not in the label set, `2` only the
label set. The label set is the constant `{housenumber, poi}`
(`mvt.LabelLayers`); changing it requires a new `scb3.CodecVersion`.

Each frame has a 40-byte prefix: payload length (4 bytes), stage zoom (1),
part (1), reserved `0` (2), SHA-256 of the payload (32). The payload follows
as-is. It is an SCB1 body with flags byte `0x01` (every non-empty entry is one
complete gzip member, starting `1f 8b 08`; an entry inflates to at most
16 MiB). A part with no layers, or a tile empty upstream, is the empty
sentinel. Payloads are capped at 64 MiB and the stream at
`3 * (64 MiB + 40) + 20` bytes.

On a cold z14 GET the header and z13 frame are flushed before z14 is read,
then the structure frame, then the labels frame. Both z14 parts come from one
pass over the 256 tiles and are cached as separate stages. The ETag/cache
namespace includes `v3-scb1gz-go1.26-r1`; recompressed entries use Go's
default gzip level with no name or timestamp, so they are deterministic for a
Go version. `mapapi_bundle_v3_total` counts v3 requests.

Fixtures for **10/164/357** with every descendant empty:
`testdata/scb3-z11-empty.scb3` (one stage) and `testdata/scb3-z14-empty.scb3`
(three stages), with `.json` companions holding each stage payload and its
SHA-256 as hex. The fixture server returns them byte for byte; the golden test
regenerates them only with `UPDATE_SCB3_FIXTURE=1`. `scripts/bundle-stat.py`
reports stage, tile and per-layer sizes for any SCB2, SCB3 or SCB4 stream.

### Progressive SCB4

V4 is served alongside v1, v2 and v3, whose responses, ETags and cache keys
are unchanged. It is SCB3 in every respect not listed here: request validation
(fixed z10 anchor and requested zoom, nothing else), response headers, Range /
If-Range / 416 behaviour, progressive flushing, build admission and queueing,
the 20-byte header and 40-byte frame prefix layouts, the SCB1 payload with
gzip-member entries (flags `0x01`), and the rule that only a complete stream is
cached. The media type is `application/vnd.streetcryptid.tile-stream4`; the
header's magic is ASCII `SCB4` and its version byte is `4`.

It exists because a dense z14 stream spends most of its bytes on things the
map does not need first, or at all. Central Tokyo (anchor 909/403) is 41.0 MB
as v3, and streets, water and parks at street zoom are complete only after
28.2 MB. As v4 it is 32.1 MB, and they are complete after 9.0 MB (ground
2.21 + 6.76 MB, buildings 15.06 MB, labels 8.02 MB).

**Stages.** The list depends only on the requested zoom:

| Requested zoom | Stages, in order (zoom, part) |
| --- | --- |
| 11, 12, 13 | (z, 0 full) |
| 14 | (13, 3 ground), (14, 3 ground), (14, 4 buildings), (14, 2 labels) |

| Part | Name | Layers of the slimmed tile |
| --- | --- | --- |
| 0 | full | every layer except `building`: the ground layers, then the label layers |
| 2 | labels | `poi`, `housenumber` (`mvt.LabelLayers`, as v3's labels part) |
| 3 | ground | every layer except `building`, `poi`, `housenumber` |
| 4 | buildings | `building` only |

Part `1` (v3's structure) is not used. Every stage holds every descendant of
its zoom in the same row-major order; a tile with no layers in a part is the
empty sentinel. Buildings are sent at z14 only: the bake merges them below
that, and the app does not draw them. Concatenating the inflated ground,
buildings and labels entries of one tile gives a valid tile with all three.
The stream is capped at `4 * (64 MiB + 40) + 20` bytes.

**Slimming.** Every tile is re-encoded (`mvt.Slim`) before it is split:

- The layers `boundary`, `water_name` and `aerodrome_label` are left out.
- In the layers below, a feature keeps only the listed keys, plus the name
  keys `name`, `name:en`, `name_en`, `name:latin`, `name_int` wherever they
  occur. The layer's keys and values tables are pruned to what is still
  referenced and renumbered in order of first use.

  | Layer | Keys kept besides names |
  | --- | --- |
  | `transportation` | `class`, `subclass` |
  | `transportation_name`, `landcover`, `landuse`, `aeroway` | `class` |
  | `place` | `class`, `rank` |
  | `poi` | `class`, `subclass`, `rank` |
  | `mountain_peak` | `class`, `rank`, `ele`, `ele_ft`, `customary_ft` |
  | `housenumber` | `housenumber` |
  | `building`, `water`, `waterway`, `park` | none |

- A feature of any layer above is sent without its id (revision 2). The app
  does not read ids, and they were a tenth of the ground stages and a sixth
  of the labels stage after gzip.
- A `poi` feature with none of the name keys is removed.
- A layer left with no features is omitted. A layer not named above is sent
  as stored.

Nothing else changes. Features keep their order, and a feature's type and
geometry are the stored bytes; so are a layer's name, extent and version, and
each kept value. The lists are what the app's decoder reads (`ingest_layer`
and `map_name` in its `mvt.rs`); a key or layer the app starts to read must be
added here first. The output depends on the stored tile alone, so a rebuild is
byte-identical.

**ETag and cache namespace.** The strong ETag is the quoted string

```
v4-scb1gz-go1.26-r1-slim<N>:<release>:<archive sha256>:10:<x10>:<y10>:<zoom>
```

where `<N>` is `mvt.SlimRevision` (now `2`; `1` kept feature ids). Changing any list above, or how a
layer is re-encoded, requires a new revision, which replaces every cached
stream and makes a client's saved prefix fail its `If-Range` (a full 200)
instead of being joined to bytes made under other rules. A test pins the lists
to the revision. `mapapi_bundle_v4_total` counts v4 requests.

On a cold z14 GET the header and the z13 ground are flushed before z14 is
read; the three z14 parts come from one pass over the 256 tiles, are flushed
in order, and are cached as separate stages.

Fixtures: `testdata/scb4-z11-empty.scb4` and `testdata/scb4-z14-empty.scb4`
(10/164/357, every descendant empty; `.json` companions as for v3) lock the
framing, and `testdata/mvt-slim-sample.json` holds one raw tile with a layer
of every kind beside its ground, buildings, labels and full parts, as hex.
Regenerate them only with `UPDATE_SCB4_FIXTURE=1`.

#### Real tiles on a workstation

The fixture server can serve real tiles without the planet archive, out of v3
streams saved from a server. Development only: it is a flag of the fixture
command, which binds loopback only and is not in the production image.

```bash
mkdir streams && curl -o streams/tokyo-14.scb3 <tile-url>/bundle/v3/909/403/14
go run ./cmd/fixture-server -listen 127.0.0.1:8089 -replay streams
curl -o tokyo-14.scb4 http://127.0.0.1:8089/planet/bundle/v4/909/403/14
```

Every `*.scb3` in the directory is loaded and served under its own anchor
through the real v1 to v4 handlers and cache; a z14 stream provides z13 and
z14, and a z11, z12 or z13 stream its own zoom. Anything not covered is empty.
The v3 route gives a saved stream back byte for byte. `curl --limit-rate
1250k` stands in for a 10 Mbit/s phone.

### Persistent cache and bounded builds

The default cache budget is **4 GiB of representation payloads**, on a **6 GiB
ReadWriteOnce PVC** (or `persistence.cache.existingClaim`). The extra space covers
file metadata/allocation and atomic-write headroom. All pods share it
([Replicas](#replicas)), and it survives them.

Each immutable `.bundle` file atomically contains its key, size, SHA-256 and
payload. Startup verifies those records, eight at a time, restores LRU from
last-access mtimes, removes corrupt files and writes abandoned for two minutes,
and trims to the configured byte budget. Legacy unindexed `.scb1gz` files are removed once. Reads recheck integrity
and use a seekable file view, not a whole-response `ReadFile`. Active readers pin
entries; eviction never drops their byte accounting or invalidates a transfer.
If all eviction candidates are pinned, insertion fails explicitly. IO failures
are reported, not silently treated as successful persistence. The index also
has a 100,000-entry cap to bound tiny-file overhead.

V1 and v2 reuse complete gzipped SCB1 stage caches; complete SCB2 files also
include the stage bytes so cache-hit transfers and ranges need only one file.
V3 caches its own stages (gzip-entry SCB1; the z14 structure and labels parts
as two) and complete SCB3 files the same way, and v4 does the same under its own
namespace (one stage per part). All copies count toward the same
LRU budget. Oversized individual cache objects
and explicitly disabled persistence still allow uncached responses.

`BUNDLE_MAX_BUILDS` defaults to **24**: that many whole bundles are built at
once, across all versions. A request that finds every slot busy waits for one,
up to `BUNDLE_QUEUE_WAIT` (default 15s, at most 64 waiting); past either bound
the answer is 503 with `Retry-After`, and `mapapi_bundle_shed_total` counts it
(`mapapi_bundle_queued_total` counts the waits, `mapapi_bundle_queued` is the
queue now). The wait plus `BUNDLE_REQUEST_TIMEOUT` (default 60s, covering every
stage, including detached work) must stay under `HTTP_WRITE_TIMEOUT`.
`BUNDLE_WORKERS` remains **16**, a global bound on tile reads and the per-tile
work done with them, not increased fanout. Subscriber writes have a 5s deadline
so a stalled client cannot hold a build indefinitely.

#### Sizing

A build holds its bundle in memory, so the build limit and the memory limit
move together. `TestBuildCost` measures it from real tiles (save three v3
streams of a dense anchor and point `MAPAPI_COST_STREAMS` at them; the test's
comment has the commands). Tokyo's densest anchor, one build, Go 1.26 on Apple
silicon:

| Bundle | Response | v3 heap | v1 heap | v2 heap | CPU |
| --- | --- | --- | --- | --- | --- |
| z11 | 0.3 MB | 0.5 MB | 3 MB | 4 MB | ~0.01 core-s |
| z12 | 1.4 MB | 3 MB | 11 MB | 17 MB | 0.01 (v3) to 0.06 core-s |
| z14 | 39 MB | 97 MB live, 184 MB with default GC | 168 / 194 MB | 190 / 374 MB | 1.5 to 4 core-s |

Twenty-four of that z14 build at once, with 8 cores and a 4 GiB heap limit,
peaked at 2.2 GiB as v3 and 3.9 GiB as v1 or v2, in 13 to 19 s. A v4 build
costs what a v3 z14 build does: every tile is inflated, re-encoded and
compressed again, on the tile workers. The same Tokyo z14 is 32.1 MB, 1.5
core-s and the same peak heap as v3, alone and 24 at once; a v4 z11 to z13 is
no longer a copy of stored tiles (z12: 0.05 core-s against under 0.01). Nearly every
real build is a z11 or z12 at a hundredth of that.

The chart therefore gives the API **6 GiB** and **8 CPUs** (limits; it requests
448 MiB and a quarter core, a little more than an idle pod uses). The server sets
its Go heap limit to four fifths of the
container limit, which the chart passes as `MEMORY_LIMIT_BYTES` (4.8 GiB here;
an explicit `GOMEMLIMIT` wins), so the collector works harder near the limit
instead of the kernel killing the pod. `GOMAXPROCS` follows the CPU limit by
itself (Go 1.25+). v3 is the cheap path: it copies stored tiles instead of
inflating and recompressing the bundle, never joins a stream's frames in
memory, and its z14 split is spread over the tile workers; a v1 or v2 z14 build
is one core of gzip for seconds. To raise `BUNDLE_MAX_BUILDS`, add about 165 MB
of memory limit per build, and a core per three.

The disk cache is safe at this parallelism: files are written and synced
outside its lock, with their bytes reserved first so writes in flight stay in
the budget, and a hit's integrity hash runs outside it too. Its **4 GiB** budget
holds about fifty dense z14 anchors (a stream and its stages are both kept);
raise `api.cache.maxBytes` and the PVC together for a larger fleet.

`RATE_LIMIT_PER_SEC`/`RATE_LIMIT_BURST` are per client. Behind an ingress the
socket peer is the ingress, so set `TRUSTED_PROXY_CIDRS` (`api.trustedProxyCIDRs`)
to the proxies' addresses: a request from one of them is limited by the last
`X-Forwarded-For` address that is not itself a trusted proxy. Left empty, every
user behind the ingress shares its buckets. A peer that is not listed is never
believed about who it is.

#### Replicas

`replicaCount` is **1** by default. More pods share one copy of the archives and
one bundle cache. All of them run on one node, which the default `affinity` sees
to: both volumes are ReadWriteOnce, and the locks and the cache rely on a shared
kernel, so do not spread the pods even over volumes that would allow it. Two pods
therefore cover a crash, a deploy and a data update, but not the loss or reboot of
their node.

- **Updates roll**, with a single replica too. A new pod checks the planet and
  the bundle cache first, and only then replaces an old one. That one serves for
  another 10 s, until every proxy has noticed, and finishes the responses in
  flight (`terminationGracePeriodSeconds` covers both). The node needs room for
  one more pod meanwhile.
- **Pods that start together**, after a reboot for example, check the planet in
  turn. The first serves after one check, the second after two; side by side they
  would share the volume's speed and both need two.
- **The bundle cache's directory is its index.** A pod finds the bundles another
  one built, and all of them keep to one byte budget and one LRU order. No lock
  is needed: files appear whole, by rename, and every read checks the hash.
- **The tile volume has locks**: `.start.lock` for taking turns and `.install.lock`
  for one download or import at a time, which no pod waits for while it has a
  valid release. A release that a pod serves is locked too, and never pruned.
  They are kernel locks (`flock`), so they end with their process and never go
  stale.
- **During a data update** old and new pods serve different datasets side by side.
  Each pod keeps to the one its init container pinned in `TILE_POD_DIR`, even if
  one of its containers restarts. A bundle's ETag and cache key name its dataset,
  so a download that resumes on another pod never joins two of them.
- **Rate limits and metrics are per pod.** With two pods a client gets up to twice
  the configured rate.
- **No PodDisruptionBudget** by default: it would block draining the node, because
  the replacement for an evicted pod can only run on that same node.
- **Moving to another node** (`nodeSelector`) needs `strategy.type=Recreate` for
  that one upgrade. A rolling one waits forever: the volumes cannot follow while
  an old pod still runs.

There is no HPA template. The chart needs Kubernetes 1.30 or later (`preStop.sleep`).

The local reader supports PMTiles **v3 MVT**, internal and tile compression
**none/gzip**, Hilbert IDs, root/leaf directories, sparse entries and RLE.
It bounds individual decoded tiles at 16 MiB, decoded directories at 8 MiB /
262,144 entries, directory traversal at four levels, and its leaf-directory LRU
at 32 MiB / 4,096 directories. Invalid offsets, truncation, overflow, gzip
failures, cycles and unsupported compression fail explicitly; there is **no
Martin fallback** in the serving binary. The verified active release's file is
opened once and pinned for the server lifetime. A missing/inconsistent active
pointer or unsupported archive prevents startup rather than using an
`unknown` dataset namespace.

### The privacy boundary is compiled in

`internal/privacy` holds three `const` values (`privacyAnchorZoom=10`,
`maxPublicRawZoom=10`, `maxBundleZoom=14`). They are **not** env vars, flags,
Helm values, or ConfigMap fields. `helm/.../values.schema.json` rejects the keys
`maxPublicRawZoom`, `privacyAnchorZoom`, `allowRawFineTiles`, `disablePrivacy`,
`bundleAnchorZoom`, and `maxBundleZoom`. Tests prove the boundary can't move.

## Self-bootstrapping tile data

The planet is **never** baked into an image or the chart. An external
workstation/CI job bakes `planet.pmtiles` and publishes a signed manifest
(`scripts/bake-planet.*`, `scripts/publish-release.*`). In-cluster:

- **init container** (`tiles bootstrap`) activates a verified release before
  Martin starts; an empty PVC bootstraps from the signed artifact. A valid local
  release starts even when the artifact host is down.
- **updater sidecar** (`tiles watch`, on by default) polls the small signed
  manifest, stages a newer verified release, and patches **only this**
  Deployment's pod-template annotation. Kubernetes replaces the pods, and the
  init container of the first new one activates the pending release.

Every release is verified end to end: Ed25519 signature over the exact
`manifest.json` bytes, size, SHA-256, PMTiles zoom range, and OpenMapTiles
metadata. A failed download/signature/hash leaves the active release untouched;
at least two releases are retained for rollback. An older one that a pod still
serves is removed later, before the next update. The signing private key never
enters the cluster.

### Checking the planet

Every start reads the whole archive and checks its SHA-256, so the time to the
first tile is mostly how fast the volume can be read. Measured on an 82 GB planet
on a Longhorn volume whose only replica was on another node, over 1 Gbit/s:

| Reads | Speed | 82 GB | A 16 KiB read meanwhile |
| --- | --- | --- | --- |
| 32 KiB, one at a time (up to 0.10.0) | 32 MB/s | 43 min | not measured |
| 1 MiB, 4 at once | 78 MB/s | 17 min | 22 ms |
| **1 MiB, 8 at once** | **99 MB/s** | **14 min** | **71 ms** |
| 1 MiB, 16 at once | 98 MB/s | 14 min | 208 ms |

A 16 KiB read took 3 ms with the link quiet. Eight at once fills that link, so
only a faster one, or a replica on the pod's node, makes a start shorter.

A plain SHA-256 runs front to back on one core. For a faster volume, a release
that passed gets a `blocks.json` beside its archive: the SHA-256 of the SHA-256s
of its 1 MiB blocks, which every core checks together. Later starts still read
every byte, and check it against that instead. The file is only a shortcut: if
it is missing, damaged or does not match, the manifest's SHA-256 decides, so it
can be deleted at any time and never makes a good release invalid. Signed
releases do not use it, because the signature does not cover it.

### In-cluster bake (no external download)

If you'd rather **produce** the planet on the cluster than host it externally,
enable `tiles.bake` (with `tiles.autoUpdate.enabled=false`) and configure
`tiles.bake.s3.endpoint`, `bucket`, and `credentialsSecret`. The existing Secret
must contain `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, scoped to that
bucket. S3-compatible, path-style endpoints are supported, including SeaweedFS
scratch buckets. Replication and backup policies are independent of resuming.

The builder and importer are **separate Jobs**. The builder mounts only its
scratch PVC; it never mounts the serving volume. The importer mounts only the
serving PVC and polls S3 for the latest committed artifact every 15 minutes.
A copy, storage, or deployment-notification failure retries import, not baking.
The internal S3 path is trusted like the previous in-cluster bake; the external
download path still requires a signed HTTPS manifest.

The Kubernetes Job name is the build ID (`BAKE_RUN_ID`). Automatic Pod retries
keep that ID. A run freezes the profile JAR hash, options, and source checksums;
changing options under the same ID is rejected. Each run has its own scratch
directory, so an unconditional Planetiler `--force` cannot erase another run's
completed output. Previously completed, untracked scratch files are not adopted
or deleted automatically.

**Resume boundaries:**

- Planetiler keeps the sorted feature database, string tables, and chunk
  manifest with `--reuse_featuredb=true`. Once complete, the runner checkpoints
  those immutable files to S3 while archive encoding proceeds. A retry restores
  them and skips source processing and sorting. Before this boundary, interrupted
  source processing must still restart; this is not per-OSM-record checkpointing.
- A successfully finalized local archive gets an atomic completion marker.
  Publication retries skip Java entirely. S3 multipart upload IDs are persisted
  locally and already-uploaded parts are reused after a Pod restart.
- The ready pointer is written only after the artifact upload and its manifest
  are complete. Import downloads use conditional byte ranges into a persistent
  `.part` file, verify size and SHA-256, and install with a stable release ID.
  A retry also recognizes an archive already moved into its release directory.

If a Job exhausts its retries or seven-day deadline, create another Job with
the **original** `BAKE_RUN_ID`; a new ID deliberately starts a new build.
For example, set `tiles.bake.runID` to the failed Job's name before creating
the replacement, then clear it before scheduling a genuinely new build.
S3 multipart parts require the local upload-state files to resume; loss of that
state restarts that file's upload, not any already-committed bake phase.

The bake is boxed in so it can't starve the cluster: pinned to one node,
CPU/memory limited, Planetiler `--threads`/`-Xmx` bounded, the low-memory mmap
profile (nodemap spills to SSD), a capped OSM download bandwidth, and a
suspended-by-default schedule. A planet bake still wants ~64 GB RAM, ~500 GB
scratch, and ~a day — pin the serving Deployment and importer to the same node
so they can share the ReadWriteOnce tile volume (to move a running server there,
see [Replicas](#replicas)).

```bash
helm upgrade --install maps helm/streetcryptid-map-server \
  --set tiles.autoUpdate.enabled=false \
  --set tiles.bake.enabled=true \
  --set tiles.bake.s3.endpoint=http://seaweedfs-s3.seaweedfs.svc.cluster.local:8333 \
  --set tiles.bake.s3.bucket=scratch-map-bakes \
  --set tiles.bake.s3.credentialsSecret=map-bake-s3 \
  --set nodeSelector."kubernetes\.io/hostname"=delphinium
# trigger the bake on demand:
kubectl create job maps-bake-now --from=cronjob/maps-streetcryptid-map-server-bake
```

The image also accepts `check`, which exercises a real multipart upload and
byte-range download against the configured S3 endpoint without baking. Raw
Planetiler arguments still work for external scripts and regional tests.
Build it from the repository root with
`docker build -f planetiler/Dockerfile -t streetcryptid-planetiler .`.

#### Land cover below z7

The bake runs `streetcryptid-planetiler` (built from `planetiler/`), not stock
Planetiler. It is the OpenMapTiles profile at a pinned commit with one patch
(`planetiler/landcover-low-zoom.patch`): OSM `landcover` (wood, grass,
farmland, wetland, sand, rock, ice) starts at **z5** instead of z7. Upstream
carries only Natural Earth glaciers below z7, so the app, which fetches one zoom
coarser than its camera, drew bare land up to camera z8 and then the whole
forest at once. z5–6 are generalized the way upstream does z7 (features under
2 px dropped, the rest merged), so they hold the larger forests and the finer
patches arrive by z7.

The image takes the same arguments as `ghcr.io/onthegomap/planetiler`, and the
stock image still works in its place (it just bakes no land cover below z7). The
change reaches the app only after a re-bake. CI bakes Luxembourg to z7 with the
image and checks that z6 now carries forest and z4 still does not
(`planetiler/check_landcover.py`). To move the pin, bump `OMT_COMMIT` to a planetiler-openmaptiles commit built against the
Planetiler version you want, and check that the patch still applies and the
landcover tests it rewrites still pass (the Docker build runs them).

### Terrain (the /terrain DEM)

The app shades parkland from elevation — hillshade, dotted contours, a treeline.
That elevation is the Copernicus DEM GLO-30 (GLO-90 where the 30 m product is
withheld), baked by `terrain/bake_terrain.py` into **Terrarium-encoded WebP tiles,
z0–12, integer metres** and served from `<dataDir>/terrain/terrain.pmtiles`:

- **Same privacy boundary as the vectors.** z0–10 is public XYZ; z11–12 only
  leaves as the complete z10-anchored bundle (`privacy.MaxTerrainZoom = 12`,
  compiled in like every other boundary). An archive deeper than z12 is refused
  at import and at startup.
- **Optional.** Without the archive every `/terrain` route answers 404 and the
  app draws parkland flat (its "canopy" texture). A present-but-invalid archive
  fails startup rather than silently looking absent.
- **Integer metres, not terrain-RGB's 0.1 m.** The app quantizes elevation to
  8-bit contour bands; the tenths are noise that defeats WebP. A hilly z12 tile
  is ~15–30 KB, a full z0–12 bake on the order of 100 GB — size
  `persistence.tiles.size` for it. All-sea tiles are not written (the app reads
  a missing tile as 0 m).
- **Bake** in-cluster with `tiles.terrainBake.enabled=true` (a suspended
  CronJob; image `streetcryptid-terrain-bake`, built from `terrain/`). It reads
  the public COGs in place over HTTPS and is **resumable**: progress lives in a
  SQLite staging DB on its scratch volume, so a retried pod continues at the next
  1-degree cell. The Job's last step is `tiles import-terrain`, which moves the
  archive into place and has the pods replaced. `--bbox` (`tiles.terrainBake.bbox`)
  bakes a region; CI bakes one Kyoto cell and imports it with the Go server on
  every PR.

```bash
kubectl create job maps-terrain-now --from=cronjob/maps-streetcryptid-map-server-terrain-bake
# locally, against a regional bake:
docker build -t terrain-bake terrain
docker run --rm -v "$PWD/out:/work" terrain-bake --output /work/terrain.pmtiles \
  --workdir /work/wd --bbox 135,34,137,36
go run ./cmd/fixture-server -terrain out/terrain.pmtiles   # serves /terrain on 127.0.0.1:8089
```

Copernicus attribution (required by its licence): "© DLR e.V. 2010-2014 and
© Airbus Defence and Space GmbH 2014-2018 provided under COPERNICUS by the
European Union and ESA; all rights reserved".

## The binary

One static, non-root, distroless image; its subcommands:

```
streetcryptid-map-server serve            # the public API
streetcryptid-map-server tiles bootstrap  # init container
streetcryptid-map-server tiles watch      # updater sidecar
streetcryptid-map-server tiles verify     # verify the active local release
streetcryptid-map-server tiles prune      # remove old releases that no pod serves
streetcryptid-map-server tiles import <file> [version]          # install a planet bake
streetcryptid-map-server tiles import-terrain <file> [version]  # install a terrain bake
```

## Build & test

```bash
go test ./...            # unit + golden + integration (fake Martin, signed manifest)
go test -race ./...      # concurrency (needs cgo; runs in CI/Dockerfile build stage)
go vet ./...
docker build -t streetcryptid-map-server .
```

Runtime configuration is operational only (see `internal/httpapi`, `cmd/server`):
`MARTIN_URL`, `BUNDLE_CACHE_DIR`, `BUNDLE_CACHE_MAX_BYTES`, `BUNDLE_MAX_BUILDS`,
`BUNDLE_QUEUE_WAIT`, `TRUSTED_PROXY_CIDRS`, `MEMORY_LIMIT_BYTES`,
`BUNDLE_WORKERS`, `TILE_DATA_DIR`,
`TILE_MANIFEST_URL`, `TILE_MANIFEST_PUBLIC_KEY_FILE`, `TILE_UPDATE_INTERVAL`, etc.
The privacy constants are absent from configuration by design.

## Deploy

```bash
helm upgrade --install maps helm/streetcryptid-map-server \
  --set image.tag=<semver> \
  --set tiles.manifestURL=https://artifacts.example.com/manifest.json \
  --set tiles.publicKey=<ed25519-hex> \
  --set ingress.enabled=true --set ingress.host=martin.junephilip.com
```

Only port 8080 is exposed; Martin's 3000 is never in a Service, Ingress,
`hostPort`, or `LoadBalancer`. The chart ships a scoped Role (get/patch this one
Deployment), NetworkPolicy, optional ServiceMonitor/PDB/Ingress, and a `helm
test` connection pod.

## CI/CD

`.github/workflows/ci.yml` runs `go vet` + `go test -race` on every push/PR.
`.github/workflows/release.yml` builds a multi-arch image and pushes to GHCR with
semver tags on git tags `v*` (plus `sha-<commit>`), so a cluster running Flux
`ImagePolicy`/`ImageUpdateAutomation` can auto-bump to new semver releases.

```
docker pull ghcr.io/crypt-o-graphic/streetcryptid-map-server:<semver>
```

## Contributing

Contributions are welcome. Before your first pull request can be merged, you'll be asked to sign the
[Crypt-O-Graphic LLC Contributor License Agreement](https://gist.github.com/Cobular/ef952bced7fa633c1ea17c3a27dacc03):
the CLA Assistant bot comments on your pull request with a link, and signing takes one click with
your GitHub account. You keep the copyright to your work; the agreement gives Crypt-O-Graphic LLC a
license to use and relicense it.

## Layout

```
cmd/server            process, config, subcommands, graceful shutdown
internal/privacy      compile-time boundary, XYZ validation, descendant math
internal/scb1         strict SCB1 encoder + size accounting
internal/scb2         progressive framing + raw stage integrity + golden fixture
internal/scb3         SCB3 framing (gzip-entry stages, z14 layer split) + golden fixtures
internal/scb4         SCB4 framing (ground / buildings / labels stages) + golden fixtures
internal/mvt          MVT layer split without re-encoding (v3); slimming re-encode (v4)
internal/replay       development tile source: tiles out of saved SCB3 streams
internal/pmtiles      bounded direct PMTiles v3 file reader + directory LRU
internal/martin       bounded localhost Martin client
internal/cache        disk LRU bundle cache + in-flight dedup
internal/httpapi      routes, coarse + bundle handlers, health, metrics, limits
internal/tilesync     signed manifest, resumable download, releases, updater, k8s patch
helm/                 chart (API + private Martin + bootstrap + updater)
scripts/              bake / publish / verify (workstation/CI)
terrain/              Copernicus DEM → Terrarium WebP PMTiles bake (Python + GDAL image)
scripts/bundle-stat.py  stage / tile / layer size report for SCB2, SCB3 and SCB4 streams
```
