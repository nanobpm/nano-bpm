# nano-exporter

nano-exporter is a separate service that sends engine history to
**export-only targets**: targets the server does not query itself. Today
that is Elasticsearch, and a SQLite database of the whole history. Parquet and custom
targets come later.

You do **not** need nano-exporter for the history that Nano searches. The server
writes and reads that itself (see [history-retention.md](history-retention.md)).
Run nano-exporter only when you want history in an export-only target.

## Where to get it

nano-exporter ships with every server release, from the same tag and with the
same version. Each platform the server is released for has a matching
`nano-exporter-<platform>` asset next to
`nanobpm-gateway-rest-server-<platform>` (for example
`nano-exporter-linux-x64`, `nano-exporter-darwin-arm64`,
`nano-exporter-win32-x64.exe`). The platform list is the server's own release
matrix (`.github/c8ctl-build-matrix.json`), so every server platform also gets
nano-exporter.

The assets are on the versioned `nanobpmn-v<version>` release of
https://github.com/jwulf/c8ctl-plugin-nano/releases. The release's
`SHA256SUMS` covers both binaries, and each carries a build-provenance
attestation, checked the same way as the server:

```sh
grep ' nano-exporter-linux-x64$' SHA256SUMS | sha256sum --check --strict
gh attestation verify nano-exporter-linux-x64 --repo nanobpm/nano-bpm \
  --source-ref refs/tags/v<version> \
  --signer-workflow nanobpm/nano-bpm/.github/workflows/publish-c8ctl-binaries.yml
```

On Linux and macOS, make the verified binary executable (release assets are
downloaded without the execute bit), then check the version:

```sh
chmod +x nano-exporter-linux-x64
./nano-exporter-linux-x64 --version   # nano-exporter <version>
```

Run the same version as your servers.

To build it from source instead: `cd server && cargo build --release --bin nano-exporter`.

## How to run it

nano-exporter is configured with environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `NANO_EXPORTER_SECRET` | none (required) | Shared secret the nodes send in `x-nano-exporter-secret`. The service refuses to start without it. |
| `NANO_EXPORTER_BIND` | `127.0.0.1:9700` | Listen address. It serves plain HTTP: put a TLS-terminating proxy in front of a non-loopback bind. |
| `NANO_EXPORTER_ES_URL` | none | Elasticsearch URL. |
| `NANO_EXPORTER_ES_INDEX` | `nano-events` | Index for read-model events. |
| `NANO_EXPORTER_ES_ARCHIVE_INDEX` | `<NANO_EXPORTER_ES_INDEX>-history` | Index for archived history. |
| `NANO_EXPORTER_ARCHIVE_DIR` | none | Also keep a readable directory archive that nodes can serve cold reads from. |
| `NANO_EXPORTER_HISTORY_DIR` | none | Take the [history stream](history-retention.md#send-the-history-to-nano-exporter) into `history.sqlite` in this directory. Without it, `/history/*` answers `501`. |
| `NANO_EXPORTER_MAX_CONCURRENCY` | `64` | Concurrent requests; more get `503` and the node retries. |
| `NANO_EXPORTER_MAX_BODY_BYTES` | 64 MiB | Largest accepted request body. |

```sh
NANO_EXPORTER_SECRET=change-me \
NANO_EXPORTER_ES_URL=http://localhost:9200 \
./nano-exporter-linux-x64
```

Then point the nodes at it: `NANOBPMN_READ_EXPORTER=remote` with
`NANOBPMN_EXPORTER_ENDPOINT=http://localhost:9700/ingest` for read-model
events, and `NANOBPMN_HISTORY_ARCHIVE_ENDPOINT=http://localhost:9700/archive`
to make it the history archive target, with `NANOBPMN_EXPORTER_SECRET` set to
the same secret. `NANOBPMN_HISTORY_SINK_ENDPOINT=http://localhost:9700` (no path)
sends the history stream. [history-retention.md](history-retention.md) describes
all three.
