# Dune-Go 1.0

Linux network anomaly observatory written in Go. Standard library only, GPL-3.0-only. Designed for Go 1.27; compatible with Go 1.23 and later.

## Build

```bash
go build -o dune-go .
go test -race ./...
./dune-go --exclude-loopback
```

The monitor reads `/proc/net/dev` and `/sys/class/net` in its current network namespace. No root privileges are normally required. The API binds to 127.0.0.1:8080 by default.

## Usage

```bash
./dune-go --interval 2 --include ens3,lo
./dune-go --quiet --port 8081
./dune-go --config config.json
NO_COLOR=1 ./dune-go
```

CLI flags explicitly supplied override JSON settings. Example configuration:

```json
{"interval":2,"exclude_loopback":true,"event_history":1024,"rate_history":256,"baseline_window":256}
```

## API

```bash
curl http://127.0.0.1:8080/health
curl http://127.0.0.1:8080/v1/status
curl http://127.0.0.1:8080/v1/interfaces
curl 'http://127.0.0.1:8080/v1/events?severity=critical&limit=20'
curl http://127.0.0.1:8080/v1/config
curl http://127.0.0.1:8080/prometheus
```

The health endpoint returns 503 before the first successful sample or when sampling is stale. Prometheus exposes RX/TX bytes per second and the process-lifetime event count. Historical JSON field names `rx_bps` and `tx_bps` represent bytes per second, not bits. Undefined anomaly ratios are JSON null. Monotonic timestamps are process-relative.

## Detection

Rates use monotonic elapsed time and unsigned counter deltas. Counter decreases or interface index changes invalidate rates and reset the baseline. Welford statistics are maintained over a bounded window of admitted samples. Detected anomalies are excluded even when event emission is suppressed by cooldown. Critical escalation bypasses warning cooldown. Link flap counts expire in a rolling time window.

## Operational boundaries

The HTTP server has request deadlines, a header limit and a 32-handler concurrency bound. This is not a connection limit or authentication mechanism. Keep the API on loopback or use an authenticated reverse proxy. Events are in-memory only. The baseline is rebuilt on eviction, so its update cost is linear in window size. A sustained change may require restarting the monitor to relearn the baseline. The console uses a restrained sand and moonlight palette on terminals; redirected output is plain text.

## License

GNU General Public License version 3. See LICENSE.
