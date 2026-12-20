# Drageo

Drageo estimates a Linux device's WGS84 position from nearby Wi-Fi access points. Use it directly from the command line or as a local location backend for desktop apps.

## Install a release

Download the Linux x86-64 archive from [GitHub Releases](https://github.com/MeoCag/drageo/releases). It includes both executables, `drageo` and `drageo-geoclue-host`, along with the systemd user units. For v0.2.0, extract and install them with:

```sh
tar -xzf drageo-v0.2.0-linux-x86_64.tar.gz
install -Dm755 -t "$HOME/.local/bin" drageo drageo-geoclue-host
```

## Build and use

Build with a current stable Rust toolchain. NetworkManager provides Wi-Fi observations for the CLI.

```sh
cargo build --release --locked
install -Dm755 target/release/drageo ~/.local/bin/drageo
drageo scan
drageo locate --endpoint https://your-relay.example/wifi/
```

Add `~/.local/bin` to your `PATH` or invoke the binary by its full path. `scan` lists hotspots by signal strength. `locate` returns JSON with `latitude`, `longitude`, `accuracy_m` and `access_points`. It needs at least two nearby hotspots with known coordinates.

Set `DRAGEO_ENDPOINT` or pass `--endpoint` for a [Cellocation-compatible Wi-Fi endpoint](https://www.cellocation.com/api/). A lookup sends the requested hotspot's BSSID to that endpoint. With enough cached coordinates, `drageo locate` works offline. The database lives at `$XDG_CACHE_HOME/drageo/cache.db`, or `~/.cache/drageo/cache.db` when the variable is unset. Override it with `--cache` or `DRAGEO_CACHE`.

## Architecture

- **CLI** reads NetworkManager over D-Bus. It reuses scans up to 30 seconds old and refreshes older scans on demand.
- **Resolver** reads hotspot coordinates from embedded Turso first. It looks up missing coordinates with bounded concurrency, a deadline, and persistent request quotas. Coordinates are fresh for 30 days. Confirmed misses expire after 7 days.
- **Estimator** groups nearby hotspot coordinates and weights them by signal strength and reported accuracy. It returns an estimated position and accuracy radius.
- **HTTP bridge** accepts caller-supplied observations at `POST /v1/geolocate` and `POST /v2/geolocate` using Ichnaea JSON. It prefers a fix from fresh coordinates and can use coordinates up to 7 days past expiry for hotspots in the current scan. Coordinates contributing to the fix become eligible for refresh 3 days before expiry. The socket-activated process sends the response before refreshing eligible hotspots and exits once the refresh finishes or reaches its deadline.

## Desktop integration

Install the user units after installing the binary:

```sh
install -Dm644 -t ~/.config/systemd/user systemd/drageo.socket systemd/drageo@.service
systemctl --user daemon-reload
systemctl --user enable --now drageo.socket
curl --fail http://127.0.0.1:18080/
```

The socket listens only on `127.0.0.1:18080`. `GET /` reports cache and quota counts. The unit defaults to the Cellocation Wi-Fi endpoint. To use a relay, set `DRAGEO_ENDPOINT=https://your-relay.example/wifi/` in `~/.config/drageo/environment`.

For applications that use system location, point GeoClue's Wi-Fi source at Drageo. Add a drop-in such as `/etc/geoclue/conf.d/99-drageo.conf`, or update an existing drop-in with the same setting:

```ini
[wifi]
enable=true
url=http://127.0.0.1:18080/v1/geolocate
```

Enable location access for your desktop session and grant app or site permission when prompted. To stop the listener, run `systemctl --user stop drageo.socket`.

If migrating from the Go bridge, stop its service before starting Drageo on the same port. Run `drageo import-go-cache ~/.cache/cellocation-bridge/cache.json` to reuse existing hotspot records.

### Brave

The `drageo-geoclue-host` executable lets the Brave extension request the system location from GeoClue. If you built from source, install the host with `install -Dm755 target/release/drageo-geoclue-host "$HOME/.local/bin/drageo-geoclue-host"`.

Install the Brave extension separately. Register the host with Brave using a Native Messaging manifest that points to the executable's absolute path and lists the extension's origin in `allowed_origins`.

## Repository layout

| Path | Purpose |
| --- | --- |
| `src/main.rs`, `src/config.rs`, `src/model.rs` | CLI, configuration defaults, and shared types |
| `src/collect/` | NetworkManager Wi-Fi collection |
| `src/providers/`, `src/cache.rs` | Cellocation client and Turso storage |
| `src/locate.rs`, `src/estimate.rs` | Lookup orchestration and position estimation |
| `src/bridge.rs`, `systemd/` | HTTP API and socket activation units |
| `tests/` | HTTP and positioning integration tests |
