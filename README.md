# RFObserver

RFObserver (or RFObs) is a python application to monitor, visualize and process RF (Radio Frequency) spectrum using SDRs with a live Web UI. It is been developed for continuous RFI detection, monitoring and enforcement at the Hat Creek Radio Observatory using [OpenZMS](https://openzms.net/). Radio Observatories are very sensitive to local RF transmissions since they overpower weak RF signals that are inherently emitted due to physical processes by bodies in space such as the Sun. This makes observatories require stringent control over RF transmission. RFObserver in tandem with OpenZMS opens up a  possibility to use the RF spectrum dynamically when the observatory is not observing or observing only in a certain spectrum. 

The instantaneous bandwidth for RFObs is configurable and depends on the SDR and compute available. The current version deployed and being tested uses the B205mini SDR and the Jetson Nano Super for compute.

![RFObserver](assets/rfobs.png)

RFObserver supports configurable add-ons to the post processing pipeline for demodulation. Currently, FM demoulation is supported. It has following features:

- Continuous full-duty-cycle IQ capture from USRP SDRs (B200/B205mini tested), with frequency sweep support.
- Real-time PSD grid + summary PSD computation, IQ statistics (mean/max/median/std/kurtosis).
- Rolling burst detector with dual-threshold hysteresis on per-bin noise floor.
- Trigger-based IQ recording (manual or power-threshold) with a pre-trigger circular buffer; streaming-to-disk or RAM-buffered modes.
- Capture view with waterfall and spectrogram in the Web UI for post analysis; captures download as raw files or SigMF, resumable over HTTP
- Pluggable post-processing add-ons; FM audio demodulation included.
- Configurable via API
- Local WebUI (FastAPI + HTMX): live spectrogram, detection history, capture browser, runtime reconfiguration of every pipeline knob.
- Local SQLite store of detections + capture metadata; long-running with WAL.
- Outbound integration: OpenZMS DST (SigMF observations).
- Mock receiver for development without hardware; integration tests cover the most of the pipeline against synthetic IQ.

## Quick Start

```bash
# Install
pip install .

# Show config
rfobserver config

# Run with mock receiver (no hardware)
RFOBS_MOCK_RECEIVER=true rfobserver run

# Run web UI only
rfobserver web
```

> **`rfobserver: command not found`?** A user install (`pip install .` without a
> virtualenv or `sudo`) places the `rfobserver` script in `~/.local/bin`, which
> is often not on `PATH`; pip prints a `WARNING: The script rfobserver is
> installed in '.../.local/bin' which is not on PATH` when this happens. Add it
> to your `PATH` and reload the shell:
>
> ```bash
> echo 'export PATH="$HOME/.local/bin:$PATH"' >> ~/.bashrc
> source ~/.bashrc
> ```
>
> Or invoke it without touching `PATH`, via the full path
> (`~/.local/bin/rfobserver config`) or as a module (`python3 -m rfobserver config`).

## Fleet master

One sensor can also serve the fleet page, which shows every sensor on the
network (found over mDNS, or added by hand) side by side. To make a sensor the
fleet master, turn on **Fleet > Enabled** on its Config page, Apply, and press
**Restart Now**, or set it in its `.env` and restart the service:

```bash
RFOBS_FLEET_ENABLED=true     # default false
RFOBS_FLEET_PORT=80          # port of the fleet page (default 80)
RFOBS_FLEET_STATE_DIR=fleet  # the fleet's sensor list, relative to the working directory
RFOBS_FLEET_MDNS=true        # find sensors over mDNS (default true)
```

The fleet runs as a child process of the sensor, restarted if it exits, so a
fleet failure never stops capture. Port rule: when the fleet and the sensor
page both want port 80, the sensor page moves to 8080, so the fleet is
`http://<host>/` and the master's own sensor page is `http://<host>:8080/`.
Any other clash leaves the fleet off (health shows why) and the sensor as it
was. Fleet settings take effect at the next start: Restart Now works when
RFObserver runs under systemd (`deploy/rfobserver.service`); otherwise restart
it by hand. `/api/health` reports the fleet under `fleet`.

Before turning on a master:

- Turning the fleet off later leaves the sensor page on 8080. Set
  `RFOBS_WEB_PORT=80` in `.env` to move it back.
- Other fleets that list the master as a manual entry on port 80 must be
  changed to port 8080, or they will show the master's fleet page instead.
- The first start with the fleet on moves the sensor page and rewrites `.env`
  with the settings it holds; comments in `.env` are not kept.
- The fleet shares the service's memory limit (`MemoryMax` in
  `deploy/rfobserver.service`) with the sensor.

To run a fleet page on its own, without a sensor, use `rfobserver fleet`.

## Documentation

- [Downloading captures](docs/downloading-captures.md): Download captures as raw files or SigMF, scripted and resumable.
- [Storage](docs/storage.md): Disk budget, free-space floor, eviction order and retention.
- [Collection statistics API](docs/collection-api.md): IQ recorded per hour and per day, date-range totals, the 7-day average and storage now.
- [Scheduled captures API](docs/schedules-api.md): ms-timed one-off and repeating IQ captures, cut to the sample, per sensor and through the fleet.
- [Burst isolation and attribution](docs/burst-isolation.md): Cut bursts out of the IQ, save them as SigMF, and decode them with rtl_433.
- [GPU PSD (Jetson)](docs/gpu-psd.md): Compute the PSD grid on the Jetson GPU.

## Development

```bash
# Install hatch
pip install hatch

# Run unit tests
hatch run test:unit

# Run integration tests
hatch run test:integration

# Lint
ruff check src/rfobserver/
ruff format --check src/rfobserver/
mypy src/rfobserver/
```

## License

BSD 3-Clause. See [LICENSE](LICENSE).

## Acknowledgement

This work is supported by NSF Cooperative Agreement #2431961.

## Copyright

&copy; 2026 University of Colorado Boulder &mdash; Wireless Interdisciplinary Research Group (WIRG).
