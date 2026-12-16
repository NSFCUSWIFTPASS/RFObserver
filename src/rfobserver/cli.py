"""Unified CLI entry point for RFObserver."""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="rfobserver",
        description="RFObserver -- continuous RF monitoring sensor",
    )
    parser.add_argument(
        "--version",
        action="store_true",
        help="Print version and exit",
    )
    parser.add_argument(
        "--log-level",
        default=None,
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Override log level",
    )

    subparsers = parser.add_subparsers(dest="command")

    # run -- start the full pipeline
    subparsers.add_parser("run", help="Start the sensor pipeline")

    # web -- start only the web UI (for development)
    subparsers.add_parser("web", help="Start only the web UI server")

    # config -- show current configuration
    subparsers.add_parser("config", help="Show current configuration")

    # replay -- run a recorded SigMF capture through the detection pipeline
    replay_p = subparsers.add_parser(
        "replay", help="Replay a recorded SigMF capture through the pipeline"
    )
    replay_p.add_argument(
        "capture", help="Path to a .sigmf-data/.sigmf-meta (or base), or a raw .dat"
    )
    replay_p.add_argument("--num-bins", type=int, default=None, help="FFT bins (default: auto)")
    replay_p.add_argument(
        "--threshold-db", type=float, default=None, help="Burst detection threshold (dB)"
    )
    replay_p.add_argument("--time-resolution-ms", type=float, default=0.2)
    replay_p.add_argument(
        "--max-seconds",
        type=float,
        default=None,
        help="Replay only the first N seconds of the capture (default: whole file)",
    )
    replay_p.add_argument(
        "--sample-rate",
        type=float,
        default=None,
        help="Sample rate (Hz) for a raw .dat with no SigMF sidecar; enables raw mode",
    )
    replay_p.add_argument(
        "--center",
        type=float,
        default=0.0,
        help="Center frequency (Hz) for a raw .dat (default: 0)",
    )
    replay_p.add_argument(
        "--datatype",
        default="ci16_le",
        choices=["ci16_le", "cf32_le"],
        help="Interleaved I/Q datatype for a raw .dat (default: ci16_le)",
    )

    # fleet -- one UI for every sensor (no capture pipeline)
    fleet_p = subparsers.add_parser(
        "fleet", help="Start the fleet UI: every sensor on one Dashboard"
    )
    fleet_p.add_argument("--host", default="0.0.0.0", help="Address to serve on")
    fleet_p.add_argument("--port", type=int, default=8080, help="Port to serve on")
    fleet_p.add_argument(
        "--state-dir",
        default=".",
        help="Directory for fleet.json (the sensor list) and prefs.json (default: .)",
    )
    fleet_p.add_argument(
        "--no-mdns", action="store_true", help="Do not look for sensors on the local network"
    )
    fleet_p.add_argument(
        "--no-access-log",
        action="store_true",
        help="Do not log each HTTP request (the sensor runs the fleet this way)",
    )
    fleet_p.add_argument(
        "--self",
        dest="self_addr",
        metavar="ADDR:PORT",
        help="Address of the master's own sensor page; it is always listed (needs --self-id)",
    )
    fleet_p.add_argument(
        "--self-id", metavar="ID", help="Hostname (sensor id) of the master's own sensor"
    )
    fleet_p.add_argument(
        "--parent-pid",
        type=int,
        metavar="PID",
        help="Pid of the sensor that runs this fleet: exit when it dies, and yield CPU to it",
    )

    args = parser.parse_args()
    if args.command == "fleet":
        args.self_sensor = _fleet_self(fleet_p, args)

    if args.version:
        from rfobserver.__about__ import __version__

        print(f"rfobserver {__version__}")
        sys.exit(0)

    if args.command == "config":
        _show_config()
    elif args.command == "run":
        _run_pipeline(args)
    elif args.command == "web":
        _run_web(args)
    elif args.command == "replay":
        _run_replay(args)
    elif args.command == "fleet":
        _run_fleet(args)
    else:
        parser.print_help()
        sys.exit(1)


def _show_config() -> None:
    from rfobserver.config import AppSettings

    settings = AppSettings()
    for key, value in settings.model_dump().items():
        print(f"RFOBS_{key}={value}")


def _run_pipeline(args: argparse.Namespace) -> None:
    from rfobserver.config import AppSettings

    settings = AppSettings()
    log_level = args.log_level or settings.LOG_LEVEL
    log_fmt = "%(asctime)s %(name)s %(levelname)s %(message)s"
    logging.basicConfig(level=getattr(logging, log_level), format=log_fmt)

    from rfobserver.pipeline.app import run

    sys.exit(asyncio.run(run(settings)) or 0)


def _run_replay(args: argparse.Namespace) -> None:
    from rfobserver.config import AppSettings

    settings = AppSettings()
    log_level = args.log_level or settings.LOG_LEVEL
    logging.basicConfig(
        level=getattr(logging, log_level), format="%(asctime)s %(name)s %(levelname)s %(message)s"
    )

    from rfobserver.pipeline.replay import run_replay

    result = asyncio.run(
        run_replay(
            args.capture,
            num_bins=args.num_bins,
            threshold_db=args.threshold_db,
            time_resolution_ms=args.time_resolution_ms,
            max_seconds=args.max_seconds,
            sample_rate_hz=args.sample_rate,
            center_freq_hz=args.center,
            datatype=args.datatype,
        )
    )
    c = result["capture"]
    dets = result["detections"]
    print(
        f"\nCapture: {c['sample_rate_hz'] / 1e6:.3f} MS/s, center "
        f"{c['center_freq_hz'] / 1e6:.6f} MHz, {c['datatype']}, "
        f"{c['duration_sec']:.3f} s, FFT bins {result['num_bins']}"
    )
    print(f"Detections: {len(dets)}\n")
    for d in dets:
        c_mhz = d["center_freq_hz"] / 1e6
        bw_khz = d["bandwidth_hz"] / 1e3
        print(
            f"  center={c_mhz:10.4f} MHz  bw={bw_khz:8.1f} kHz  "
            f"dur={d['duration_ms']:8.2f} ms  peak={d['peak_power_db']:.1f} dB"
        )


def _run_web(args: argparse.Namespace) -> None:
    from rfobserver.config import AppSettings

    settings = AppSettings()
    log_level = args.log_level or settings.LOG_LEVEL
    log_fmt = "%(asctime)s %(name)s %(levelname)s %(message)s"
    logging.basicConfig(level=getattr(logging, log_level), format=log_fmt)

    import uvicorn

    from rfobserver.web.app import create_app

    app = create_app(settings)
    uvicorn.run(app, host=settings.WEB_HOST, port=settings.WEB_PORT)


def _fleet_self(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> tuple[str, str, int] | None:
    """``--self ADDR:PORT --self-id ID`` -> ``(id, address, port)``; both or
    neither (argparse exits with code 2 otherwise)."""
    if args.self_addr is None and args.self_id is None:
        return None
    if args.self_addr is None or not args.self_id:
        parser.error("--self and --self-id must be given together")
    from rfobserver.fleet.registry import parse_address

    try:
        host, port = parse_address(args.self_addr)
    except ValueError:
        parser.error(f"--self must be ADDR:PORT, not {args.self_addr!r}")
    return str(args.self_id), host, port


def _run_fleet(args: argparse.Namespace) -> None:
    if args.parent_pid is not None:
        from rfobserver.pipeline.fleet_child import prepare_fleet_child

        if not prepare_fleet_child(args.parent_pid):
            sys.exit(0)  # the sensor died before PR_SET_PDEATHSIG was set

    from pathlib import Path

    log_level = args.log_level or "INFO"
    log_fmt = "%(asctime)s %(name)s %(levelname)s %(message)s"
    logging.basicConfig(level=getattr(logging, log_level), format=log_fmt)

    import uvicorn

    from rfobserver.fleet.app import create_fleet_app

    app = create_fleet_app(
        Path(args.state_dir).resolve(), mdns=not args.no_mdns, self_sensor=args.self_sensor
    )
    # A short graceful shutdown: an orphaned fleet must not hold the port on
    # a long-lived connection.
    uvicorn.run(
        app,
        host=args.host,
        port=args.port,
        access_log=not args.no_access_log,
        timeout_graceful_shutdown=5,
    )


if __name__ == "__main__":
    main()
