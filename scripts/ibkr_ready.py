"""Check a logged-in TWS/IB Gateway session without sending orders."""
from __future__ import annotations

import argparse
import sys
import threading
import time
from datetime import UTC, datetime


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--client-id", type=int, default=91, help="An unused API client ID")
    parser.add_argument("--timeout", type=float, default=10.0)
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("--timeout must be positive")

    try:
        from ibapi.client import EClient
        from ibapi.wrapper import EWrapper
    except ImportError:
        print("Install the official TWS Python API in this environment.", file=sys.stderr)
        return 2

    class Probe(EWrapper, EClient):
        def __init__(self):
            EWrapper.__init__(self)
            EClient.__init__(self, self)
            self.ready = threading.Event()
            self.time_received = threading.Event()
            self.server_time = None

        def nextValidId(self, orderId):
            self.ready.set()

        def currentTime(self, value):
            self.server_time = value
            self.time_received.set()

        def error(self, reqId, *details):
            # Accept the older and newer IBAPI callback signatures for logging.
            print(f"IBKR reqId={reqId}: {details}", file=sys.stderr)

    client = Probe()
    thread = None
    try:
        client.connect(args.host, args.port, args.client_id)
        thread = threading.Thread(target=client.run, daemon=True)
        thread.start()
        if not client.ready.wait(args.timeout):
            raise RuntimeError(
                "API handshake failed: check login, API settings, port and client ID"
            )
        started = time.monotonic()
        client.reqCurrentTime()
        if not client.time_received.wait(args.timeout):
            raise RuntimeError("IBKR did not respond to reqCurrentTime")
        elapsed_ms = (time.monotonic() - started) * 1000
        server_time = datetime.fromtimestamp(client.server_time, UTC)
        print(f"READY host={args.host} port={args.port} client_id={args.client_id}")
        print(f"server_time_utc={server_time.isoformat()} response_ms={elapsed_ms:.1f}")
        return 0
    except (RuntimeError, OSError) as exc:
        print(f"NOT_READY: {exc}", file=sys.stderr)
        return 1
    finally:
        client.disconnect()
        if thread is not None:
            thread.join(timeout=2)


if __name__ == "__main__":
    sys.exit(main())
