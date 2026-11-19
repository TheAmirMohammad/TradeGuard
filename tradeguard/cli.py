"""`tradeguard` command line: serve, openapi."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

OPENAPI_PATH = Path("docs/openapi.json")


def openapi_json() -> str:
    from tradeguard.api import create_app
    from tradeguard.config import Settings

    app = create_app(settings=Settings(database_url="sqlite://", sim_state_path="", run_pump=False))
    return json.dumps(app.openapi(), indent=2, sort_keys=True) + "\n"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="tradeguard")
    sub = p.add_subparsers(dest="cmd", required=True)
    sv = sub.add_parser("serve", help="run the HTTP API")
    sv.add_argument("--host", default="127.0.0.1")
    sv.add_argument("--port", type=int, default=8000)
    oa = sub.add_parser("openapi", help="write or check docs/openapi.json")
    oa.add_argument("--check", action="store_true")
    a = p.parse_args(argv)

    if a.cmd == "serve":
        import structlog
        import uvicorn

        from tradeguard.api import create_app

        structlog.configure(
            processors=[
                structlog.processors.TimeStamper(fmt="iso", utc=True),
                structlog.processors.add_log_level,
                structlog.processors.JSONRenderer(),
            ]
        )
        uvicorn.run(create_app(), host=a.host, port=a.port)
        return 0
    spec = openapi_json()
    if a.check:
        if not OPENAPI_PATH.exists() or OPENAPI_PATH.read_text() != spec:
            print("docs/openapi.json is out of date; run `tradeguard openapi`", file=sys.stderr)
            return 1
        return 0
    OPENAPI_PATH.write_text(spec)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
