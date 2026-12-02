import argparse

import uvicorn

from main import app, broker_id
from security import certificate_dir


def main():
    parser = argparse.ArgumentParser(description="Start the broker's HTTPS API")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--no-access-log", action="store_true")
    args = parser.parse_args()
    directory = certificate_dir(broker_id)
    uvicorn.run(
        app, host=args.host, port=args.port, proxy_headers=False,
        ssl_certfile=str(directory / "http.crt"),
        ssl_keyfile=str(directory / "http.key"), access_log=not args.no_access_log,
    )


if __name__ == "__main__":
    main()
