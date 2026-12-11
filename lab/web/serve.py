"""Serve one simulated source (started by lab.web.run)."""
import logging
import sys

from aiohttp import web

from lab import config
from lab.web.sites import make_app


def main():
    name = sys.argv[1]
    state = config.sim_state()
    logging.basicConfig(level=logging.WARNING)
    web.run_app(make_app(name, state["t0"], state["plan"]), host="127.0.0.1", port=config.SOURCES[name]["port"],
                access_log=None, print=None)


if __name__ == "__main__":
    main()
