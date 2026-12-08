import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = Path(os.environ.get("MQ_DATA", ROOT / "data"))
PUBLIC_URL = "https://machine-queue.worker-gpu-host.internal"  # the default when config.json names no host


def config():
    return json.loads((DATA / "config.json").read_text(encoding="utf-8"))


def host():
    """This host's id from config.json, or None before init."""
    try:
        return config().get("host")
    except (OSError, ValueError):
        return None


def lan_address():
    """This machine's LAN address from config.json (reverse-proxy's ROUTER_IP / lanAddress), or None: Caddy
    also serves the queue at https://<it>:9100, for devices that cannot resolve .internal names."""
    try:
        return config().get("lan_address")
    except (OSError, ValueError):
        return None


def public_url():
    """This host's browser address behind its Caddy: config public_url, else machine-queue.<host>.internal."""
    try:
        cfg = config()
    except (OSError, ValueError):
        cfg = {}
    if cfg.get("public_url"):
        return cfg["public_url"].rstrip("/")
    return f"https://machine-queue.{cfg['host']}.internal" if cfg.get("host") else PUBLIC_URL


def log_config():
    """uvicorn's logging with a timestamp on every line, so a log can be lined up with other machines'."""
    import copy
    from uvicorn.config import LOGGING_CONFIG
    cfg = copy.deepcopy(LOGGING_CONFIG)
    for formatter in cfg["formatters"].values():
        formatter["fmt"] = "%(asctime)s " + formatter["fmt"]
        formatter["datefmt"] = "%Y-%m-%d %H:%M:%S"
    cfg["loggers"]["machine_queue"] = {"handlers": ["default"], "level": "INFO", "propagate": False}
    return cfg
