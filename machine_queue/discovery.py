"""Finding other machines' queues on the LAN with DNS-SD over mDNS (docs/PROTOCOL.md).

Each queue announces `<id>._machine-queue._tcp.local.` with a small TXT record saying who and where it is.
Announcements are hints only: anyone on the LAN can announce, and a sleeping machine sends no goodbye,
so its record lingers in caches for up to 75 minutes. Whether a host is up, and whether it is who it says,
is decided over the connection (health check, machine certificate), never here.

TXT keys (RFC 6763: short keys, `txtvers` first, the whole record well under 200 bytes):
  txtvers  layout version of these keys
  id       host id; equals the instance name
  api      Machine Queue HTTP API version, so an older aggregator skips a newer queue
  pools    the host's pools, comma-separated (a hint; GET /api/pools is the truth)
  boot     random per process start, so peers notice a restart at once
"""
import re
import secrets
import socket
import threading
import time

from zeroconf import IPVersion, ServiceBrowser, ServiceInfo, ServiceStateChange, Zeroconf

SERVICE = "_machine-queue._tcp.local."
TXT_VERSION = "1"
API_VERSION = "2"
HOST_ID = re.compile(r"[a-z0-9][a-z0-9-]{0,39}")
RESOLVE_MS = 3000


def txt(host, pools, boot):
    return {"txtvers": TXT_VERSION, "id": host, "api": API_VERSION, "pools": ",".join(pools), "boot": boot}


def parse(name, properties, addresses=()):
    """A peer from a resolved service, or None when it is not one this version understands. The URL is
    built from the id, never taken from the record, so an announcement cannot point anywhere else."""
    props = {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v)
             for k, v in (properties or {}).items()}
    instance = name[:-len(SERVICE) - 1] if name.endswith("." + SERVICE) else None
    host = props.get("id") or ""
    if props.get("txtvers") != TXT_VERSION or props.get("api") != API_VERSION:
        return None
    if not HOST_ID.fullmatch(host) or instance != host:
        return None
    return {"id": host, "url": f"https://mq.{host}.internal", "pools": [p for p in (props.get("pools") or "").split(",") if p],
            "boot": props.get("boot") or "", "addresses": sorted(addresses)}


class Discovery:
    """Announces this host (when given one) and keeps the peers it hears of. on_change(event, peer) is called
    with "added", "updated" or "removed". Peers are hints; callers check them over the connection."""

    def __init__(self, host=None, pools=(), port=443, on_change=None, zc=None, browse=True):
        if host is not None and not HOST_ID.fullmatch(host):
            raise ValueError(f"host id must match {HOST_ID.pattern}: {host!r}")
        self.host, self.port, self.on_change = host, port, on_change
        self.boot = secrets.token_hex(3)
        self.peers = {}
        self.lock = threading.Lock()
        self.zc = zc or Zeroconf(ip_version=IPVersion.V4Only)
        self.info = None
        if host is not None:
            self.info = ServiceInfo(SERVICE, f"{host}.{SERVICE}", port=port, properties=txt(host, pools, self.boot),
                                    server=f"{host}.local.", addresses=[socket.inet_aton(a) for a in local_addresses()])
            # A second machine announcing the same id must fail loudly, not become "worker-gpu-host (2)".
            self.zc.register_service(self.info, allow_name_change=False)
        self.browser = ServiceBrowser(self.zc, SERVICE, handlers=[self._changed]) if browse else None

    def update_pools(self, pools):
        if self.info is not None:
            self.info = ServiceInfo(SERVICE, self.info.name, port=self.port, properties=txt(self.host, pools, self.boot),
                                    server=self.info.server, addresses=self.info.addresses)
            self.zc.update_service(self.info)

    def _changed(self, zeroconf, service_type, name, state_change):
        if state_change is ServiceStateChange.Removed:
            with self.lock:
                peer = next((p for p in self.peers.values() if f"{p['id']}.{SERVICE}" == name), None)
                if peer:
                    del self.peers[peer["id"]]
            if peer and self.on_change:
                self.on_change("removed", peer)
            return
        info = zeroconf.get_service_info(service_type, name, timeout=RESOLVE_MS)
        if info is None:
            return
        peer = parse(name, info.properties, info.parsed_addresses())
        if peer is None or peer["id"] == self.host:
            return
        peer["seen"] = time.time()
        with self.lock:
            event = "updated" if peer["id"] in self.peers else "added"
            self.peers[peer["id"]] = peer
        if self.on_change:
            self.on_change(event, peer)

    def snapshot(self):
        with self.lock:
            return {k: dict(v) for k, v in self.peers.items()}

    def close(self):
        """Stop browsing and say goodbye, so peers drop this host within about a second."""
        if self.browser is not None:
            self.browser.cancel()
        if self.info is not None:
            self.zc.unregister_service(self.info)
        self.zc.close()


def local_addresses():
    """This machine's IPv4 LAN addresses (not loopback), for the announcement."""
    found = set()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        try:
            s.connect(("192.0.2.1", 9))  # no packet is sent; this picks the interface of the default route
            found.add(s.getsockname()[0])
        except OSError:
            pass
    return sorted(a for a in found if not a.startswith("127."))


class Announcement:
    """This queue's announcement, made in the background so the queue serves whatever mDNS says. A name
    another responder holds (a second machine with this id, or this machine's last run still cached for a
    few seconds after a restart) is logged loudly and retried, never renamed."""

    def __init__(self, host, pools=(), retry_seconds=15, make=None):
        self.host, self.pools, self.retry_seconds = host, list(pools), retry_seconds
        self.make = make or (lambda: Discovery(host, pools=self.pools, browse=False))
        self.discovery = None
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self._run, name="announce", daemon=True)
        self.thread.start()

    def _run(self):
        from zeroconf import NonUniqueNameException
        while not self.stopped.is_set():
            try:
                self.discovery = self.make()
                print(f"Announcing {self.host} on the LAN with pools {', '.join(self.pools)}", flush=True)
                return
            except NonUniqueNameException:
                print(f"Another responder holds {self.host}.{SERVICE}; not announcing yet, retrying in "
                      f"{self.retry_seconds} s (a second machine with this id must be renamed)", flush=True)
            except OSError as exc:
                print(f"Announcing {self.host} failed ({exc}); retrying in {self.retry_seconds} s", flush=True)
            self.stopped.wait(self.retry_seconds)

    def close(self):
        self.stopped.set()
        self.thread.join(timeout=5)
        if self.discovery is not None:
            self.discovery.close()
