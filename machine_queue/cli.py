import argparse
import json
import os
from pathlib import Path
import re
import signal
import sys
import time

import httpx

from .config import DATA, config, log_config, public_url
from .store import Store


def serve_listeners(app, cfg):
    """The plain loopback API (programs, bearer tokens) and, beside it, the listeners only this
    machine's Caddy proxies to: people (router_port, X-User names a person) and machines
    (machine_port, X-Machine names another machine's aggregator) (people.py). All are plain HTTP on
    loopback and serve the same app and store."""
    import asyncio
    import uvicorn
    from .people import machine_link, router_link
    configs = [uvicorn.Config(app, host="127.0.0.1", port=cfg["port"], access_log=False, log_config=log_config(),
                              proxy_headers=True, forwarded_allow_ips="127.0.0.1")]
    for key, wrap in (("router_port", router_link), ("machine_port", machine_link)):
        if cfg.get(key):
            configs.append(uvicorn.Config(wrap(app), host="127.0.0.1", port=cfg[key], access_log=False,
                                          proxy_headers=True, forwarded_allow_ips="127.0.0.1", lifespan="off"))

    async def every():
        await asyncio.gather(*(uvicorn.Server(c).serve() for c in configs))
    asyncio.run(every())


def main():
    p = argparse.ArgumentParser(description="Machine Queue: scheduler, worker, MCP bridge and client")
    sub = p.add_subparsers(dest="command", required=True)
    init = sub.add_parser("init", help="Set up this host's queue: its machine (worker), pools and credentials")
    init.add_argument("--host", required=True, help="This host's name, e.g. worker-gpu-host; its pools are <host>-gpu and <host>-cpu")
    init.add_argument("--gpu", type=int, default=1, help="GPU slots (0 for no GPU pool)")
    init.add_argument("--cpu", type=int, default=4, help="CPU slots")
    init.add_argument("--comfy-url", default="http://127.0.0.1:8188", help="ComfyUI the worker watches and runs v1 graphs on")
    init.add_argument("--nvidia-probe", action=argparse.BooleanOptionalAction, default=sys.platform != "darwin",
                      help="Probe the GPU with nvidia-smi (default: on except macOS)")
    sub.add_parser("serve")
    pair = sub.add_parser("pair")
    pair.add_argument("name")
    pair.add_argument("--role", choices=["operator", "viewer", "admin"], default="operator")
    pair.add_argument("--ssh", action="store_true", help="Pair using a localhost SSH tunnel instead of HTTPS")
    sub.add_parser("worker").add_argument("--config", type=Path, default=DATA / "worker.json")
    sub.add_parser("mcp").add_argument("--gateway", action="store_true", help="Serve the gateway's tools (every host) instead of this queue's")
    sub.add_parser("gateway", help="Run the gateway (data/gateway.json): every host's pools on 127.0.0.1")
    sub.add_parser("status")
    discover = sub.add_parser("discover", help="Announce this host on the LAN (mDNS) and list the other queues heard, for a while")
    discover.add_argument("--host", help="Host id to announce (default: config host)")
    discover.add_argument("--seconds", type=int, default=60)
    discover.add_argument("--listen-only", action="store_true", help="Browse without announcing")
    submit = sub.add_parser("submit")
    submit.add_argument("file", type=Path)
    token = sub.add_parser("token")
    token.add_argument("name")
    token.add_argument("--role", choices=["admin", "operator", "viewer"], default="operator")
    token.add_argument("--revoke", action="store_true")
    machine = sub.add_parser("enroll", help="Enroll another worker machine with its <name>-gpu and <name>-cpu pools")
    machine.add_argument("name")
    machine.add_argument("--cpu", type=int, default=4)
    machine.add_argument("--gpu", type=int, default=1)
    machine.add_argument("--server", default="http://127.0.0.1:8787")
    pool = sub.add_parser("add-pool", help="Add a resource pool with typed limits")
    pool.add_argument("name")
    pool.add_argument("--machine", help="Machine whose gpu/cpu slots these are; omit for a pool with no machine (concurrent only)")
    for kind in ("gpu", "cpu", "concurrent"):
        pool.add_argument("--" + kind, type=int, default=0)
    pool.add_argument("--budget", type=int, default=0,
                      help="Gross US cents per UTC calendar month; makes the pool explicitly paid")
    engine = sub.add_parser("enroll-engine", help="Enroll an engine and write its private credential file")
    engine.add_argument("name")
    engine.add_argument("--pool", help="Pool its local-resource tasks reserve from; omit for remote-only engines")
    engine.add_argument("--server", default="http://127.0.0.1:8787")
    sub.add_parser("remove-machine", help="Remove a machine, its pools and its worker credential").add_argument("name")
    sub.add_parser("remove-engine", help="Remove an engine with no active jobs and revoke its credential").add_argument("name")
    args = p.parse_args()
    if args.command == "init":
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,40}", args.host):
            p.error("host name must use lowercase letters, digits, hyphens")
        DATA.mkdir(parents=True, exist_ok=True)
        if (DATA / "config.json").exists():
            p.error("already initialized")
        s = Store(DATA / "queue.sqlite3")
        s.add_machine(args.host, {"cpu": args.cpu, "gpu": args.gpu})
        admin = s.token("local-admin", "admin")
        agent = s.token("local-agent", "operator")
        worker = s.token(args.host + "-worker", "worker", args.host)
        (DATA / "admin.token").write_text(admin, encoding="utf-8")
        (DATA / "agent.token").write_text(agent, encoding="utf-8")
        (DATA / "config.json").write_text(json.dumps({"host": args.host, "server": "http://127.0.0.1:8787", "port": 8787}, indent=2), encoding="utf-8")
        (DATA / "worker.json").write_text(json.dumps({"server": "http://127.0.0.1:8787", "token": worker,
             "comfy_url": args.comfy_url, "nvidia_probe": args.nvidia_probe and args.gpu > 0}, indent=2), encoding="utf-8")
        pools = ", ".join(f"{args.host}-{k}" for k in ("gpu", "cpu") if getattr(args, k))
        print(f"Initialized host {args.host} with pools {pools}. Admin token: data/admin.token. Protect data/ with user-only permissions.")
    elif args.command == "serve":
        from .server import configured_store, create_app
        cfg = config()
        announcer = None
        if cfg.get("announce") and cfg.get("host"):
            # Other machines' aggregators find this queue by it (discovery.py); they reach it at
            # mq.<host>.internal through Caddy's machine site.
            from .discovery import Announcement
            announcer = Announcement(cfg["host"], pools=[p["id"] for p in configured_store().pools()])
        try:
            serve_listeners(create_app(), cfg)
        finally:
            if announcer:
                announcer.close()
    elif args.command == "pair":
        import qrcode
        code = Store(DATA / "queue.sqlite3").pair(args.name, args.role)
        base = "http://localhost:8787" if args.ssh else public_url()
        url = base + "/#pair=" + code
        qr = qrcode.QRCode(box_size=8, border=4)
        qr.add_data(url)
        qr.make(fit=True)
        qr.make_image().save(DATA / "pairing.png")
        print(f"Single use; expires in 10 minutes. Role: {args.role}\n{url}\nQR: {DATA / 'pairing.png'}")
        qr.print_ascii(invert=True)
    elif args.command == "worker":
        from .worker import Worker
        from .locking import single_instance
        w = Worker(json.loads(args.config.read_text(encoding="utf-8")))
        signal.signal(signal.SIGINT, lambda *_: w.stop.set())
        signal.signal(signal.SIGTERM, lambda *_: w.shutdown())  # restart=resume jobs save and stop, then run again
        with single_instance(DATA / "worker.lock"):
            from .shutdown_watch import watch
            watch(begin=w.shutdown, idle=w.idle)
            w.run()
    elif args.command == "token":
        s = Store(DATA / "queue.sqlite3")
        if args.revoke:
            with s.tx() as db:
                count = db.execute("DELETE FROM tokens WHERE name=?", (args.name,)).rowcount
            print(f"Revoked {count} credential(s).")
        else:
            print(s.token(args.name, args.role))
    elif args.command == "enroll":
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,40}", args.name):
            p.error("machine name must use lowercase letters, digits, hyphens")
        s = Store(DATA / "queue.sqlite3")
        s.add_machine(args.name, {"cpu": args.cpu, "gpu": args.gpu})
        token = s.token(args.name + "-worker", "worker", args.name)
        path = DATA / (args.name + ".worker.json")
        path.write_text(json.dumps({"server": args.server, "token": token, "gpu_markers": [], "nvidia_probe": args.gpu > 0}, indent=2), encoding="utf-8")
        print(f"Enrollment written to {path}; copy privately to that machine.")
    elif args.command == "enroll-engine":
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,40}", args.name):
            p.error("engine name must use lowercase letters, digits, hyphens")
        s = Store(DATA / "queue.sqlite3")
        s.add_engine(args.name, args.pool)
        token = s.token(args.name + "-engine", "engine", args.name)
        path = DATA / (args.name + ".engine.json")
        path.write_text(json.dumps({"server": args.server, "token": token, "engine": args.name}, indent=2), encoding="utf-8")
        print(f"Engine credential written to {path}; give it privately to the engine (MQ_ENGINE_CONFIG).")
    elif args.command == "add-pool":
        limits = {k: getattr(args, k) for k in ("gpu", "cpu", "concurrent", "budget") if getattr(args, k)}
        Store(DATA / "queue.sqlite3").add_pool(args.name, limits, args.machine)
        print(f"Added pool {args.name}: {json.dumps(limits)}" + (f" on {args.machine}" if args.machine else ""))
    elif args.command == "remove-machine":
        pools = Store(DATA / "queue.sqlite3").remove_machine(args.name)
        print(f"Removed machine {args.name}, its pools ({', '.join(pools) or 'none'}) and its worker credential.")
    elif args.command == "remove-engine":
        Store(DATA / "queue.sqlite3").remove_engine(args.name)
        print(f"Removed engine {args.name} and revoked its credential.")
    elif args.command == "mcp":
        from .mcp_server import run
        run(args.gateway)
    elif args.command == "discover":
        from .discovery import Discovery, local_addresses
        host = None if args.listen_only else (args.host or config().get("host"))
        if not args.listen_only and not host:
            raise SystemExit("name a host id with --host (or run init)")
        print(f"discover: host={host or '(listen only)'} addresses={local_addresses()} for {args.seconds}s", flush=True)
        d = Discovery(host, on_change=lambda event, peer: print(f"{event}: {json.dumps(peer)}", flush=True))
        try:
            end = time.monotonic() + args.seconds
            while time.monotonic() < end:
                time.sleep(min(10, max(0, end - time.monotonic())))
                print(f"still listening; peers so far: {sorted(d.snapshot())}", flush=True)
        finally:
            peers = d.snapshot()
            d.close()
        print("peers: " + json.dumps(sorted(peers)), flush=True)
    elif args.command == "gateway":
        from .gateway import serve
        serve(DATA)
    else:
        token = os.environ.get("MQ_TOKEN") or (DATA / "admin.token").read_text().strip()
        with httpx.Client(base_url=os.environ.get("MQ_SERVER") or config()["server"], headers={"Authorization": "Bearer " + token}, timeout=15, trust_env=False) as c:
            r = c.get("/api/state") if args.command == "status" else c.post("/api/jobs", json=json.loads(args.file.read_text(encoding="utf-8")))
            print(json.dumps(r.raise_for_status().json(), indent=2))


if __name__ == "__main__":
    main()
