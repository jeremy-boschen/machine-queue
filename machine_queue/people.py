"""People on the dashboard, named by this machine's Caddy (the gateway).

Caddy verifies a person certificate (Example Local CA) and proxies to the coordinator's
people listener (router_port, plain HTTP on loopback) with `X-User: CN=<person>,C=US`.
Only that listener's requests carry the `router_link` mark (an ASGI scope key set by the
listener itself, never by a header), and only there does X-User mean anything. Anything
already on the machine is past the gateway. A person's role comes from the gitignored
data/people.json:

    {"Dev": "admin", "Alice": "viewer"}

An unmapped person gets no access. Programs (workers, engines, application queue clients,
the MCP bridge) keep their bearer tokens on the plain API listener (8787).

Other machines' aggregators come the same way through Caddy's machine site
(mq.<host>.internal, reverse-proxy `machine_app`): Caddy admits only pinned machine
certificates and proxies to the machine listener (machine_port) with
`X-Machine: CN=machine-<id>,OU=Machine`. Only that listener's requests carry the
`machine_link` mark, and a machine's role comes from data/machines.json:

    {"machine-worker-gpu": "operator"}
"""
import json
from pathlib import Path

ROLES = ("viewer", "operator", "admin")


class Refused(ValueError):
    pass


def _split(text, separators):
    parts, current, escaped = [], [], False
    for char in text:
        if escaped:
            current.append(char)
            escaped = False
        elif char == "\\":
            escaped = True
        elif char in separators:
            parts.append("".join(current))
            current = []
        else:
            current.append(char)
    parts.append("".join(current))
    return parts


def person(x_user):
    """The one person X-User names ("CN=Dev,C=US"), or Refused."""
    names = []
    for rdn in _split(x_user or "", ",+"):
        key, sep, value = rdn.partition("=")
        if sep and key.strip().upper() in ("CN", "2.5.4.3"):
            names.append(value.strip())
    if len(names) != 1 or not names[0]:
        raise Refused("Certificate must identify one person")
    return names[0]


def machine(x_machine):
    """The machine X-Machine names ("CN=machine-worker-gpu,OU=Machine"), or Refused."""
    name = person(x_machine)
    if not name.startswith("machine-"):
        raise Refused("Certificate must identify a machine")
    return name


def load(path: Path):
    """name -> role from people.json; a missing file is nobody."""
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    if not isinstance(data, dict) or not all(isinstance(k, str) and v in ROLES for k, v in data.items()):
        raise ValueError(f"{Path(path).name} must map person names to one of {', '.join(ROLES)}")
    return data


def router_link(app, mark="router_link"):
    """Wrap the ASGI app served on the people (or machine) listener: its requests are marked as such."""
    async def marked(scope, receive, send):
        if scope["type"] in ("http", "websocket"):
            scope = {**scope, mark: True}
        await app(scope, receive, send)
    return marked


def machine_link(app):
    return router_link(app, "machine_link")
