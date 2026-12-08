"""Nonpreemptive resource-time fairness with bounded stack affinity.

Age protection crosses priority levels; ordinary choices honor operator priority.
Accounting and eligible-wait timestamps are persisted by Store, not worker polls.
"""
FAIR_DEFAULTS = {"fair_batch_seconds": 120, "fair_batch_jobs": 3,
                 "fair_max_wait_seconds": 300, "fair_half_life_seconds": 3600}


def empty_state():
    return {"warm": None, "warm_engine": None, "batch": None,
            "batch_seconds": 0.0, "batch_jobs": 0, "usage": {}, "ready": {}}


def decayed(state, cls, now, half_life):
    value, at = state["usage"].get(cls, (0.0, now))
    return value * 0.5 ** (max(now - at, 0) / half_life) if half_life > 0 else value


def order(entries, state, settings, now, warm=None):
    s = {**FAIR_DEFAULTS, **{k: v for k, v in settings.items() if k in FAIR_DEFAULTS}}
    usage = {e["cls"]: decayed(state, e["cls"], now, s["fair_half_life_seconds"]) for e in entries}
    affinity = (state["batch_seconds"] < s["fair_batch_seconds"]
                and state.get("batch_jobs", 0) < s["fair_batch_jobs"])
    def key(e):
        age = state.get("ready", {}).get(e["id"], now)
        if now - age >= s["fair_max_wait_seconds"]:
            return (0, age, -e["priority"], e["created"], e.get("sequence", 0), e["id"], e.get("engine") or "")
        hot = affinity and e["cls"] == warm
        return (1, -e["priority"], 0 if hot else 1, usage[e["cls"]], e["created"], e.get("sequence", 0), e["id"], e.get("engine") or "")
    return sorted(entries, key=key)


def started(state, cls, engine):
    if state["batch"] != cls:
        state["batch"], state["batch_seconds"], state["batch_jobs"] = cls, 0.0, 0
    state["batch_jobs"] = state.get("batch_jobs", 0) + 1
    state["warm"], state["warm_engine"] = cls, engine
    return state


def charge(state, cls, slot_seconds, now, half_life):
    state["usage"][cls] = [decayed(state, cls, now, half_life) + slot_seconds, now]
    if state["batch"] == cls:
        state["batch_seconds"] += slot_seconds
    return state


def released(state, engine):
    if state["warm_engine"] == engine:
        state["warm"], state["warm_engine"] = None, None
    return state
