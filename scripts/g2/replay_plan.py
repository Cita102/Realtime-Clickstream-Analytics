"""Deterministic replay plan: which Kafka records the replayer sends, when, and why.

Pure function of (frozen source file, Params). The replayer sends this plan; expected_run.py
regenerates the same plan from run_summary.json and checks its SHA-256 before computing ground truth.

Record kinds
  base          real event, re-keyed and time-shifted                     -> counted
  late_within   real event whose event time is moved back by late_within_s -> counted (inside watermark)
  late_beyond   real event moved back by late_beyond_s, sent only after the -> NOT counted (dropped by watermark)
                watermark has passed it (see send rule below)
  duplicate     extra copy of an already planned record, same id, sent dup_delay_s later -> NOT counted (dedup)
  invalid:<R>   extra corrupted copy of a view event, reason R             -> NOT counted (quarantine)

Too-late send rule: a late_beyond record with event time T is sent only after
(a) a trigger record with event time >= T + watermark_s + margin_s has been sent, and
(b) at least trigger_wait_s (= 2 trigger intervals) of wall time has passed since that trigger was sent.
That makes the drop deterministic as long as Spark keeps up with the stream (lag < 1 trigger).
"""
import bisect
import hashlib
import json
import random
import sys
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "g1"))
from rules import COURSE_FIELDS, EXPORT, VIEW, VN_TZ, read_events  # noqa: E402

NS = uuid.uuid5(uuid.NAMESPACE_URL, "glamira-replay/v1")  # fixed namespace for re-keyed ids
INVALID_KINDS = ("INVALID_JSON", "MISSING_ID", "NON_NUMERIC_PRODUCT_ID")


@dataclass
class Params:
    run_start: int            # unix seconds; event time and send time of the first base record
    speedup: float = 1.0
    count: int = 0            # base events to send in total; 0 = one full pass per loop
    loops: int = 1
    seed: int = 42
    invalid_pct: float = 0.0  # of base events (chosen among views)
    dup_pct: float = 0.0
    late_within_pct: float = 0.0
    late_beyond_pct: float = 0.0
    late_within_s: int = 300
    late_beyond_s: int = 1800
    watermark_s: int = 600
    margin_s: int = 120
    trigger_wait_s: int = 30  # 3 trigger intervals; G2 runs used 20 and record it in their params
    dup_delay_s: int = 2
    loop_gap_s: int = 1


def load_source():
    manifest = json.loads((EXPORT.parent / "manifest.json").read_text(encoding="utf-8"))
    sha = hashlib.sha256(EXPORT.read_bytes()).hexdigest()
    if sha != manifest["sha256"]:
        sys.exit(f"source SHA-256 {sha} != manifest {manifest['sha256']}")
    return list(read_events()), sha


def local_time(ts):
    """`local_time` rendered in UTC+7, the convention of the real data (+7h for 100% of events)."""
    return datetime.fromtimestamp(ts, VN_TZ).strftime("%Y-%m-%d %H:%M:%S")


def course_event(e, new_id, ts):
    """Exactly the 14 course fields, course names and order. Absent source fields stay absent."""
    out = {}
    for f in COURSE_FIELDS:
        if f == "id":
            out["id"] = new_id
        elif f == "email":
            out["email"] = ""  # redacted (owner decision, G1)
        elif f == "time_stamp":
            out["time_stamp"] = ts
        elif f == "local_time":
            out["local_time"] = local_time(ts)
        elif f in e:
            out[f] = e[f]
    return out


def encode(d):
    return json.dumps(d, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def loop_starts(events, p):
    span = (events[-1]["time_stamp"] - events[0]["time_stamp"]) // p.speedup + 1
    return [int(p.run_start + k * (span + p.loop_gap_s)) for k in range(p.loops)]


def plan_loop(events, p, k, start):
    """All records of loop k, sorted by (send_at, seq)."""
    n = len(events)
    n_k = n if not p.count else max(0, min(n, p.count - k * n))
    t0 = events[0]["time_stamp"]
    rng = random.Random(f"{p.seed}:{k}")
    idx = list(range(n_k))
    views = [i for i in idx if events[i].get("collection") == VIEW]

    def pick(pool, pct, taken):
        free = [i for i in pool if i not in taken]
        m = min(len(free), round(pct / 100.0 * n_k))
        s = rng.sample(free, m)
        taken.update(s)
        return sorted(s)

    taken = set()
    late_beyond = set(pick(idx, p.late_beyond_pct, taken))
    late_within = set(pick(idx, p.late_within_pct, taken))
    dups = set(pick(idx, p.dup_pct, taken))
    invalid = pick(views, p.invalid_pct, taken)

    recs = []
    on_time_ts, on_time_ids = [], []
    for i in idx:
        e = events[i]
        ts = int(start + (e["time_stamp"] - t0) // p.speedup)
        new_id = str(uuid.uuid5(NS, f"{k}:{e['id']}"))
        key = (e.get("device_id") or "").encode("utf-8")
        kind, event_ts = "base", ts
        if i in late_within:
            kind, event_ts = "late_within", ts - p.late_within_s
        elif i in late_beyond:
            kind, event_ts = "late_beyond", ts - p.late_beyond_s
        else:
            on_time_ts.append(ts)
            on_time_ids.append(new_id)
        value = encode(course_event(e, new_id, event_ts))
        recs.append({"send_at": ts, "seq": (i, 0), "kind": kind, "id": new_id, "event_ts": event_ts,
                     "key": key, "value": value, "is_view": e.get("collection") == VIEW, "loop": k})
        if i in dups:
            recs.append({"send_at": ts + p.dup_delay_s, "seq": (i, 1), "kind": "duplicate", "id": new_id,
                         "event_ts": event_ts, "key": key, "value": value,
                         "is_view": e.get("collection") == VIEW, "loop": k})

    for j, i in enumerate(invalid):
        e, reason = events[i], INVALID_KINDS[j % len(INVALID_KINDS)]
        ts = int(start + (e["time_stamp"] - t0) // p.speedup)
        bad_id = str(uuid.uuid5(NS, f"inv:{k}:{e['id']}"))
        d = course_event(e, bad_id, ts)
        if reason == "INVALID_JSON":
            full = encode(d)
            value = full[: len(full) // 2]          # truncated JSON text
        elif reason == "MISSING_ID":
            d.pop("id")
            value = encode(d)
        else:
            d["product_id"] = f"PID-{d.get('product_id')}"
            value = encode(d)
        recs.append({"send_at": ts, "seq": (i, 2), "kind": f"invalid:{reason}",
                     "id": None if reason != "NON_NUMERIC_PRODUCT_ID" else bad_id, "event_ts": ts,
                     "key": (e.get("device_id") or "").encode("utf-8"), "value": value, "is_view": True, "loop": k})

    # too-late records wait for a trigger (see module docstring)
    for r in recs:
        if r["kind"] == "late_beyond":
            need = r["event_ts"] + p.watermark_s + p.margin_s
            j = bisect.bisect_left(on_time_ts, need)
            if j >= len(on_time_ts):
                sys.exit(f"no trigger for late_beyond {r['id']} in loop {k}")
            r["trigger_id"], r["trigger_ts"] = on_time_ids[j], on_time_ts[j]
            r["send_at"] = max(r["send_at"], on_time_ts[j] + p.trigger_wait_s)
    recs.sort(key=lambda r: (r["send_at"], r["seq"]))
    return recs


def plan(events, p):
    for k, start in enumerate(loop_starts(events, p)):
        yield from plan_loop(events, p, k, start)


PLAN_VERSION = "v2"  # v1 hashed kind|key|value; v2 also hashes send_at (pacing + too-late rule decide drop vs count)


def summarize(events, p, version=PLAN_VERSION):
    """One pass over the plan: counts, time range, local dates, plan SHA-256."""
    h = hashlib.sha256()
    counts, view_counts = {}, {}
    first_send = last_send = None
    ev_min = ev_max = None
    for r in plan(events, p):
        if version == "v1":
            h.update(r["kind"].encode() + b"|" + r["key"] + b"|" + r["value"] + b"\n")
        else:
            h.update(f"{r['send_at']}|{r['kind']}|".encode() + r["key"] + b"|" + r["value"] + b"\n")
        counts[r["kind"]] = counts.get(r["kind"], 0) + 1
        if r["is_view"]:
            view_counts[r["kind"]] = view_counts.get(r["kind"], 0) + 1
        first_send = r["send_at"] if first_send is None else min(first_send, r["send_at"])
        last_send = r["send_at"] if last_send is None else max(last_send, r["send_at"])
        if r["kind"] in ("base", "late_within"):
            ev_min = r["event_ts"] if ev_min is None else min(ev_min, r["event_ts"])
            ev_max = r["event_ts"] if ev_max is None else max(ev_max, r["event_ts"])
    dates = sorted({datetime.fromtimestamp(t, VN_TZ).date().isoformat() for t in range(ev_min, ev_max + 1, 3600)}
                   | {datetime.fromtimestamp(ev_max, VN_TZ).date().isoformat()})
    return {"params": asdict(p), "plan_version": version, "plan_sha256": h.hexdigest(), "records": sum(counts.values()),
            "by_kind": counts, "views_by_kind": view_counts,
            "first_send": first_send, "last_send": last_send,
            "first_send_local": datetime.fromtimestamp(first_send, VN_TZ).isoformat(),
            "last_send_local": datetime.fromtimestamp(last_send, VN_TZ).isoformat(),
            "counted_event_ts_min": ev_min, "counted_event_ts_max": ev_max,
            "local_dates": dates, "crosses_local_midnight": len(dates) > 1,
            "duration_s": last_send - first_send}
