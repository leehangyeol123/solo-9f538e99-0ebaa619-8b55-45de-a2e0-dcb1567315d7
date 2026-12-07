"""End-to-end checks for the slot-merged batch reader against a running demo.

Run:  python3 tests/e2e.py [base_url]   (default http://127.0.0.1:8080)

The scenario is repeatable: it calls /api/reset first and (re)creates a
non-string LIST fixture in the shared slot.

  1. stable slot: a 4-key mixed batch (2 strings + missing + LIST) is served
     by exactly one MGET; the two nil items are verified with GET and the
     LIST yields WRONGTYPE. Duplicate keys and a cross-slot batch are checked.
  2. migrate exactly the first sample key: the mixed MGET hits TRYAGAIN, the
     reader splits to singletons / follows ASK with ASKING; counters and per-key
     paths match the Redis 8.12 wire behaviour.
  3. commit the slot: the first batch sees MOVED once, then reads go direct;
     the never-migrated sample key is dropped at commit.
  4. timeout: a paused owner makes the shared deadline fire; timeouts are
     reported per key, separately from misses/errors.
  5. reset restores the baseline and the mixed stable read works again.
"""

from __future__ import annotations

import json
import sys
import time
import urllib.request

sys.path.insert(0, __file__.rsplit("/", 2)[0])
from app.resp import NodeConnection  # noqa: E402

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8080"
MISSING_KEY = "{account}:missing"
LIST_KEY = "{account}:session-list"  # seeded as a Redis LIST in slot 1407

failures: list[str] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    status = "PASS" if condition else "FAIL"
    print(f"[{status}] {name}" + (f"  ({detail})" if detail else ""))
    if not condition:
        failures.append(name)


def api(path: str, body: dict | None = None, method: str | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path,
        data=data,
        headers={"Content-Type": "application/json"},
        method=method or ("POST" if body is not None else "GET"),
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())


def raw_get(path: str) -> str:
    with urllib.request.urlopen(BASE + path, timeout=10) as resp:
        return resp.read().decode("utf-8", "replace")


def read(keys: list[str], timeout_ms: int = 1500) -> dict:
    return api("/api/read", {"keys": keys, "timeout_ms": timeout_ms})


def rows(payload: dict) -> list[dict]:
    return payload["results"]


def row_by_key(payload: dict, key: str, occurrence: int = 0) -> dict:
    matches = [r for r in payload["results"] if r["key"] == key]
    return matches[occurrence]


def direct_cmd(addr: str, *args, timeout: float = 3.0):
    host, port = addr.rsplit(":", 1)
    conn = NodeConnection(host, int(port), time.monotonic() + timeout)
    try:
        return conn.command(*args)
    finally:
        conn.close()


def ensure_list_fixture(addr: str) -> None:
    """(Re)create the non-string fixture as a LIST on the given node."""
    direct_cmd(addr, "DEL", LIST_KEY)
    reply = direct_cmd(addr, "LPUSH", LIST_KEY, "session-a", "session-b")
    check("list fixture created", reply == 2, str(reply))
    check("list fixture type is list",
          direct_cmd(addr, "TYPE", LIST_KEY) == "list")


def main() -> int:
    # -- page assets expose the new statistics --------------------------------
    page = raw_get("/")
    js = raw_get("/static/app.js")
    check("page title mentions slot merging", "按槽合并读取" in page)
    check("page script renders MGET/GET counters",
          "mget_count" in js and "get_count" in js and "实发 MGET" in js)

    status = api("/api/status")
    slot = status["slot"]
    source = status["nodes"][status["source"]]
    target = status["nodes"][status["target"]]
    keys = status["sample_keys"]
    key0, key1 = keys[0], keys[1]
    mixed = [key0, key1, MISSING_KEY, LIST_KEY]
    print(f"slot={slot} source={source} target={target} samples={keys}")

    # -- reset first so the scenario is repeatable ---------------------------
    reset = api("/api/reset", {})
    check("reset ok", reset["ok"], reset.get("error", ""))
    check("phase idle after reset", reset["status"]["phase"] == "idle")
    source = reset["status"]["nodes"][reset["status"]["source"]]
    target = reset["status"]["nodes"][reset["status"]["target"]]
    ensure_list_fixture(source)

    # -- 1a. stable slot: one MGET + nil->GET distinction ------------------
    stable = read(mixed)
    s = stable["summary"]
    check("stable: input order preserved",
          [r["key"] for r in rows(stable)] == mixed,
          str([r["key"] for r in rows(stable)]))
    check("stable: 2 hits / 1 miss / 1 error",
          (s["hit"], s["miss"], s["error"], s["timeout"]) == (2, 1, 1, 0),
          json.dumps(s))
    check("stable: exactly one MGET for the whole slot group",
          s["mget_count"] == 1, str(s))
    check("stable: exactly two verification GETs (nil items)",
          s["get_count"] == 2, str(s))
    check("stable: one real connection, shared by MGET and GETs",
          s["connections"] == 1 and s["asking_count"] == 0 and s["tryagain_count"] == 0,
          str(s))
    check("stable: one slot group", s["slot_groups"] == 1 and s["distinct_slots"] == [slot],
          str(s["distinct_slots"]))
    r0, r1, rm, rl = rows(stable)
    check("stable: string hits came from MGET directly at source",
          r0["status"] == "hit" and r0["mode"] == "mget"
          and r0["served_by"] == source and r0["hops"] == [f"MGET {source}"],
          str(r0["hops"]))
    check("stable: second string key also MGET",
          r1["status"] == "hit" and r1["mode"] == "mget" and r1["served_by"] == source)
    check("stable: missing nil -> GET miss",
          rm["status"] == "miss" and rm["mode"] == "mget+get"
          and rm["served_by"] == source
          and rm["hops"] == [f"MGET {source}", f"GET {source}"], str(rm["hops"]))
    check("stable: list nil -> GET WRONGTYPE error with original message",
          rl["status"] == "error" and rl["mode"] == "mget+get"
          and "WRONGTYPE" in (rl["error"] or "") and rl["served_by"] == source,
          rl.get("error"))
    check("stable: per-row connection count is one endpoint",
          all(r["connections"] == 1 for r in rows(stable)),
          str([r["connections"] for r in rows(stable)]))

    # -- 1b. duplicate keys are kept, repeated in the MGET ------------------
    dup = read([key0, key0])
    check("duplicates: two ordered hits",
          [r["status"] for r in rows(dup)] == ["hit", "hit"]
          and all(r["key"] == key0 for r in rows(dup)),
          str([(r["key"], r["status"]) for r in rows(dup)]))
    check("duplicates: one MGET (repeated key), no GET, one connection",
          dup["summary"]["mget_count"] == 1 and dup["summary"]["get_count"] == 0
          and dup["summary"]["connections"] == 1,
          json.dumps(dup["summary"]))

    # -- 1c. keys in different slots advance as separate groups -------------
    cross = read(["foo", key0])  # foo -> slot 12182 -> node3 in this topology
    cs = cross["summary"]
    check("cross-slot: two groups, two MGETs",
          cs["slot_groups"] == 2 and cs["mget_count"] == 2, str(cs))
    check("cross-slot: foo missing (GET-verified), sample hit",
          rows(cross)[0]["key"] == "foo" and rows(cross)[0]["status"] == "miss"
          and rows(cross)[1]["key"] == key0 and rows(cross)[1]["status"] == "hit",
          str([(r["key"], r["status"]) for r in rows(cross)]))
    check("cross-slot: groups opened the two owning connections",
          cs["connections"] == 2 and cs["get_count"] == 1, str(cs))
    node3 = cross["status"]["nodes"]["node3"]
    check("cross-slot: foo served by node3",
          rows(cross)[0]["served_by"] == node3, rows(cross)[0]["served_by"])
    check("cross-slot: sample served by source node1",
          rows(cross)[1]["served_by"] == source, rows(cross)[1]["served_by"])

    # -- 2. migrate exactly one key; the mixed MGET gets TRYAGAIN -----------
    migrate = api("/api/migrate-next", {})
    check("migrate only the first sample key",
          migrate["ok"] and migrate["migrated"] == key0, str(migrate.get("error", "")))
    check("second sample still unmoved", key1 not in migrate["status"]["copied"])
    check("slot map still points at source after starting the move",
          migrate["status"]["owner"] == migrate["status"]["source"],
          migrate["status"]["owner"])

    during = read(mixed)
    ds = during["summary"]
    check("during move: same final statuses (2 hit / 1 miss / 1 WRONGTYPE)",
          (ds["hit"], ds["miss"], ds["error"], ds["timeout"]) == (2, 1, 1, 0),
          json.dumps(ds))
    check("during move: TRYAGAIN split ladder counters",
          ds["tryagain_count"] == 3 and ds["mget_count"] == 9
          and ds["get_count"] == 3 and ds["asking_count"] == 3
          and ds["connections"] == 2,
          json.dumps(ds))
    d0, d1, dm, dl = rows(during)
    check("during move: moved key hit on target via ASK+ASKING+MGET",
          d0["status"] == "hit" and d0["mode"] == "mget"
          and d0["served_by"] == target
          and [h.split()[0] for h in d0["hops"]] == [
              "MGET", "TRYAGAIN", "MGET", "TRYAGAIN", "MGET",
              "ASK", "ASKING", "MGET",
          ],
          str(d0["hops"]))
    check("during move: unmoved key stays on source via split singleton MGET",
          d1["status"] == "hit" and d1["served_by"] == source
          and d1["mode"] == "mget"
          and d1["hops"][-1] == f"MGET {source}", str(d1["hops"]))
    check("during move: missing key follows ASK and reports miss on target",
          dm["status"] == "miss" and dm["mode"] == "mget+get"
          and dm["served_by"] == target
          and f"GET {target}" in dm["hops"] and f"ASKING {target}" in dm["hops"],
          str(dm["hops"]))
    check("during move: list key still on source -> WRONGTYPE error",
          dl["status"] == "error" and "WRONGTYPE" in (dl["error"] or "")
          and dl["served_by"] == source and dl["mode"] == "mget+get",
          dl.get("error"))
    check("during move: ASK did not update slot ownership",
          during["status"]["owner"] == during["status"]["source"],
          during["status"]["owner"])

    # -- 3. commit the slot; MOVED once, then direct ------------------------
    commit = api("/api/commit-slot", {})
    check("commit ok", commit["ok"], str(commit.get("error", "")))
    check("commit dropped the never-migrated sample key",
          commit.get("dropped") == [key1], str(commit.get("dropped")))
    check("phase committed", commit["status"]["phase"] == "committed")

    after = read(mixed)
    a_s = after["summary"]
    check("after commit first batch: moved key hit, other three miss",
          (a_s["hit"], a_s["miss"], a_s["error"]) == (1, 3, 0), json.dumps(a_s))
    check("after commit first batch: one MOVED MGET retry + 3 GETs, 2 conns",
          a_s["mget_count"] == 2 and a_s["get_count"] == 3 and a_s["connections"] == 2
          and a_s["tryagain_count"] == 0, json.dumps(a_s))
    ar0 = row_by_key(after, key0)
    check("after commit: moved key path is MGET source -> MOVED -> MGET target",
          ar0["status"] == "hit" and ar0["served_by"] == target
          and ar0["hops"] == [f"MGET {source}", f"MOVED {source}", f"MGET {target}"],
          str(ar0["hops"]))
    check("after commit: unmoved sample now missing on target",
          row_by_key(after, key1)["status"] == "miss")
    check("after commit: list fixture was never migrated -> missing on target",
          row_by_key(after, LIST_KEY)["status"] == "miss")
    check("after commit: slot map updated to target",
          after["status"]["owner"] == after["status"]["target"], after["status"]["owner"])

    second = read([key0, key1])
    s2 = second["summary"]
    check("second read after commit: one direct MGET + one nil GET",
          s2["mget_count"] == 1 and s2["get_count"] == 1 and s2["connections"] == 1,
          json.dumps(s2))
    check("second read: key0 hit direct on target, key1 miss",
          row_by_key(second, key0)["status"] == "hit"
          and row_by_key(second, key0)["hops"] == [f"MGET {target}"]
          and row_by_key(second, key1)["status"] == "miss",
          str([r["hops"] for r in rows(second)]))

    view = api("/api/cluster")
    check("all three nodes report the target as slot owner",
          all(n.get("owner_addr") == target for n in view["nodes"].values()),
          json.dumps({k: v.get("owner_addr") for k, v in view["nodes"].items()}))

    # -- 4. timeout is shared-budget and reported independently -------------
    owner_name = after["status"]["owner"]
    owner_addr = after["status"]["nodes"][owner_name]
    paused = direct_cmd(owner_addr, "CLIENT", "PAUSE", "4000")
    check("pause armed", paused == "OK", str(paused))
    short = read([key0, MISSING_KEY], timeout_ms=200)
    ss = short["summary"]
    check("timeout: both keys timeout, no miss/error",
          ss["timeout"] == 2 and ss["miss"] == 0 and ss["error"] == 0,
          json.dumps(ss))
    check("timeout: one MGET issued over one connection",
          ss["mget_count"] == 1 and ss["connections"] == 1, str(ss))
    check("timeout: total elapsed within budget + slack",
          ss["elapsed_ms"] < 1000, f"{ss['elapsed_ms']} ms vs {ss['timeout_ms']}")
    check("timeout: timeout rows carry the MGET path",
          all(r["status"] == "timeout" and r["hops"] == [f"MGET {owner_addr}"]
              for r in rows(short)),
          str([r["hops"] for r in rows(short)]))
    time.sleep(4.2)
    healthy = read([key0])
    check("after pause window: key reads hit again",
          row_by_key(healthy, key0)["status"] == "hit",
          row_by_key(healthy, key0)["status"])

    # -- 5. reset restores the baseline -------------------------------------
    reset2 = api("/api/reset", {})
    check("reset back to source-owned idle",
          reset2["ok"] and reset2["status"]["phase"] == "idle"
          and reset2["status"]["owner"] == reset2["status"]["source"],
          json.dumps(reset2["status"])[:200])
    source2 = reset2["status"]["nodes"][reset2["status"]["source"]]
    ensure_list_fixture(source2)
    final = read([key0, key1])
    check("after reset: both samples hit via one direct MGET on source",
          all(r["status"] == "hit" and r["mode"] == "mget"
              and r["hops"] == [f"MGET {source2}"] for r in rows(final))
          and final["summary"]["mget_count"] == 1
          and final["summary"]["connections"] == 1,
          json.dumps(final["summary"]))
    final_mixed = read(mixed)
    fm = final_mixed["summary"]
    check("after reset: mixed stable pattern restored (1 MGET, 2 GETs, WRONGTYPE)",
          (fm["hit"], fm["miss"], fm["error"]) == (2, 1, 1)
          and fm["mget_count"] == 1 and fm["get_count"] == 2
          and fm["connections"] == 1
          and row_by_key(final_mixed, LIST_KEY)["status"] == "error",
          json.dumps(fm))

    print()
    if failures:
        print(f"{len(failures)} FAILURE(S): {failures}")
        return 1
    print("all e2e checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
