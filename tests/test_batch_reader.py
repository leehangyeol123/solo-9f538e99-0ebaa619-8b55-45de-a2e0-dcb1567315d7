"""Wire-level tests for the slot-grouped MGET batch reader (no real Redis).

A scripted RESP server emulates one or two cluster nodes and records every
command/connection, so the merge, TRYAGAIN split ladder, ASK/MOVED handling,
nil -> GET semantics and shared-deadline behaviour are exercised exactly.

Run:  python3 tests/test_batch_reader.py
"""

from __future__ import annotations

import socket
import sys
import threading
import time

sys.path.insert(0, __file__.rsplit("/", 2)[0])

from app.cluster_reader import ClusterReader  # noqa: E402
from app.resp import _read_reply  # noqa: E402

ACCOUNT_KEYS = [
    "{account}:1000",
    "{account}:1001",
    "{account}:missing",
    "{account}:session-list",
]


def check(name: str, condition: bool, detail: str = "") -> None:
    print(("[PASS] " if condition else "[FAIL] ") + name + (f"  ({detail})" if detail else ""))
    if not condition:
        raise SystemExit(f"batch reader check failed: {name}")


# -- tiny RESP reply encoders for the fake server ---------------------------

def r_ok() -> bytes:
    return b"+OK\r\n"


def r_err(message: str) -> bytes:
    return b"-" + message.encode("utf-8") + b"\r\n"


def r_bulk(data: bytes | None) -> bytes:
    if data is None:
        return b"$-1\r\n"
    return b"$%d\r\n%s\r\n" % (len(data), data)


def r_array(items: list[bytes]) -> bytes:
    return b"*%d\r\n" % len(items) + b"".join(items)


def r_cluster_slots(port_a: int, port_b: int | None) -> bytes:
    def master(ip: str, port: int, node_id: str) -> bytes:
        return r_array([r_bulk(ip.encode()), r_bulk(str(port).encode()),
                        r_bulk(node_id.encode())])

    entries = [
        r_array([r_bulk(b"0"), r_bulk(b"16383"), master("127.0.0.1", port_a, "fake-node-a")]),
    ]
    if port_b is not None:
        # B is known in the topology but only owns an unrelated slot, so the
        # initial owner of 1407 stays A while MOVED/ASK can name B.
        entries.append(
            r_array([r_bulk(b"9999"), r_bulk(b"9999"),
                     master("127.0.0.1", port_b, "fake-node-b")])
        )
    return r_array(entries)


class FakeNode:
    """A fake Redis node on an ephemeral port with a scripted handler."""

    def __init__(self, name: str, handler):
        self.name = name
        self.handler = handler
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind(("127.0.0.1", 0))
        self.server.listen(16)
        self.port = self.server.getsockname()[1]
        self.connections_seen = 0
        self.commands: list[tuple[int, str, list[str]]] = []
        self._lock = threading.Lock()
        self._conn_seq = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self.server.accept()
            except OSError:
                return
            with self._lock:
                self._conn_seq += 1
                conn_id = self._conn_seq
                self.connections_seen += 1
            threading.Thread(target=self._serve, args=(conn, conn_id), daemon=True).start()

    def _serve(self, conn: socket.socket, conn_id: int) -> None:
        stream = conn.makefile("rb")
        try:
            while not self._stop.is_set():
                try:
                    req = _read_reply(stream)
                except Exception:
                    break
                if not isinstance(req, list) or not req:
                    break
                parts = [p.decode("utf-8", "replace") if isinstance(p, bytes) else str(p)
                         for p in req]
                cmd = parts[0].upper()
                with self._lock:
                    self.commands.append((conn_id, cmd, parts[1:]))
                try:
                    reply = self.handler(self, conn_id, cmd, parts[1:])
                except Exception as exc:  # noqa: BLE001 - fake must keep serving
                    reply = r_err(f"fake handler error: {exc}")
                try:
                    conn.sendall(reply)
                except OSError:
                    break
        finally:
            try:
                stream.close()
                conn.close()
            except OSError:
                pass

    def command_log(self, cmd: str | None = None) -> list[tuple[int, str, list[str]]]:
        with self._lock:
            return [c for c in self.commands if cmd is None or c[1] == cmd]

    def close(self) -> None:
        self._stop.set()
        try:
            self.server.close()
        except OSError:
            pass


def make_reader(node_a: FakeNode, node_b: FakeNode | None = None) -> ClusterReader:
    seeds = [("127.0.0.1", node_a.port)]
    return ClusterReader(seeds, connect_timeout=2.0)


# -- scenario handlers ------------------------------------------------------

def stable_handler(node: FakeNode, conn_id: int, cmd: str, args: list[str]) -> bytes:
    if cmd == "CLUSTER" and args and args[0].upper() == "SLOTS":
        return r_cluster_slots(node.port, None)
    if cmd == "MGET":
        return r_array([
            r_bulk(b"v-1000") if k == "{account}:1000" else
            r_bulk(b"v-1001") if k == "{account}:1001" else
            r_bulk(None)
            for k in args
        ])
    if cmd == "GET":
        key = args[0]
        if key == "{account}:session-list":
            return r_err("WRONGTYPE Operation against a key holding the wrong kind of value")
        if key in ("{account}:missing", "{account}:does-not-exist"):
            return r_bulk(None)
        return r_bulk(("get:" + key).encode())
    return r_err("ERR unexpected command " + cmd)


def migration_a_handler(node: FakeNode, conn_id: int, cmd: str, args: list[str]) -> bytes:
    if cmd == "CLUSTER" and args and args[0].upper() == "SLOTS":
        return r_cluster_slots(node.port, node_b_ref[0].port if node_b_ref[0] else None)
    if cmd == "ASKING":
        return r_ok()
    if cmd == "MGET":
        keys = args
        if len(keys) >= 2:
            # Full mixed group and both halves contain keys still local and
            # keys already moved -> Redis 8 returns TRYAGAIN.
            return r_err("TRYAGAIN Multiple keys request during rehashing of slot")
        key = keys[0]
        if key in ("{account}:1000", "{account}:missing"):
            return r_err(f"ASK 1407 127.0.0.1:{node_b_ref[0].port}")
        if key == "{account}:1001":
            return r_array([r_bulk(b"v-1001-local")])
        if key == "{account}:session-list":
            # Redis 8 MGET maps the existing list key to nil.
            return r_array([r_bulk(None)])
        return r_array([r_bulk(None)])
    if cmd == "GET":
        key = args[0]
        if key == "{account}:session-list":
            return r_err("WRONGTYPE Operation against a key holding the wrong kind of value")
        if key == "{account}:missing":
            return r_err(f"ASK 1407 127.0.0.1:{node_b_ref[0].port}")
        if key == "{account}:1001":
            return r_bulk(b"v-1001-local")
        return r_bulk(None)
    return r_err("ERR unexpected command " + cmd)


node_b_ref: list[FakeNode | None] = [None]


def migration_b_handler(node: FakeNode, conn_id: int, cmd: str, args: list[str]) -> bytes:
    if cmd == "ASKING":
        return r_ok()
    if cmd == "MGET":
        out = []
        for key in args:
            if key == "{account}:1000":
                out.append(r_bulk(b"moved-1000-on-B"))
            else:
                out.append(r_bulk(None))
        return r_array(out)
    if cmd == "GET":
        return r_bulk(None)
    return r_err("ERR unexpected command " + cmd)


def moved_handler_a(node: FakeNode, conn_id: int, cmd: str, args: list[str]) -> bytes:
    if cmd == "CLUSTER" and args and args[0].upper() == "SLOTS":
        return r_cluster_slots(node.port, node_b_ref[0].port if node_b_ref[0] else None)
    if cmd == "MGET":
        return r_err(f"MOVED 1407 127.0.0.1:{node_b_ref[0].port}")
    return r_err("ERR unexpected command " + cmd)


def moved_handler_b(node: FakeNode, conn_id: int, cmd: str, args: list[str]) -> bytes:
    if cmd == "MGET":
        return r_array([r_bulk(b"after-moved") for _ in args])
    return r_err("ERR unexpected command " + cmd)


def silent_handler(node: FakeNode, conn_id: int, cmd: str, args: list[str]) -> bytes:
    # Accept the command, record it, then never answer (deadline must fire).
    time.sleep(3.0)
    return r_ok()


def timeout_handler(node: FakeNode, conn_id: int, cmd: str, args: list[str]) -> bytes:
    if cmd == "CLUSTER" and args and args[0].upper() == "SLOTS":
        return r_cluster_slots(node.port, None)
    if cmd == "MGET":
        # Stall past the batch deadline; the client must give up on its own.
        time.sleep(3.0)
    return r_ok()


def ask_all_a_handler(node: FakeNode, conn_id: int, cmd: str, args: list[str]) -> bytes:
    if cmd == "CLUSTER" and args and args[0].upper() == "SLOTS":
        return r_cluster_slots(node.port, node_b_ref[0].port if node_b_ref[0] else None)
    if cmd == "ASKING":
        return r_ok()
    if cmd == "MGET":
        return r_err(f"ASK 1407 127.0.0.1:{node_b_ref[0].port}")
    if cmd == "GET":
        return r_err(f"ASK 1407 127.0.0.1:{node_b_ref[0].port}")
    return r_err("ERR unexpected command " + cmd)


def ask_all_b_handler(node: FakeNode, conn_id: int, cmd: str, args: list[str]) -> bytes:
    if cmd == "ASKING":
        return r_ok()
    if cmd in ("MGET", "GET"):
        if cmd == "GET":
            return r_bulk(None)
        return r_array([r_bulk(None) for _ in args])
    return r_err("ERR unexpected command " + cmd)


def multi_slot_handler(node: FakeNode, conn_id: int, cmd: str, args: list[str]) -> bytes:
    if cmd == "CLUSTER" and args and args[0].upper() == "SLOTS":
        return r_cluster_slots(node.port, None)
    if cmd == "MGET":
        return r_array([r_bulk(("value-of-" + args[0]).encode())])
    return r_err("ERR unexpected command " + cmd)


# -- tests ------------------------------------------------------------------

def test_stable_merge_and_nil_fallback() -> None:
    a = FakeNode("A", stable_handler)
    try:
        reader = make_reader(a)
        results, counters = reader.read_batch(ACCOUNT_KEYS, timeout_s=5.0)
        statuses = [r.status for r in results]
        check("stable: order preserved, 2 hit / 1 miss / 1 error",
              statuses == ["hit", "hit", "miss", "error"], str(statuses))
        check("stable: string values from the single MGET",
              results[0].value == "v-1000" and results[1].value == "v-1001",
              f"{results[0].value}/{results[1].value}")
        check("stable: nil missing key -> miss", results[2].status == "miss"
              and results[2].value is None)
        check("stable: nil non-string key -> WRONGTYPE error via GET",
              results[3].status == "error" and "WRONGTYPE" in (results[3].error or ""),
              results[3].error)
        d = counters.as_dict()
        check("stable: exactly 1 MGET and 2 verification GETs",
              d["mget_count"] == 1 and d["get_count"] == 2, str(d))
        check("stable: one real connection shared by MGET+GETs",
              d["connections_opened"] == 1, str(d))
        check("stable: no redirects / tryagain",
              d["asking_count"] == 0 and d["tryagain_count"] == 0, str(d))
        mgets = a.command_log("MGET")
        gets = a.command_log("GET")
        check("stable: the MGET carried all four keys in input order",
              len(mgets) == 1 and mgets[0][2] == ACCOUNT_KEYS, str(mgets))
        check("stable: only the two nil items were GET-verified",
              [g[2][0] for g in gets] == ["{account}:missing", "{account}:session-list"],
              str(gets))
        batch_conn = {c[0] for c in mgets + gets}
        check("stable: every batch command rode the same connection",
              batch_conn == {mgets[0][0]}, str(batch_conn))
        check("stable: modes recorded",
              [r.mode for r in results] == ["mget", "mget", "mget+get", "mget+get"],
              str([r.mode for r in results]))
        check("stable: direct path markers",
              results[0].hops == [f"MGET 127.0.0.1:{a.port}"], str(results[0].hops))
        check("stable: fallback path keeps MGET then GET",
              results[2].hops == [f"MGET 127.0.0.1:{a.port}", f"GET 127.0.0.1:{a.port}"],
              str(results[2].hops))
        check("stable: per-row connection count is distinct endpoints",
              all(r.connections == 1 for r in results),
              str([r.connections for r in results]))
    finally:
        a.close()


def test_duplicate_keys_preserved() -> None:
    a = FakeNode("A", stable_handler)
    try:
        reader = make_reader(a)
        dup = ["{account}:1000", "{account}:1000"]
        results, counters = reader.read_batch(dup, timeout_s=5.0)
        check("duplicates: two ordered results",
              len(results) == 2 and all(r.key == dup[0] for r in results)
              and all(r.status == "hit" for r in results),
              str([(r.key, r.status) for r in results]))
        d = counters.as_dict()
        check("duplicates: one MGET with repeated key, no GET",
              d["mget_count"] == 1 and d["get_count"] == 0 and d["connections_opened"] == 1,
              str(d))
        mget = a.command_log("MGET")[0]
        check("duplicates: MGET args keep the repeated key", mget[2] == dup, str(mget[2]))
    finally:
        a.close()


def test_tryagain_split_ask_and_nil() -> None:
    global node_b_ref
    a = FakeNode("A", migration_a_handler)
    b = FakeNode("B", migration_b_handler)
    node_b_ref[0] = b
    try:
        reader = make_reader(a, b)
        results, counters = reader.read_batch(ACCOUNT_KEYS, timeout_s=5.0)
        by_key = {r.key: r for r in results}
        check("migration: moved key hit from target after ASK",
              by_key["{account}:1000"].status == "hit"
              and by_key["{account}:1000"].value == "moved-1000-on-B"
              and by_key["{account}:1000"].served_by == f"127.0.0.1:{b.port}",
              str(by_key["{account}:1000"].to_dict()))
        check("migration: unmoved string key hit locally via split singleton MGET",
              by_key["{account}:1001"].status == "hit"
              and by_key["{account}:1001"].value == "v-1001-local"
              and by_key["{account}:1001"].served_by == f"127.0.0.1:{a.port}",
              str(by_key["{account}:1001"].to_dict()))
        check("migration: missing key ends miss on target",
              by_key["{account}:missing"].status == "miss"
              and by_key["{account}:missing"].served_by == f"127.0.0.1:{b.port}",
              str(by_key["{account}:missing"].to_dict()))
        check("migration: non-string key is WRONGTYPE error on source",
              by_key["{account}:session-list"].status == "error"
              and "WRONGTYPE" in (by_key["{account}:session-list"].error or "")
              and by_key["{account}:session-list"].served_by == f"127.0.0.1:{a.port}",
              str(by_key["{account}:session-list"].to_dict()))
        d = counters.as_dict()
        check("migration: 1 full + 2 halves + 4 singleton MGETs + 2 ASK retries = 9",
              d["mget_count"] == 9, str(d))
        check("migration: 3 GET verifications (missing chain x2 + WRONGTYPE x1)",
              d["get_count"] == 3, str(d))
        check("migration: 3 ASKING pipelines", d["asking_count"] == 3, str(d))
        check("migration: TRYAGAIN seen for full group and both halves",
              d["tryagain_count"] == 3, str(d))
        check("migration: only 2 real connections (A and B), shared throughout",
              d["connections_opened"] == 2, str(d))
        moved_hops = by_key["{account}:1000"].hops
        check("migration: moved key path records TRYAGAIN split then ASK/ASKING/MGET",
              "TRYAGAIN 127.0.0.1:%d" % a.port in moved_hops
              and f"ASK 127.0.0.1:{a.port}" in moved_hops
              and f"ASKING 127.0.0.1:{b.port}" in moved_hops
              and moved_hops[-1] == f"MGET 127.0.0.1:{b.port}",
              str(moved_hops))
        check("migration: ASK did not move slot ownership (still A id)",
              reader.owner_id(1407) == "fake-node-a", reader.owner_id(1407))
        check("migration: per-row connection counts 2/1/2/1",
              [r.connections for r in results] == [2, 1, 2, 1],
              str([r.connections for r in results]))
        # The split is depth-first: full group -> left half (which splits to
        # its two singletons) -> right half -> its two singletons.
        mgets_a = [m[2] for m in a.command_log("MGET")]
        check("migration: A MGET sizes follow the depth-first split ladder",
              [len(m) for m in mgets_a] == [4, 2, 1, 1, 2, 1, 1],
              str([len(m) for m in mgets_a]))
        check("migration: singleton key order matches input partition",
              [m[0] for m in mgets_a if len(m) == 1]
              == ["{account}:1000", "{account}:1001",
                  "{account}:missing", "{account}:session-list"],
              str([m for m in mgets_a if len(m) == 1]))
    finally:
        node_b_ref[0] = None
        a.close()
        b.close()


def test_all_missing_ask_mget_then_get() -> None:
    global node_b_ref
    a = FakeNode("A", ask_all_a_handler)
    b = FakeNode("B", ask_all_b_handler)
    node_b_ref[0] = b
    try:
        reader = make_reader(a, b)
        keys = ["{account}:ghost-one", "{account}:ghost-two"]
        results, counters = reader.read_batch(keys, timeout_s=5.0)
        check("ask-all: both keys miss", all(r.status == "miss" for r in results),
              str([(r.key, r.status) for r in results]))
        d = counters.as_dict()
        check("ask-all: MGET retried once via ASK, GET chains per key",
              d["mget_count"] == 2 and d["get_count"] == 4 and d["asking_count"] == 3
              and d["connections_opened"] == 2, str(d))
        check("ask-all: ownership unchanged after ASK",
              reader.owner_id(1407) == "fake-node-a", reader.owner_id(1407))
    finally:
        node_b_ref[0] = None
        a.close()
        b.close()


def test_moved_updates_ownership_and_rereads() -> None:
    global node_b_ref
    a = FakeNode("A", moved_handler_a)
    b = FakeNode("B", moved_handler_b)
    node_b_ref[0] = b
    try:
        reader = make_reader(a, b)
        results, counters = reader.read_batch(["{account}:1000"], timeout_s=5.0)
        check("moved: hit from new owner",
              results[0].status == "hit" and results[0].value == "after-moved"
              and results[0].served_by == f"127.0.0.1:{b.port}",
              str(results[0].to_dict()))
        check("moved: slot map updated to B",
              reader.owner_id(1407) == "fake-node-b", reader.owner_id(1407))
        d = counters.as_dict()
        check("moved: 2 MGET (redirect + retry), 2 connections",
              d["mget_count"] == 2 and d["get_count"] == 0
              and d["connections_opened"] == 2 and d["asking_count"] == 0, str(d))
        check("moved: path is MGET A -> MOVED A -> MGET B",
              results[0].hops == [
                  f"MGET 127.0.0.1:{a.port}",
                  f"MOVED 127.0.0.1:{a.port}",
                  f"MGET 127.0.0.1:{b.port}",
              ], str(results[0].hops))
        # A second batch must go straight to B using the updated map.
        results2, counters2 = reader.read_batch(["{account}:1000"], timeout_s=5.0)
        d2 = counters2.as_dict()
        check("moved: next batch is a single direct MGET on B",
              results2[0].status == "hit" and d2["mget_count"] == 1
              and d2["connections_opened"] == 1
              and results2[0].hops == [f"MGET 127.0.0.1:{b.port}"],
              str((d2, results2[0].hops)))
    finally:
        node_b_ref[0] = None
        a.close()
        b.close()


def test_deadline_shared_and_timeout_reported() -> None:
    a = FakeNode("A", timeout_handler)
    try:
        reader = make_reader(a)
        started = time.monotonic()
        results, counters = reader.read_batch(
            ["{account}:1000", "{account}:1001"], timeout_s=0.25
        )
        elapsed = time.monotonic() - started
        check("timeout: all keys reported timeout independently",
              all(r.status == "timeout" for r in results),
              str([r.status for r in results]))
        check("timeout: bounded by the shared deadline", elapsed < 1.5, f"{elapsed:.3f}s")
        d = counters.as_dict()
        check("timeout: MGET was issued and one connection opened",
              d["mget_count"] == 1 and d["connections_opened"] == 1, str(d))
        check("timeout: timeout rows keep the MGET path",
              all(r.hops == [f"MGET 127.0.0.1:{a.port}"] for r in results),
              str([r.hops for r in results]))
    finally:
        a.close()


def test_confirmed_hits_survive_later_fallback_timeout() -> None:
    """A bulk-string hit from MGET is kept even if a nil item's GET times out."""

    def handler(node: FakeNode, conn_id: int, cmd: str, args: list[str]) -> bytes:
        if cmd == "CLUSTER" and args and args[0].upper() == "SLOTS":
            return r_cluster_slots(node.port, None)
        if cmd == "MGET":
            # First key is a confirmed string; second is nil -> GET fallback.
            return r_array([r_bulk(b"confirmed-value"), r_bulk(None)])
        if cmd == "GET":
            time.sleep(3.0)  # stall the verification GET past the deadline
            return r_bulk(None)
        return r_err("ERR unexpected command " + cmd)

    a = FakeNode("A", handler)
    try:
        reader = make_reader(a)
        started = time.monotonic()
        results, counters = reader.read_batch(
            ["{account}:1000", "{account}:missing"], timeout_s=0.25
        )
        elapsed = time.monotonic() - started
        check("retention: MGET-confirmed hit stays hit",
              results[0].status == "hit" and results[0].value == "confirmed-value"
              and results[0].mode == "mget",
              str(results[0].to_dict()))
        check("retention: stalled nil item is timeout, not lost",
              results[1].status == "timeout" and results[1].mode == "mget+get",
              str(results[1].to_dict()))
        check("retention: one MGET + one sent GET, one connection",
              counters.as_dict()["mget_count"] == 1
              and counters.as_dict()["get_count"] == 1
              and counters.as_dict()["connections_opened"] == 1,
              str(counters.as_dict()))
        check("retention: whole batch bounded by shared deadline", elapsed < 1.5,
              f"{elapsed:.3f}s")
    finally:
        a.close()


def test_distinct_slots_run_as_groups() -> None:
    a = FakeNode("A", multi_slot_handler)
    try:
        reader = make_reader(a)
        keys = ["foo", "{account}:1000"]  # slots 12182 and 1407
        results, counters = reader.read_batch(keys, timeout_s=5.0)
        check("multi-slot: input order preserved",
              [r.key for r in results] == keys
              and all(r.status == "hit" for r in results),
              str([(r.key, r.status) for r in results]))
        d = counters.as_dict()
        check("multi-slot: one MGET per slot group, shared connection",
              d["mget_count"] == 2 and d["get_count"] == 0
              and d["connections_opened"] == 1, str(d))
        mgets = a.command_log("MGET")
        check("multi-slot: each group MGET carried its own key",
              sorted(tuple(m[2]) for m in mgets) == sorted([("foo",), ("{account}:1000",)]),
              str(mgets))
    finally:
        a.close()


if __name__ == "__main__":
    test_stable_merge_and_nil_fallback()
    test_duplicate_keys_preserved()
    test_tryagain_split_ask_and_nil()
    test_all_missing_ask_mget_then_get()
    test_moved_updates_ownership_and_rereads()
    test_deadline_shared_and_timeout_reported()
    test_confirmed_hits_survive_later_fallback_timeout()
    test_distinct_slots_run_as_groups()
    print("all batch reader checks passed")
