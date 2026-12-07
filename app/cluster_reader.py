"""Slot-aware batch reader: merge same-slot keys into one MGET.

The page used to issue one GET per session key. This module groups a batch by
hash slot and, whenever slot ownership is known and stable, sends a single
``MGET`` per slot group. Different slot groups run concurrently.

Wire semantics that shape the degradation ladder (verified against the Redis
8.12 source and the live cluster):

* Redis 8's ``MGET`` answers **nil for both missing keys and non-string
  values** (``o == NULL || o->type != OBJ_STRING -> addReplyNull``). So every
  nil / per-element-error item is re-read with the original ``GET`` semantics:
  nil -> ``miss``, ``-WRONGTYPE`` -> ``error``. Confirmed bulk-string elements
  are kept as hits and never re-queried.
* While a slot is MIGRATING on the owner, a multi-key request whose keys are
  split between keys still local and keys already moved gets
  ``-TRYAGAIN Multiple keys request during rehashing of slot``
  (``CLUSTER_REDIR_UNSTABLE``). On TRYAGAIN we split the group in halves and
  retry MGET recursively; a singleton can never mix existing/missing keys, so
  the recursion bottoms out at one-key MGETs. When the remaining budget is too
  small for another split round, or for a command-level error, we fall back to
  authoritative per-key GETs.
* If *all* keys of an MGET are missing on the migrating source, Redis answers
  ``ASK <slot> <target>`` for the whole command. ASK does not change the slot
  map: on the target connection we pipeline ``ASKING`` + the original
  ``MGET``/``GET``. ``MOVED`` updates the slot map and the command is re-issued
  at the new owner.
* Queueing, every send/receive, the split retries and the GET fallbacks share
  one absolute deadline created when the batch is accepted. Timeouts are reported
  per key (already confirmed results are retained) and never reset the clock.
* A batch-scoped connection pool keeps at most one TCP connection per
  address and serializes uses on it, so a connection shared by an MGET, its
  split children and GET fallbacks is opened and counted once.
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

from .resp import (
    NodeConnection,
    ProtocolError,
    ReadTimedOut,
    RespError,
    key_slot,
)


class NodeError(Exception):
    """A structural / topology problem (not a per-key read timeout)."""


@dataclass
class SlotMap:
    """Thread-safe view of which node owns a slot."""

    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _slots: dict[int, str] = field(default_factory=dict, repr=False)

    def owner(self, slot: int) -> str | None:
        with self._lock:
            return self._slots.get(slot)

    def set_owner(self, slot: int, node_id: str) -> None:
        with self._lock:
            self._slots[slot] = node_id


@dataclass
class GetResult:
    key: str
    slot: int
    status: str  # "hit" | "miss" | "timeout" | "error"
    value: str | None = None
    error: str | None = None
    hops: list[str] = field(default_factory=list)
    connections: int = 0
    served_by: str | None = None
    mode: str | None = None  # "mget" | "get" | "mget+get"

    def to_dict(self) -> dict:
        return {
            "key": self.key,
            "slot": self.slot,
            "status": self.status,
            "value": self.value,
            "error": self.error,
            "hops": self.hops,
            "connections": self.connections,
            "served_by": self.served_by,
            "mode": self.mode,
        }


class WireCounters:
    """Thread-safe counts of commands actually issued and sockets opened."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.get_count = 0
        self.mget_count = 0
        self.asking_count = 0
        self.tryagain_count = 0
        self.connections_opened = 0

    def note_sent(self, command_name) -> None:
        name = (
            command_name.decode("utf-8", "replace")
            if isinstance(command_name, bytes)
            else str(command_name)
        )
        with self._lock:
            if name == "GET":
                self.get_count += 1
            elif name == "MGET":
                self.mget_count += 1
            elif name == "ASKING":
                self.asking_count += 1

    def note_connection(self) -> None:
        with self._lock:
            self.connections_opened += 1

    def note_tryagain(self) -> None:
        with self._lock:
            self.tryagain_count += 1

    def as_dict(self) -> dict:
        with self._lock:
            return {
                "get_count": self.get_count,
                "mget_count": self.mget_count,
                "asking_count": self.asking_count,
                "tryagain_count": self.tryagain_count,
                "connections_opened": self.connections_opened,
            }


class SharedConnection:
    """One TCP connection to one address, shared by every batch command.

    Command uses are serialized because a RESP connection is a single
    request/response stream. A failure discards the socket; the next use opens
    a fresh one (and the counter records that new connection).
    """

    def __init__(self, host: str, port: int, deadline: float, counters: WireCounters):
        self.host = host
        self.port = port
        self.deadline = deadline
        self.counters = counters
        self._lock = threading.Lock()
        self._conn: NodeConnection | None = None

    def _note_sent(self, command_name) -> None:
        self.counters.note_sent(command_name)

    def _ensure_locked(self) -> NodeConnection:
        if self._conn is None:
            self._conn = NodeConnection(
                self.host, self.port, self.deadline, on_sent=self._note_sent
            )
            self.counters.note_connection()
        return self._conn

    def command(self, *args) -> object:
        with self._lock:
            try:
                return self._ensure_locked().command(*args)
            except (ReadTimedOut, ProtocolError, OSError):
                self._drop_locked()
                raise

    def commands(self, *command_args) -> list:
        with self._lock:
            try:
                return self._ensure_locked().commands(*command_args)
            except (ReadTimedOut, ProtocolError, OSError):
                self._drop_locked()
                raise

    def _drop_locked(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except OSError:
                pass
            self._conn = None

    def close(self) -> None:
        with self._lock:
            self._drop_locked()


class BatchConnectionPool:
    """Batch-scoped map of address -> shared connection."""

    def __init__(self, deadline: float, counters: WireCounters):
        self.deadline = deadline
        self.counters = counters
        self._conns: dict[tuple[str, int], SharedConnection] = {}
        self._lock = threading.Lock()

    def get(self, host: str, port: int) -> SharedConnection:
        key = (host, port)
        with self._lock:
            conn = self._conns.get(key)
            if conn is None:
                conn = SharedConnection(host, port, self.deadline, self.counters)
                self._conns[key] = conn
            return conn

    def close_all(self) -> None:
        with self._lock:
            for conn in self._conns.values():
                conn.close()
            self._conns.clear()


class ClusterReader:
    # Below this much remaining budget we stop splitting TRYAGAIN groups and
    # go straight to per-key GETs; the deadline still bounds every call.
    SPLIT_MIN_REMAINING_S = 0.03

    def __init__(self, seed_nodes: list[tuple[str, int]], connect_timeout: float = 2.0):
        if not seed_nodes:
            raise ValueError("at least one seed node is required")
        self.seed_nodes = list(seed_nodes)
        self.connect_timeout = connect_timeout
        self.slot_map = SlotMap()
        self.addrs: dict[str, tuple[str, int]] = {}
        # Maps an address (host:port, possibly a container IP reported by
        # CLUSTER SLOTS) to the node id we know it by.
        self.id_by_addr: dict[tuple[str, int], str] = {}
        self._topology_lock = threading.Lock()
        self.refresh_from_cluster()

    # -- topology ----------------------------------------------------------
    def raw_command(self, node: tuple[str, int], *args) -> object:
        """One command on a fresh connection to a specific node.

        Tests use this to see ASK/MOVED verbatim instead of following them.
        """
        conn = NodeConnection(node[0], node[1], time.monotonic() + self.connect_timeout)
        try:
            return conn.command(*args)
        finally:
            conn.close()

    def refresh_from_cluster(self) -> None:
        with self._topology_lock:
            last_error = "no seed node reachable"
            for host, port in self.seed_nodes:
                try:
                    conn = NodeConnection(host, port, time.monotonic() + self.connect_timeout)
                except (OSError, ReadTimedOut, ProtocolError) as exc:
                    last_error = str(exc)
                    continue
                try:
                    reply = conn.command("CLUSTER", "SLOTS")
                except (ProtocolError, ReadTimedOut, OSError) as exc:
                    last_error = str(exc)
                    conn.close()
                    continue
                conn.close()
                if not isinstance(reply, list):
                    last_error = "unexpected CLUSTER SLOTS reply"
                    continue
                self._apply_cluster_slots(reply, host)
                return
            raise NodeError(f"could not read CLUSTER SLOTS: {last_error}")

    def _apply_cluster_slots(self, reply: list, seed_host: str) -> None:
        owners: dict[int, str] = {}
        for entry in reply:
            if not isinstance(entry, list) or len(entry) < 3:
                continue
            master = entry[2]
            if not isinstance(master, list) or len(master) < 3:
                continue
            ip_raw, port_raw, node_id_raw = master[0], master[1], master[2]
            if not isinstance(node_id_raw, bytes):
                continue
            node_id = node_id_raw.decode()
            ip = ip_raw.decode() if isinstance(ip_raw, bytes) else str(ip_raw)
            if ip in ("", "?"):
                ip = seed_host
            addr = (ip, int(port_raw))
            self.addrs[node_id] = addr
            self.id_by_addr[addr] = node_id
            for slot in range(int(entry[0]), int(entry[1]) + 1):
                owners[slot] = node_id
        for slot, node_id in owners.items():
            self.slot_map.set_owner(slot, node_id)

    def _address_id(self, host: str, port: int) -> str:
        return self.id_by_addr.get((host, port), f"{host}:{port}")

    def owner_id(self, slot: int) -> str | None:
        return self.slot_map.owner(slot)

    def address_of(self, node_id: str) -> tuple[str, int] | None:
        return self.addrs.get(node_id)

    # -- batch entry point --------------------------------------------------
    def read_batch(
        self,
        keys: list[str],
        timeout_s: float | None = None,
        deadline: float | None = None,
    ) -> tuple[list[GetResult], WireCounters]:
        """Read all keys in input order, merging same-slot keys into MGET.

        Returns one :class:`GetResult` per input occurrence (duplicates kept)
        and the wire counters for the whole batch. ``deadline`` is the single
        absolute budget shared by every group; pass one created at batch
        acceptance so queueing/retries consume the same limit.
        """
        keys = list(keys)
        if deadline is None:
            budget = timeout_s if timeout_s is not None else 1.5
            deadline = time.monotonic() + max(0.001, budget)
        counters = WireCounters()
        pool = BatchConnectionPool(deadline, counters)
        results: list[GetResult | None] = [None] * len(keys)

        groups: dict[int, list[tuple[int, str]]] = {}
        slot_order: list[int] = []
        for idx, key in enumerate(keys):
            slot = key_slot(key)
            if slot not in groups:
                groups[slot] = []
                slot_order.append(slot)
            groups[slot].append((idx, key))

        try:
            if len(groups) == 1:
                slot = slot_order[0]
                self._run_slot_group(slot, groups[slot], deadline, pool, counters, results)
            else:
                # Different slots advance independently, each on its own
                # worker; the pool serializes shared-address socket use.
                with ThreadPoolExecutor(
                    max_workers=len(slot_order), thread_name_prefix="slot-read"
                ) as executor:
                    futures = [
                        executor.submit(
                            self._run_slot_group,
                            slot,
                            groups[slot],
                            deadline,
                            pool,
                            counters,
                            results,
                        )
                        for slot in slot_order
                    ]
                    for future in futures:
                        future.result()
        finally:
            pool.close_all()

        for idx, key in enumerate(keys):
            if results[idx] is None:
                results[idx] = GetResult(
                    key, key_slot(key), "error", error="batch reader produced no result"
                )
        return results, counters

    def _run_slot_group(
        self,
        slot: int,
        entries: list[tuple[int, str]],
        deadline: float,
        pool: BatchConnectionPool,
        counters: WireCounters,
        results: list[GetResult | None],
    ) -> None:
        """Top-level guard for one slot group; never raises."""
        try:
            self._mget_subgroup(
                slot, entries, deadline, pool, counters, results,
                prefix_path=[], prefix_addrs=frozenset(),
            )
        except ReadTimedOut:
            self._settle_unsettled(
                entries, results, slot, "timeout", None, [], set()
            )
        except (OSError, ProtocolError, NodeError) as exc:
            self._settle_unsettled(
                entries, results, slot, "error", str(exc), [], set()
            )

    # -- merged MGET with split degradation --------------------------------
    def _mget_subgroup(
        self,
        slot: int,
        items: list[tuple[int, str]],
        deadline: float,
        pool: BatchConnectionPool,
        counters: WireCounters,
        results: list[GetResult | None],
        prefix_path: list[str],
        prefix_addrs: frozenset[tuple[str, int]] | set[tuple[str, int]],
    ) -> None:
        """Issue one MGET for ``items``, following redirects for the group.

        On TRYAGAIN the group is split recursively; nil elements are handed to
        the per-key GET engine.
        """
        path: list[str] = list(prefix_path)
        addrs: set[tuple[str, int]] = set(prefix_addrs)
        keys = [key for _, key in items]

        owner = self.slot_map.owner(slot)
        if owner is None:
            try:
                self.refresh_from_cluster()
            except NodeError as exc:
                self._settle_unsettled(items, results, slot, "error", str(exc), path, addrs)
                return
            owner = self.slot_map.owner(slot)
        if owner is None:
            self._settle_unsettled(items, results, slot, "error",
                                   "slot owner unknown", path, addrs)
            return
        addr = self.address_of(owner)
        if addr is None:
            self._settle_unsettled(
                items, results, slot, "error", f"unknown owner {owner!r}", path, addrs
            )
            return
        host, port = addr
        asking = False

        try:
            while True:
                if deadline - time.monotonic() <= 0:
                    raise ReadTimedOut()
                conn = pool.get(host, port)
                addrs.add((host, port))

                if asking:
                    # ASKING and the original MGET go out back to back on this
                    # same connection; ownership is NOT updated for ASK.
                    asking = False
                    path.append(f"ASKING {host}:{port}")
                    path.append(f"MGET {host}:{port}")
                    ask_reply, reply = conn.commands(
                        ("ASKING",), ("MGET", *keys)
                    )
                    if isinstance(ask_reply, RespError):
                        raise NodeError(f"ASKING rejected: {ask_reply.message}")
                else:
                    path.append(f"MGET {host}:{port}")
                    reply = conn.command("MGET", *keys)

                if not isinstance(reply, RespError):
                    break

                redirect = _parse_redirect(reply.message)
                if redirect is not None:
                    kind, redir_slot, new_host, new_port = redirect
                    path.append(f"{kind} {host}:{port}")
                    if redir_slot != slot:
                        raise NodeError(
                            f"{kind} for slot {redir_slot} while reading key in slot {slot}"
                        )
                    if kind == "MOVED":
                        # Ownership changed for good: update the map and
                        # re-issue the MGET at the new owner.
                        self.slot_map.set_owner(
                            slot, self._address_id(new_host, new_port)
                        )
                        host, port = new_host, new_port
                        asking = False
                    else:  # ASK: importing node only, map stays untouched.
                        host, port = new_host, new_port
                        asking = True
                    continue

                if reply.message.startswith("TRYAGAIN"):
                    counters.note_tryagain()
                    path.append(f"TRYAGAIN {host}:{port}")
                    remaining = deadline - time.monotonic()
                    if len(items) >= 2 and remaining > self.SPLIT_MIN_REMAINING_S:
                        # Split the mixed group so keys still local and keys
                        # already moved land in separate MGETs; recurse under
                        # the same deadline and shared pool.
                        mid = len(items) // 2
                        self._mget_subgroup(
                            slot, items[:mid], deadline, pool, counters, results,
                            path, addrs,
                        )
                        self._mget_subgroup(
                            slot, items[mid:], deadline, pool, counters, results,
                            path, addrs,
                        )
                        return
                    # Little budget left (or already a singleton): switch the
                    # whole subgroup to authoritative per-key GETs.
                    self._get_each(
                        slot, items, deadline, pool, counters, results, path, addrs
                    )
                    return

                # Any other command-level error reply: reproduce per-key
                # semantics with plain GETs.
                path.append(f"ERROR {host}:{port}: {reply.message}")
                self._get_each(
                    slot, items, deadline, pool, counters, results, path, addrs
                )
                return
        except ReadTimedOut:
            self._settle_unsettled(items, results, slot, "timeout", None, path, addrs)
            return
        except (OSError, ProtocolError, NodeError) as exc:
            self._settle_unsettled(
                items, results, slot, "error", str(exc), path, addrs
            )
            return

        if not isinstance(reply, list):
            self._get_each(slot, items, deadline, pool, counters, results, path, addrs)
            return

        final_host, final_port = host, port
        for pos, (idx, key) in enumerate(items):
            element = reply[pos] if pos < len(reply) else None
            if isinstance(element, bytes):
                # Confirmed string value from the merged command.
                results[idx] = GetResult(
                    key,
                    slot,
                    "hit",
                    value=element.decode("utf-8", "replace"),
                    hops=list(path),
                    connections=len(addrs),
                    served_by=f"{final_host}:{final_port}",
                    mode="mget",
                )
            else:
                # nil (missing OR non-string in Redis 8) or a per-element
                # error: verify with the original GET semantics.
                self._get_one_into(
                    idx, key, slot, deadline, pool, counters, results,
                    prefix_path=path, prefix_addrs=addrs, mode="mget+get",
                )

    def _get_each(
        self,
        slot: int,
        items: list[tuple[int, str]],
        deadline: float,
        pool: BatchConnectionPool,
        counters: WireCounters,
        results: list[GetResult | None],
        prefix_path: list[str],
        prefix_addrs: set[tuple[str, int]],
    ) -> None:
        for idx, key in items:
            if results[idx] is not None:
                continue
            self._get_one_into(
                idx, key, slot, deadline, pool, counters, results,
                prefix_path=prefix_path, prefix_addrs=prefix_addrs, mode="get",
            )

    def _get_one_into(
        self,
        idx: int,
        key: str,
        slot: int,
        deadline: float,
        pool: BatchConnectionPool,
        counters: WireCounters,
        results: list[GetResult | None],
        prefix_path: list[str],
        prefix_addrs: set[tuple[str, int]],
        mode: str,
    ) -> None:
        result = self._get_one(
            key, slot, deadline, pool, counters, prefix_path, prefix_addrs
        )
        result.mode = mode
        results[idx] = result

    # -- redirect-aware GET (the fallback engine / single-key API) ----------
    def masked_get(self, key: str, timeout_s: float) -> GetResult:
        """GET one key, following ASK/MOVED, all under one wall-clock budget.

        Kept as the direct single-key entry point (and used by callers that
        want pure GET semantics); the batch path uses the same engine for its
        nil-element verification and TRYAGAIN fallbacks.
        """
        deadline = time.monotonic() + max(0.001, timeout_s)
        counters = WireCounters()
        pool = BatchConnectionPool(deadline, counters)
        slot = key_slot(key)
        try:
            result = self._get_one(key, slot, deadline, pool, counters)
            result.mode = "get"
            return result
        finally:
            pool.close_all()

    def _get_one(
        self,
        key: str,
        slot: int,
        deadline: float,
        pool: BatchConnectionPool,
        counters: WireCounters,
        prefix_path: list[str] | None = None,
        prefix_addrs: set[tuple[str, int]] | None = None,
    ) -> GetResult:
        """Authoritative GET for one key under the shared batch deadline."""
        path: list[str] = list(prefix_path or [])
        addrs: set[tuple[str, int]] = set(prefix_addrs or ())

        owner = self.slot_map.owner(slot)
        if owner is None:
            try:
                self.refresh_from_cluster()
            except NodeError as exc:
                return GetResult(key, slot, "error", error=str(exc),
                                  hops=path, connections=len(addrs))
            owner = self.slot_map.owner(slot)
        if owner is None:
            return GetResult(key, slot, "error", error="slot owner unknown",
                             hops=path, connections=len(addrs))
        addr = self.address_of(owner)
        if addr is None:
            return GetResult(key, slot, "error", error=f"unknown owner {owner!r}",
                              hops=path, connections=len(addrs))
        host, port = addr
        asking = False

        try:
            while True:
                if deadline - time.monotonic() <= 0:
                    raise ReadTimedOut()
                conn = pool.get(host, port)
                addrs.add((host, port))

                if asking:
                    # ASKING and the original GET go out in one write on this
                    # same connection, exactly as required.
                    asking = False
                    path.append(f"ASKING {host}:{port}")
                    path.append(f"GET {host}:{port}")
                    ask_reply, reply = conn.commands(
                        ("ASKING",), ("GET", key)
                    )
                    if isinstance(ask_reply, RespError):
                        raise NodeError(f"ASKING rejected: {ask_reply.message}")
                else:
                    path.append(f"GET {host}:{port}")
                    reply = conn.command("GET", key)

                if not isinstance(reply, RespError):
                    return self._finish_get(key, slot, reply, path, addrs, host, port)

                redirect = _parse_redirect(reply.message)
                if redirect is None:
                    # Original GET semantics: a non-redirect error reply (notably
                    # WRONGTYPE for a non-string key) is the per-key error.
                    return GetResult(
                        key,
                        slot,
                        "error",
                        error=reply.message,
                        hops=list(path),
                        connections=len(addrs),
                        served_by=f"{host}:{port}",
                    )
                kind, new_slot, new_host, new_port = redirect
                path.append(f"{kind} {host}:{port}")
                if new_slot != slot:
                    raise NodeError(
                        f"{kind} for slot {new_slot} while reading key in slot {slot}"
                    )

                if kind == "MOVED":
                    # Ownership changed for good: update the map and reconnect
                    # (the pool hands out the shared connection for the new
                    # address lazily).
                    self.slot_map.set_owner(
                        new_slot, self._address_id(new_host, new_port)
                    )
                    host, port = new_host, new_port
                    asking = False
                else:  # ASK: import node; ownership stays where it was.
                    host, port = new_host, new_port
                    asking = True
        except ReadTimedOut:
            return GetResult(key, slot, "timeout", hops=list(path),
                             connections=len(addrs))
        except (OSError, ProtocolError, NodeError) as exc:
            return GetResult(key, slot, "error", error=str(exc), hops=list(path),
                             connections=len(addrs))

    @staticmethod
    def _finish_get(
        key: str,
        slot: int,
        reply: object,
        path: list[str],
        addrs: set[tuple[str, int]],
        host: str,
        port: int,
    ) -> GetResult:
        served_by = f"{host}:{port}"
        connections = len(addrs)
        if reply is None:
            return GetResult(key, slot, "miss", hops=list(path),
                             connections=connections, served_by=served_by)
        value = reply.decode("utf-8", "replace") if isinstance(reply, bytes) else str(reply)
        return GetResult(key, slot, "hit", value=value, hops=list(path),
                         connections=connections, served_by=served_by)

    @staticmethod
    def _settle_unsettled(
        items: list[tuple[int, str]],
        results: list[GetResult | None],
        slot: int,
        status: str,
        error: str | None,
        path: list[str],
        addrs: set[tuple[str, int]],
    ) -> None:
        for idx, key in items:
            if results[idx] is None:
                results[idx] = GetResult(
                    key, slot, status, error=error, hops=list(path),
                    connections=len(addrs),
                )


def _parse_redirect(message: str) -> tuple[str, int, str, int] | None:
    """Parse 'ASK 3300 10.0.0.4:6379' / 'MOVED 3300 10.0.0.1:6379'."""
    parts = message.split()
    if len(parts) != 3 or parts[0] not in ("ASK", "MOVED"):
        return None
    try:
        slot = int(parts[1])
    except ValueError:
        return None
    host, sep, port = parts[2].rpartition(":")
    if not sep or not host:
        return None
    try:
        return parts[0], slot, host, int(port)
    except ValueError:
        return None
