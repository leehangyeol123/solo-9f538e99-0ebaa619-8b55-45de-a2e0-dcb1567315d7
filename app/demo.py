"""Demo state: cluster reader, slot-move bookkeeping, concurrent batch reads."""

from __future__ import annotations

import socket
import threading
import time

from . import migrate
from .cluster_reader import ClusterReader
from .config import Config

PHASE_IDLE = "idle"
PHASE_MIGRATING = "migrating"
PHASE_COMMITTED = "committed"


def _resolve_ip(host: str) -> str | None:
    """Resolve a configured node host (Docker service name / localhost) to IP."""
    try:
        return socket.gethostbyname(host)
    except OSError:
        return None


class Demo:
    def __init__(self, config: Config):
        self.config = config
        self.lock = threading.RLock()
        self.reader = ClusterReader(config.addresses(), connect_timeout=config.connect_timeout_s)
        self.copied: set[str] = set()
        self.slot_state = "stable"  # stable | moving | committed
        self.last_migration_error: str | None = None
        self.migration_log: list[str] = []

    # -- status ---------------------------------------------------------------
    def status(self) -> dict:
        with self.lock:
            return {
                "phase": self._phase(),
                "slot": self.config.slot,
                "slot_state": self.slot_state,
                "source": self.config.source,
                "target": self.config.target,
                "nodes": {name: f"{h}:{p}" for name, (h, p) in self.config.nodes.items()},
                "sample_keys": list(self.config.sample_keys),
                "copied": sorted(self.copied),
                "owner": self._owner_label(self.config.slot),
                "read_timeout_ms": int(self.config.read_timeout_s * 1000),
                "migration_log": list(self.migration_log),
                "last_migration_error": self.last_migration_error,
            }

    def _phase(self) -> str:
        if self.slot_state == "committed":
            return PHASE_COMMITTED
        if self.slot_state == "moving":
            return PHASE_MIGRATING
        return PHASE_IDLE

    def _owner_label(self, slot: int) -> str:
        node_id = self.reader.owner_id(slot)
        if node_id is None:
            return "unknown"
        addr = self.reader.address_of(node_id)
        if addr is None:
            return node_id
        host, port = addr
        for name, node_addr in self.config.nodes.items():
            if node_addr == addr:
                return name
        # CLUSTER SLOTS reports the node's actual address. In Docker that is
        # the container IP while REDIS_NODES uses the compose service name
        # (redis-1:6379); resolve the configured name to compare IPs.
        for name, (cfg_host, cfg_port) in self.config.nodes.items():
            if cfg_port == port and _resolve_ip(cfg_host) == host:
                return name
        # Local harness uses unique host ports (7001/7002/7003): a port-only
        # match is unambiguous there. In the compose network every node
        # listens on 6379, so an ambiguous port match must not mislabel.
        same_port = [name for name, node_addr in self.config.nodes.items()
                     if node_addr[1] == port]
        if len(same_port) == 1:
            return same_port[0]
        return f"{host}:{port}"

    def cluster_view(self) -> dict:
        """What each node itself reports for the migrated slot."""
        view: dict = {"slot": self.config.slot, "nodes": {}}
        for name, addr in self.config.nodes.items():
            entry: dict = {}
            try:
                slots = self.reader.raw_command(addr, "CLUSTER", "SLOTS")
                entry["owner_addr"] = _slot_owner_addr(slots, self.config.slot)
                entry["keys_in_slot"] = self.reader.raw_command(
                    addr, "CLUSTER", "COUNTKEYSINSLOT", self.config.slot
                )
                nodes_view = self.reader.raw_command(addr, "CLUSTER", "NODES")
                if isinstance(nodes_view, bytes):
                    nodes_view = nodes_view.decode("utf-8", "replace")
                entry["slot_flags"] = _slot_flags_from_nodes(
                    nodes_view if isinstance(nodes_view, str) else "",
                    self.config.slot,
                )
            except Exception as exc:  # noqa: BLE001 - diagnostic endpoint
                entry["error"] = str(exc)
            view["nodes"][name] = entry
        return view

    # -- migration ------------------------------------------------------------
    def migrate_next_key(self) -> dict:
        """Copy the first not-yet-copied sample key; returns a payload for the UI."""
        with self.lock:
            pending = [k for k in self.config.sample_keys if k not in self.copied]
            if not pending:
                return {"ok": True, "done": True, "migrated": None, "status": self.status()}
            key = pending[0]
            try:
                if self.slot_state != "moving":
                    migrate.begin_slot_move(self.config)
                    self.slot_state = "moving"
                    self.migration_log.append(
                        f"SETSLOT {self.config.slot} IMPORTING/MIGRATING "
                        f"({self.config.source} -> {self.config.target})"
                    )
                try:
                    migrate.migrate_key(
                        self.config, key, timeout=max(2.0, self.config.read_timeout_s * 3)
                    )
                except migrate.MigrationError:
                    # Recover from a half-done previous run: if the key is
                    # already on the target but the source cannot MIGRATE it
                    # (known-source-key error), just treat it as copied.
                    if not self._key_on_target(key):
                        raise
                    self.migration_log.append(f"{key} already present on {self.config.target}")
                self.copied.add(key)
                self.migration_log.append(f"MIGRATE COPY {key} -> {self.config.target}")
                self.last_migration_error = None
                return {
                    "ok": True,
                    "done": len(self.copied) == len(self.config.sample_keys),
                    "migrated": key,
                    "status": self.status(),
                }
            except migrate.MigrationError as exc:
                self.last_migration_error = str(exc)
                self.migration_log.append(f"ERROR: {exc}")
                return {"ok": False, "error": str(exc), "status": self.status()}

    def _key_on_target(self, key: str) -> bool:
        try:
            return migrate.key_exists_on_target(self.config, key)
        except migrate.MigrationError:
            return False

    def commit_slot(self) -> dict:
        """Switch slot ownership to the target once at least one key has moved."""
        with self.lock:
            if not self.copied:
                return {
                    "ok": False,
                    "error": "migrate at least one key before committing the slot",
                    "status": self.status(),
                }
            if self.slot_state != "moving":
                return {"ok": False, "error": "no slot move in progress", "status": self.status()}
            try:
                unmoved = [k for k in self.config.sample_keys if k not in self.copied]
                dropped = migrate.commit_slot(self.config, drop_keys=unmoved)
                for key in dropped:
                    self.migration_log.append(
                        f"DEL {key} on {self.config.source} (never migrated, dropped at commit)"
                    )
                self.slot_state = "committed"
                self.migration_log.append(
                    f"SETSLOT {self.config.slot} NODE {self.config.target} (committed)"
                )
                return {"ok": True, "dropped": dropped, "status": self.status()}
            except migrate.MigrationError as exc:
                self.last_migration_error = str(exc)
                self.migration_log.append(f"ERROR: {exc}")
                return {"ok": False, "error": str(exc), "status": self.status()}

    def reset(self) -> dict:
        """Restore a stable pre-migration state for a rerun."""
        with self.lock:
            try:
                migrate.reset_cluster(self.config)
                self.reader.refresh_from_cluster()
            except migrate.MigrationError as exc:
                self.last_migration_error = str(exc)
                self.migration_log.append(f"ERROR: {exc}")
                return {"ok": False, "error": str(exc), "status": self.status()}
            self.copied.clear()
            self.slot_state = "stable"
            self.last_migration_error = None
            self.migration_log.append(
                f"reset: slot {self.config.slot} restored to {self.config.source}, samples reseeded"
            )
            return {"ok": True, "status": self.status()}

    # -- reads ----------------------------------------------------------------
    def read_batch(self, keys: list[str], timeout_ms: int | None = None) -> dict:
        keys = [k.strip() for k in keys if k and k.strip()]
        if not keys:
            return {"ok": False, "error": "enter at least one key"}
        if len(keys) > self.config.max_batch:
            return {
                "ok": False,
                "error": f"at most {self.config.max_batch} keys per batch",
            }
        timeout_s = self.config.read_timeout_s if timeout_ms is None else timeout_ms / 1000.0
        timeout_s = max(0.05, min(timeout_s, 30.0))
        # The single deadline starts at batch acceptance and is shared by
        # queueing, every socket op, split retries and GET fallbacks.
        started = time.monotonic()
        deadline = started + timeout_s
        results, counters = self.reader.read_batch(keys, deadline=deadline)
        elapsed_ms = round((time.monotonic() - started) * 1000, 1)
        wire = counters.as_dict()
        return {
            "ok": True,
            "results": [r.to_dict() for r in results],
            "summary": {
                "requested": len(keys),
                "hit": sum(1 for r in results if r.status == "hit"),
                "miss": sum(1 for r in results if r.status == "miss"),
                "timeout": sum(1 for r in results if r.status == "timeout"),
                "error": sum(1 for r in results if r.status == "error"),
                # Actual wire usage for this batch: command counts and real
                # TCP opens (a connection shared by several commands/keys is
                # opened once and counted once).
                "get_count": wire["get_count"],
                "mget_count": wire["mget_count"],
                "asking_count": wire["asking_count"],
                "tryagain_count": wire["tryagain_count"],
                "connections": wire["connections_opened"],
                "slot_groups": len({r.slot for r in results}),
                "distinct_slots": sorted({r.slot for r in results}),
                "elapsed_ms": elapsed_ms,
                "timeout_ms": int(timeout_s * 1000),
            },
            "status": self.status(),
        }


def _slot_owner_addr(slots_reply, slot: int) -> str | None:
    if not isinstance(slots_reply, list):
        return None
    for entry in slots_reply:
        if isinstance(entry, list) and len(entry) >= 3 and int(entry[0]) <= slot <= int(entry[1]):
            master = entry[2]
            if isinstance(master, list) and len(master) >= 2:
                return f"{master[0].decode() if isinstance(master[0], bytes) else master[0]}:{master[1]}"
    return None


def _slot_flags_from_nodes(nodes_text: str, slot: int) -> dict[str, bool]:
    """Derive MIGRATING/IMPORTING for one slot from ``CLUSTER NODES`` markers.

    A migrating source prints ``[<slot>->-<target-id>]`` on its own line;
    the importing target prints ``[<slot>-<-<source-id>]``.
    """
    flags = {"importing": False, "migrating": False}
    for line in nodes_text.splitlines():
        if f"[{slot}->-" in line:
            flags["migrating"] = True
        if f"[{slot}-<-" in line or f"[{slot}<-" in line:
            flags["importing"] = True
    return flags
