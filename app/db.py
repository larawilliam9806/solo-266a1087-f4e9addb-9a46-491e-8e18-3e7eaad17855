"""SQLite 持久化：提交日志、原始改动、当前参数、回放进度、历史链摘要。

历史分叉防护
============
主库从旧备份恢复后，可能用同一个提交号记下另一笔标定。为此每条库各自维护
一条 SHA-256 内容链（history_digest 表）：

    digest(0)   = SHA256("paramstore-history-v1" || 0x00)
    digest(seq) = SHA256(digest(seq-1) || 0x00 || seq || 0x00 || 规范化改动)

规范化改动以每笔的设备编号、参数名、数值为准（params 按 key 排序的 JSON），
因此任何较早提交里的一笔改动有出入，后续整段链摘要都会不同。摘要按提交号
O(1) 存取，正常轮询不需要重放或重传已回放的整段日志；旧库启动时做一次性
回填，之后增量维护。
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

# 回放校验状态
VERDICT_OK = "ok"
VERDICT_DIVERGED = "history_diverged"
VERDICT_CHECK_FAILED = "check_failed"

_DIGEST_VERSION = b"paramstore-history-v1"
_SEP = b"\x00"

SCHEMA = """
CREATE TABLE IF NOT EXISTS commit_log (
    seq         INTEGER PRIMARY KEY,
    created_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    change_cnt  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS change_log (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    seq         INTEGER NOT NULL,
    device_id   TEXT NOT NULL,
    params      TEXT NOT NULL,
    seq_ord     INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS param_current (
    device_id   TEXT NOT NULL,
    param_name  TEXT NOT NULL,
    value       REAL NOT NULL,
    seq         INTEGER NOT NULL,
    PRIMARY KEY (device_id, param_name)
);

CREATE TABLE IF NOT EXISTS replay_progress (
    id              INTEGER PRIMARY KEY CHECK (id = 1),
    last_seq        INTEGER NOT NULL,
    updated_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE TABLE IF NOT EXISTS history_digest (
    seq         INTEGER PRIMARY KEY,
    digest      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS replay_verdict (
    id          INTEGER PRIMARY KEY CHECK (id = 1),
    status      TEXT NOT NULL,
    at_seq      INTEGER NOT NULL,
    detail      TEXT,
    updated_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
"""


def connect(db_path: str) -> sqlite3.Connection:
    parent = os.path.dirname(os.path.abspath(db_path))
    os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=30.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


@contextmanager
def session(db_path: str) -> Iterator[sqlite3.Connection]:
    conn = connect(db_path)
    try:
        yield conn
    finally:
        conn.close()


def init_db(db_path: str) -> None:
    with session(db_path) as conn:
        conn.executescript(SCHEMA)
        conn.execute(
            "INSERT OR IGNORE INTO replay_progress(id, last_seq) VALUES (1, 0)"
        )
        conn.execute(
            "INSERT OR IGNORE INTO replay_verdict(id, status, at_seq, detail) "
            "VALUES (1, ?, 0, NULL)",
            (VERDICT_OK,),
        )
        # 旧库（升级前已存在的提交）一次性回填链摘要；之后随提交增量维护
        backfill_digests(conn)


# ---------------------------------------------------------------------------
# 历史链摘要
# ---------------------------------------------------------------------------

def genesis_digest() -> str:
    return hashlib.sha256(_DIGEST_VERSION + _SEP).hexdigest()


def canonical_changes(changes: list[dict[str, Any]]) -> bytes:
    """一笔提交的规范化字节串：设备编号、参数名、数值，保留提交内顺序。

    每个 params 字典按参数名排序后序列化，数值以 JSON 表示为准。
    """
    parts: list[bytes] = []
    for ordinal, change in enumerate(changes):
        device_id = str(change["device_id"])
        params = change["params"]
        if isinstance(params, str):
            # 副本侧从 change_log 取出的是入库时的 JSON 文本，先解析再规范化，
            # 保证主库（内存 dict）与副本（落库文本）算出同样的摘要。
            params = json.loads(params)
        params_text = json.dumps(
            params, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )
        parts.append(str(ordinal).encode("utf-8"))
        parts.append(device_id.encode("utf-8"))
        parts.append(params_text.encode("utf-8"))
    return _SEP.join(parts)


def compute_commit_digest(prev_digest: str, seq: int, changes: list[dict[str, Any]]) -> str:
    h = hashlib.sha256()
    h.update(prev_digest.encode("ascii"))
    h.update(_SEP)
    h.update(str(int(seq)).encode("ascii"))
    h.update(_SEP)
    h.update(canonical_changes(changes))
    return h.hexdigest()


def _digest_at(conn: sqlite3.Connection, seq: int) -> str | None:
    row = conn.execute(
        "SELECT digest FROM history_digest WHERE seq = ?", (int(seq),)
    ).fetchone()
    return row["digest"] if row is not None else None


def backfill_digests(conn: sqlite3.Connection) -> None:
    """为还没有链摘要的提交按序补算（一次性迁移用，单事务完成）。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        last_row = conn.execute(
            "SELECT COALESCE(MAX(seq), 0) AS s FROM history_digest"
        ).fetchone()
        prev_seq = int(last_row["s"])
        prev_digest = _digest_at(conn, prev_seq)
        if prev_digest is None:
            # 全新库：写入创世摘要（INSERT OR IGNORE 保证重复初始化幂等）
            prev_digest = genesis_digest()
            conn.execute(
                "INSERT OR IGNORE INTO history_digest(seq, digest) VALUES (0, ?)",
                (prev_digest,),
            )
            prev_digest = _digest_at(conn, 0) or prev_digest
        gap_rows = conn.execute(
            "SELECT seq FROM commit_log WHERE seq > ? ORDER BY seq ASC",
            (prev_seq,),
        ).fetchall()
        for row in gap_rows:
            seq = int(row["seq"])
            changes = _load_changes(conn, seq)
            prev_digest = compute_commit_digest(prev_digest, seq, changes)
            conn.execute(
                "INSERT INTO history_digest(seq, digest) VALUES (?, ?)",
                (seq, prev_digest),
            )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


def _load_changes(conn: sqlite3.Connection, seq: int) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT device_id, params FROM change_log WHERE seq = ? ORDER BY seq_ord ASC",
        (int(seq),),
    ).fetchall()
    return [
        {"device_id": row["device_id"], "params": row["params"]} for row in rows
    ]


# ---------------------------------------------------------------------------
# 主库写入
# ---------------------------------------------------------------------------

def create_commit(
    conn: sqlite3.Connection, changes: list[dict[str, Any]]
) -> int:
    """一次提交多台设备改动，返回提交号。

    提交号、原始改动、当前参数、历史链摘要在同一个事务里落库。
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        cur = conn.execute(
            "INSERT INTO commit_log(change_cnt) VALUES (?)", (len(changes),)
        )
        seq = int(cur.lastrowid)
        for ordinal, change in enumerate(changes):
            device_id = change["device_id"]
            params: dict[str, float] = change["params"]
            conn.execute(
                "INSERT INTO change_log(seq, device_id, params, seq_ord) "
                "VALUES (?, ?, ?, ?)",
                (seq, device_id, json.dumps(params, ensure_ascii=False), ordinal),
            )
            for name, value in params.items():
                conn.execute(
                    "INSERT INTO param_current(device_id, param_name, value, seq) "
                    "VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(device_id, param_name) DO UPDATE SET "
                    "value=excluded.value, seq=excluded.seq",
                    (device_id, name, float(value), seq),
                )
        prev_digest = _digest_at(conn, seq - 1) or genesis_digest()
        digest = compute_commit_digest(prev_digest, seq, changes)
        conn.execute(
            "INSERT INTO history_digest(seq, digest) VALUES (?, ?)", (seq, digest)
        )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return seq


def create_commit_path(db_path: str, changes: list[dict[str, Any]]) -> int:
    with session(db_path) as conn:
        return create_commit(conn, changes)


# ---------------------------------------------------------------------------
# 主库读取（供副本回放接续校验与主库兜底查询）
# ---------------------------------------------------------------------------

def latest_seq_path(db_path: str) -> int:
    with session(db_path) as conn:
        return latest_seq(conn)


def latest_seq(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT COALESCE(MAX(seq), 0) AS s FROM commit_log").fetchone()
    return int(row["s"])


def fetch_replay_batch(
    conn: sqlite3.Connection, after: int, limit: int | None
) -> dict[str, Any]:
    """同一只读事务（同一读快照）里给出回放接续核对依据与待回放批次。

    返回：
      after          副本自报的已回放提交号
      latest_commit  本快照所见主库最大提交号
      history_digest 主库截至 after 的整段历史链摘要（O(1) 查表）
      commits        本快照里 after 之后、最多 limit 笔提交（含原始改动）

    核对依据与待回放批次取自同一快照，两者不可能来自不同时间点。
    """
    conn.execute("BEGIN")
    try:
        latest = latest_seq(conn)
        digest = _digest_at(conn, int(after))
        if digest is None:
            # 主库没有该提交号（已被备份恢复截断等），交由副本判定为落后/分叉
            digest = ""
        commits = _read_commits_after(conn, int(after), limit)
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return {
        "after": int(after),
        "latest_commit": latest,
        "history_digest": digest,
        "commits": commits,
    }


def fetch_replay_batch_path(
    db_path: str, after: int, limit: int | None
) -> dict[str, Any]:
    with session(db_path) as conn:
        return fetch_replay_batch(conn, after, limit)


def _read_commits_after(
    conn: sqlite3.Connection, last_seq: int, limit: int | None
) -> list[dict[str, Any]]:
    """按提交顺序取回待回放提交，每笔包含其全部原始改动（保留提交内顺序）。

    注意 LIMIT 作用在提交（commit_log 行）上，而不是 JOIN 后的改动行，
    否则一笔多设备提交会被截断成半个提交。
    """
    seq_sql = "SELECT seq FROM commit_log WHERE seq > ? ORDER BY seq ASC"
    params: list[Any] = [last_seq]
    if limit is not None and limit > 0:
        seq_sql += " LIMIT ?"
        params.append(int(limit))
    seq_rows = conn.execute(seq_sql, params).fetchall()
    if not seq_rows:
        return []
    seqs = [int(row["seq"]) for row in seq_rows]
    placeholders = ",".join("?" for _ in seqs)
    rows = conn.execute(
        f"SELECT cl.seq, cl.created_at, c.device_id, c.params, c.seq_ord "
        f"FROM commit_log cl "
        f"JOIN change_log c ON c.seq = cl.seq "
        f"WHERE cl.seq IN ({placeholders}) "
        f"ORDER BY cl.seq ASC, c.seq_ord ASC",
        seqs,
    ).fetchall()
    commits: dict[int, dict[str, Any]] = {}
    for row in rows:
        seq = int(row["seq"])
        item = commits.setdefault(
            seq,
            {"seq": seq, "created_at": row["created_at"], "changes": []},
        )
        item["changes"].append(
            {
                "device_id": row["device_id"],
                "params": json.loads(row["params"]),
            }
        )
    return [commits[s] for s in sorted(commits)]


def read_snapshot_primary(
    conn: sqlite3.Connection, device_ids: list[str], min_commit: int
) -> dict[str, Any]:
    """主库一致快照：同一只读事务里取水位与参数。min_commit 不满足时 not_ready。"""
    conn.execute("BEGIN")
    try:
        snapshot = latest_seq(conn)
        if snapshot < min_commit:
            conn.execute("ROLLBACK")
            return {"ready": False, "source": "primary", "snapshot_commit": snapshot}
        placeholders = ",".join("?" for _ in device_ids)
        rows = conn.execute(
            f"SELECT device_id, param_name, value, seq "
            f"FROM param_current WHERE device_id IN ({placeholders})",
            device_ids,
        ).fetchall() if device_ids else []
        devices = _group_device_rows(rows)
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return {
        "ready": True,
        "source": "primary",
        "snapshot_commit": snapshot,
        "devices": devices,
    }


# ---------------------------------------------------------------------------
# 副本回放与读取
# ---------------------------------------------------------------------------

def apply_commit(conn: sqlite3.Connection, commit: dict[str, Any]) -> int:
    """按原始改动回放一笔提交；参数、进度、历史链摘要在同一个事务里落库。"""
    seq = int(commit["seq"])
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            "SELECT last_seq FROM replay_progress WHERE id = 1"
        ).fetchone()
        last_seq = int(row["last_seq"])
        if seq <= last_seq:
            # 已回放（如轮询重试），幂等跳过
            conn.execute("ROLLBACK")
            return last_seq
        if seq != last_seq + 1:
            conn.execute("ROLLBACK")
            raise RuntimeError(
                f"回放顺序断裂：本地 last_seq={last_seq}，收到 seq={seq}"
            )
        for ordinal, change in enumerate(commit["changes"]):
            device_id = change["device_id"]
            params = change["params"]
            conn.execute(
                "INSERT INTO change_log(seq, device_id, params, seq_ord) "
                "VALUES (?, ?, ?, ?)",
                (seq, device_id, json.dumps(params, ensure_ascii=False), ordinal),
            )
            for name, value in params.items():
                conn.execute(
                    "INSERT INTO param_current(device_id, param_name, value, seq) "
                    "VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(device_id, param_name) DO UPDATE SET "
                    "value=excluded.value, seq=excluded.seq",
                    (device_id, name, float(value), seq),
                )
        conn.execute(
            "INSERT INTO commit_log(seq, created_at, change_cnt) "
            "VALUES (?, ?, ?) "
            "ON CONFLICT(seq) DO NOTHING",
            (seq, commit.get("created_at"), len(commit["changes"])),
        )
        # 副本独立重算链摘要，不直接信任主库给的摘要
        prev_digest = _digest_at(conn, last_seq) or genesis_digest()
        digest = compute_commit_digest(prev_digest, seq, commit["changes"])
        conn.execute(
            "INSERT INTO history_digest(seq, digest) VALUES (?, ?) "
            "ON CONFLICT(seq) DO NOTHING",
            (seq, digest),
        )
        conn.execute(
            "UPDATE replay_progress SET last_seq = ?, "
            "updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = 1",
            (seq,),
        )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return seq


def replica_last_seq(conn: sqlite3.Connection) -> int:
    row = conn.execute(
        "SELECT last_seq FROM replay_progress WHERE id = 1"
    ).fetchone()
    return int(row["last_seq"]) if row is not None else 0


def replica_history_digest(conn: sqlite3.Connection, seq: int) -> str:
    """副本截至 seq 的链摘要；seq=0 且为空库时返回创世摘要。"""
    return _digest_at(conn, int(seq)) or genesis_digest()


# -- 回放接续核对结论（持久化，重启后仍可见） --------------------------------

def record_verdict(
    conn: sqlite3.Connection, status: str, at_seq: int, detail: str | None
) -> None:
    conn.execute(
        "UPDATE replay_verdict SET status = ?, at_seq = ?, detail = ?, "
        "updated_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE id = 1",
        (status, int(at_seq), detail),
    )


def record_verdict_path(
    db_path: str, status: str, at_seq: int, detail: str | None
) -> None:
    with session(db_path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            record_verdict(conn, status, at_seq, detail)
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise


def read_verdict(conn: sqlite3.Connection) -> dict[str, Any]:
    row = conn.execute(
        "SELECT status, at_seq, detail FROM replay_verdict WHERE id = 1"
    ).fetchone()
    if row is None:
        return {"status": VERDICT_OK, "at_seq": 0, "detail": None}
    return {
        "status": row["status"],
        "at_seq": int(row["at_seq"]),
        "detail": row["detail"],
    }


def read_verdict_path(db_path: str) -> dict[str, Any]:
    with session(db_path) as conn:
        return read_verdict(conn)


def read_snapshot_replica(
    conn: sqlite3.Connection, device_ids: list[str], min_commit: int
) -> dict[str, Any]:
    """副本一致快照：水位（回放进度）与参数同一只读事务读取。"""
    conn.execute("BEGIN")
    try:
        snapshot = replica_last_seq(conn)
        if snapshot < min_commit:
            conn.execute("ROLLBACK")
            return {"ready": False, "source": "replica", "snapshot_commit": snapshot}
        placeholders = ",".join("?" for _ in device_ids)
        rows = conn.execute(
            f"SELECT device_id, param_name, value, seq "
            f"FROM param_current WHERE device_id IN ({placeholders})",
            device_ids,
        ).fetchall() if device_ids else []
        devices = _group_device_rows(rows)
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return {
        "ready": True,
        "source": "replica",
        "snapshot_commit": snapshot,
        "devices": devices,
    }


def read_snapshot_replica_path(
    db_path: str, device_ids: list[str], min_commit: int
) -> dict[str, Any]:
    """便捷封装：自带连接的副本快照读取，便于丢进线程池。"""
    with session(db_path) as conn:
        return read_snapshot_replica(conn, device_ids, min_commit)


def read_snapshot_primary_path(
    db_path: str, device_ids: list[str], min_commit: int
) -> dict[str, Any]:
    """便捷封装：自带连接的主库快照读取，便于丢进线程池。"""
    with session(db_path) as conn:
        return read_snapshot_primary(conn, device_ids, min_commit)


def _group_device_rows(rows: list[sqlite3.Row]) -> dict[str, dict[str, Any]]:
    devices: dict[str, dict[str, Any]] = {}
    for row in rows:
        device = devices.setdefault(
            row["device_id"], {"device_id": row["device_id"], "params": {}}
        )
        device["params"][row["param_name"]] = {
            "value": row["value"],
            "commit": int(row["seq"]),
        }
    return devices
