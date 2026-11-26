"""回放接续校验：历史分叉、主库落后、核对失败、同快照、不重传。

场景背景：主库从旧备份恢复后，可能用同一个提交号记下另一笔标定。
副本每轮回放前都要核对两边截至副本进度的整段提交历史（以每笔的设备编号、
参数名、参数值为准的 SHA-256 内容链），核对不通过时保留副本参数与进度。
"""

import asyncio
import json
import sqlite3

import httpx
import pytest

from app import db
from app.config import Settings
from app.main import create_app

from tests.helpers import commit

pytestmark = pytest.mark.asyncio


# ---------------------------------------------------------------------------
# 测试辅助：直接重写主库文件，模拟「从旧备份恢复后用同一提交号记另一笔标定」
# ---------------------------------------------------------------------------

def _restore_primary_with(db_path: str, commits: list[list[dict]]) -> None:
    """清空主库并按给定改动重建提交（提交号从 1 重新编号），同步重建链摘要。

    commits: 每个元素是一笔提交（DeviceChange 形态的 dict 列表）。
    """
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("DELETE FROM change_log")
        conn.execute("DELETE FROM commit_log")
        conn.execute("DELETE FROM param_current")
        conn.execute("DELETE FROM history_digest")
        conn.execute(
            "INSERT INTO history_digest(seq, digest) VALUES (0, ?)",
            (db.genesis_digest(),),
        )
        prev_digest = db.genesis_digest()
        for seq, changes in enumerate(commits, start=1):
            for ordinal, change in enumerate(changes):
                conn.execute(
                    "INSERT INTO change_log(seq, device_id, params, seq_ord) "
                    "VALUES (?, ?, ?, ?)",
                    (
                        seq,
                        change["device_id"],
                        json.dumps(change["params"], ensure_ascii=False),
                        ordinal,
                    ),
                )
                for name, value in change["params"].items():
                    conn.execute(
                        "INSERT INTO param_current(device_id, param_name, value, seq) "
                        "VALUES (?, ?, ?, ?) "
                        "ON CONFLICT(device_id, param_name) DO UPDATE SET "
                        "value=excluded.value, seq=excluded.seq",
                        (change["device_id"], name, float(value), seq),
                    )
            conn.execute(
                "INSERT INTO commit_log(seq, change_cnt) VALUES (?, ?)",
                (seq, len(changes)),
            )
            prev_digest = db.compute_commit_digest(prev_digest, seq, changes)
            conn.execute(
                "INSERT INTO history_digest(seq, digest) VALUES (?, ?)",
                (seq, prev_digest),
            )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


async def _progress(env) -> dict:
    return (await env["replica"].get("/progress")).json()


def _swap_transport(worker, transport) -> None:
    """替换 transport 并清掉回放线程私有循环上缓存的 httpx 客户端。"""
    worker.client._transport = transport
    loop = worker._ensure_loop()
    future = asyncio.run_coroutine_threadsafe(
        worker.client.reset_clients(), loop
    )
    future.result(timeout=5)


def _replica_params(db_path: str, device_id: str, param: str):
    with db.session(db_path) as conn:
        row = conn.execute(
            "SELECT value, seq FROM param_current "
            "WHERE device_id = ? AND param_name = ?",
            (device_id, param),
        ).fetchone()
        return None if row is None else (row["value"], row["seq"])


# ---------------------------------------------------------------------------
# 1. 正常路径：核对通过后自动接着追，progress 为 ok
# ---------------------------------------------------------------------------

async def test_verification_ok_then_auto_catchup(env):
    c1 = await commit(env["primary"], [{"device_id": "D1", "params": {"offset": 1.0}}])
    c2 = await commit(env["primary"], [{"device_id": "D1", "params": {"offset": 2.0}}])

    assert env["worker"].run_once() == 2
    body = await _progress(env)
    assert body["verification_status"] == "ok"
    assert body["replayed_commit"] == c2
    assert body["lag"] == 0

    # 主库再写，下一轮无需人工干预自动续上
    c3 = await commit(env["primary"], [{"device_id": "D2", "params": {"gain": 3.0}}])
    assert env["worker"].run_once() == 1
    body = await _progress(env)
    assert body["verification_status"] == "ok"
    assert body["replayed_commit"] == c3


# ---------------------------------------------------------------------------
# 2. 历史分叉：较早的改动有出入必须停住，即使最后一笔与当前参数相同
# ---------------------------------------------------------------------------

async def test_history_divergence_stops_replay_and_keeps_replica_state(env):
    # 副本回放三笔，其中 c2 是较早的改动
    await commit(env["primary"], [{"device_id": "D1", "params": {"offset": 1.0}}])
    await commit(env["primary"], [{"device_id": "D1", "params": {"offset": 2.0}}])
    c3 = await commit(env["primary"], [{"device_id": "D1", "params": {"offset": 3.0}}])
    env["worker"].run_once()
    env["worker"].run_once()
    assert _replica_params(env["replica_app"].state.settings.db_path, "D1", "offset") == (3.0, c3)

    # 主库从旧备份恢复：c2 改成另一笔标定，但 c3 与当前参数保持相同
    _restore_primary_with(
        _primary_db(env),
        [
            [{"device_id": "D1", "params": {"offset": 1.0}}],
            [{"device_id": "D1", "params": {"offset": 20.0}}],  # 同一提交号 2，内容不同
            [{"device_id": "D1", "params": {"offset": 3.0}}],
        ],
    )

    applied = env["worker"].run_once()
    assert applied == 0  # 停住回放

    body = await _progress(env)
    assert body["verification_status"] == "history_diverged"
    assert body["verification_at_seq"] == c3
    assert body["replayed_commit"] == c3
    # 副本的参数与进度原样保留
    assert _replica_params(env["replica_app"].state.settings.db_path, "D1", "offset") == (3.0, c3)

    # 再轮询多少次都不会动
    assert env["worker"].run_once() == 0
    assert _replica_params(env["replica_app"].state.settings.db_path, "D1", "offset") == (3.0, c3)
    body = await _progress(env)
    assert body["verification_status"] == "history_diverged"


async def test_divergence_even_when_new_commit_has_same_values(env):
    # 分叉点之后主库继续写新提交，且新值与副本当前值相同，仍必须停住
    await commit(env["primary"], [{"device_id": "D1", "params": {"offset": 1.0}}])
    await commit(env["primary"], [{"device_id": "D1", "params": {"offset": 2.0}}])
    env["worker"].run_once()

    _restore_primary_with(
        _primary_db(env),
        [
            [{"device_id": "D1", "params": {"offset": 1.0}}],
            [{"device_id": "D1", "params": {"offset": 99.0}}],  # seq=2 内容对不上
        ],
    )
    # 主库再追加 seq=3，数值恰好与副本当前参数语义无关（副本停在 seq=2）
    c3 = await commit(env["primary"], [{"device_id": "D9", "params": {"x": 0.0}}])
    assert c3 == 3

    assert env["worker"].run_once() == 0
    body = await _progress(env)
    assert body["verification_status"] == "history_diverged"
    assert _replica_params(env["replica_app"].state.settings.db_path, "D1", "offset") == (2.0, 2)


# ---------------------------------------------------------------------------
# 3. 主库从更旧的备份恢复（尚未追到副本进度）：primary_behind，恢复后自动续
# ---------------------------------------------------------------------------

async def test_primary_behind_then_auto_resumes_after_catchup(env):
    for i in range(1, 5):
        await commit(env["primary"], [
            {"device_id": f"D{i}", "params": {"offset": float(i)}}
        ])
    env["worker"].run_once()
    env["worker"].run_once()
    replica_db = env["replica_app"].state.settings.db_path
    with db.session(replica_db) as conn:
        assert db.replica_last_seq(conn) == 4

    # 主库恢复到只有 2 笔的旧备份（最大提交号 2 < 副本进度 4）
    _restore_primary_with(
        _primary_db(env),
        [
            [{"device_id": "D1", "params": {"offset": 1.0}}],
            [{"device_id": "D2", "params": {"offset": 2.0}}],
        ],
    )

    assert env["worker"].run_once() == 0
    body = await _progress(env)
    assert body["verification_status"] == "primary_behind"
    assert body["latest_commit"] == 2
    assert body["replayed_commit"] == 4
    # 副本参数与进度保留
    assert _replica_params(replica_db, "D4", "offset") == (4.0, 4)

    # 主库重新写入把提交号追回到 4（前 4 笔历史与副本一致，链摘要应相同）
    await commit(env["primary"], [{"device_id": "D3", "params": {"offset": 3.0}}])
    await commit(env["primary"], [{"device_id": "D4", "params": {"offset": 4.0}}])
    assert env["worker"].run_once() == 0  # 追平但无新提交
    body = await _progress(env)
    assert body["verification_status"] == "ok"
    assert body["replayed_commit"] == 4

    # 主库继续写，副本自动接着追
    c5 = await commit(env["primary"], [{"device_id": "D5", "params": {"offset": 5.0}}])
    assert env["worker"].run_once() == 1
    body = await _progress(env)
    assert body["verification_status"] == "ok"
    assert body["replayed_commit"] == c5
    assert _replica_params(replica_db, "D5", "offset") == (5.0, c5)


# ---------------------------------------------------------------------------
# 4. 核对失败：主库不可达时 check_failed，保留现场，恢复后自动继续
# ---------------------------------------------------------------------------

async def test_check_failed_on_unreachable_primary_then_recovers(env):
    c1 = await commit(env["primary"], [{"device_id": "D1", "params": {"offset": 1.0}}])
    env["worker"].run_once()

    class _BrokenTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            raise httpx.ConnectError("simulated primary outage")

    worker = env["worker"]
    original = worker.client._transport
    _swap_transport(worker, _BrokenTransport())
    try:
        assert worker.run_once() == 0
        body = await _progress(env)
        assert body["verification_status"] == "check_failed"
        assert body["replayed_commit"] == c1
        assert _replica_params(env["replica_app"].state.settings.db_path, "D1", "offset") == (1.0, c1)
    finally:
        _swap_transport(worker, original)

    # 主库恢复且有新提交，下一轮自动核对通过并续上
    c2 = await commit(env["primary"], [{"device_id": "D1", "params": {"offset": 2.0}}])
    assert worker.run_once() == 1
    body = await _progress(env)
    assert body["verification_status"] == "ok"
    assert body["replayed_commit"] == c2


# ---------------------------------------------------------------------------
# 5. 正常轮询不从头扫描 / 不重传已回放整段日志：请求只带增量 after，
#    应答只含 after 之后的提交，历史核对只传一个链摘要
# ---------------------------------------------------------------------------

async def test_polling_is_incremental_no_full_log_retransfer(env):
    for i in range(5):
        await commit(env["primary"], [
            {"device_id": f"D{i}", "params": {"offset": float(i)}}
        ])

    seen_requests: list[dict] = []
    seen_responses: list[dict] = []
    inner = httpx.ASGITransport(app=env["primary_app"])

    class _RecordingTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            seen_requests.append({
                "path": request.url.raw_path.decode(),
                "after": int(request.url.params["after"]),
            })
            resp = await inner.handle_async_request(request)
            # 流式读出来缓存，便于断言内容
            body = await resp.aread()
            seen_responses.append(json.loads(body))
            return httpx.Response(
                status_code=resp.status_code,
                headers=resp.headers,
                content=body,
                request=request,
            )

    recording = _RecordingTransport()
    settings = Settings(
        role="replica",
        db_path=env["replica_app"].state.settings.db_path,
        primary_url="http://primary-test",
        max_catchup=2,
        poll_interval=0.05,
        replay_auto_start=False,
    )
    app = create_app(settings, primary_transport=recording)
    worker = app.state.worker
    try:
        worker.run_once()  # 0,1 -> 2
        worker.run_once()  # 2,3 -> 4
        worker.run_once()  # 4   -> 5
        worker.run_once()  # 空闲轮询

        assert [r["path"] for r in seen_requests] == [
            "/internal/replay-batch?after=0&limit=2",
            "/internal/replay-batch?after=2&limit=2",
            "/internal/replay-batch?after=4&limit=2",
            "/internal/replay-batch?after=5&limit=2",
        ]
        # after 单调递增，从不回到 0 重扫
        afters = [r["after"] for r in seen_requests]
        assert afters == sorted(afters) and afters[0] == 0 and afters[-1] == 5

        for req, resp in zip(seen_requests, seen_responses):
            # 每轮只传一个固定大小的链摘要，不含已回放整段历史
            assert isinstance(resp["history_digest"], str)
            assert len(resp["history_digest"]) == 64
            seqs = [c["seq"] for c in resp["commits"]]
            assert all(s > req["after"] for s in seqs)
            assert len(seqs) <= 2
        # 已回放的提交号不会在后续轮询里再次出现
        assert all(c["seq"] > 4 for c in seen_responses[2]["commits"])
        assert seen_responses[3]["commits"] == []
    finally:
        await app.state.primary_client.aclose()


# ---------------------------------------------------------------------------
# 6. 旧库迁移：升级前已存在的提交，启动时一次性回填链摘要且核对一致
# ---------------------------------------------------------------------------

async def test_legacy_primary_db_gets_one_time_digest_backfill(tmp_path):
    db_path = str(tmp_path / "legacy-primary.db")
    # 用最小旧结构建库（没有 history_digest / replay_verdict 表）
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE commit_log (seq INTEGER PRIMARY KEY, created_at TEXT NOT NULL DEFAULT '', change_cnt INTEGER NOT NULL);
        CREATE TABLE change_log (id INTEGER PRIMARY KEY AUTOINCREMENT, seq INTEGER NOT NULL, device_id TEXT NOT NULL, params TEXT NOT NULL, seq_ord INTEGER NOT NULL);
        CREATE TABLE param_current (device_id TEXT NOT NULL, param_name TEXT NOT NULL, value REAL NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY (device_id, param_name));
        CREATE TABLE replay_progress (id INTEGER PRIMARY KEY CHECK (id = 1), last_seq INTEGER NOT NULL, updated_at TEXT NOT NULL DEFAULT '');
        """
    )
    conn.execute("INSERT INTO replay_progress(id, last_seq) VALUES (1, 0)")
    for seq, value in enumerate((1.0, 2.0, 3.0), start=1):
        conn.execute("INSERT INTO commit_log(seq, change_cnt) VALUES (?, 1)", (seq,))
        conn.execute(
            "INSERT INTO change_log(seq, device_id, params, seq_ord) VALUES (?, 'D1', ?, 0)",
            (seq, json.dumps({"offset": value})),
        )
        conn.execute(
            "INSERT INTO param_current(device_id, param_name, value, seq) "
            "VALUES ('D1', 'offset', ?, ?) "
            "ON CONFLICT(device_id, param_name) DO UPDATE SET value=excluded.value, seq=excluded.seq",
            (value, seq),
        )
    conn.commit()
    conn.close()

    app = create_app(Settings(role="primary", db_path=db_path, replay_auto_start=False))
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://p") as client:
        resp = await client.get("/internal/replay-batch", params={"after": 3, "limit": 5})
        body = resp.json()
        assert body["latest_commit"] == 3
        assert body["commits"] == []

    # 回填出的摘要与逐笔重算一致
    with db.session(db_path) as conn:
        digest = db.replica_history_digest(conn, 3)
        rows = conn.execute("SELECT seq FROM history_digest ORDER BY seq").fetchall()
        assert [r["seq"] for r in rows] == [0, 1, 2, 3]
    expected = db.genesis_digest()
    for seq, value in enumerate((1.0, 2.0, 3.0), start=1):
        expected = db.compute_commit_digest(
            expected, seq, [{"device_id": "D1", "params": {"offset": value}}]
        )
    assert digest == expected


# ---------------------------------------------------------------------------
# 7. 核对依据与待回放批次取自同一读快照：查询中途主库写入不影响应答
# ---------------------------------------------------------------------------

async def test_replay_batch_reads_basis_and_commits_from_one_snapshot(env, monkeypatch):
    for i in range(2):
        await commit(env["primary"], [
            {"device_id": f"D{i}", "params": {"offset": float(i)}}
        ])
    primary_db = _primary_db(env)

    real_read = db._read_commits_after
    state = {"fired": False}

    def spy_read(conn, last_seq, limit):
        # 在同事务读完链摘要、即将读提交批次时，从另一个连接写入新提交
        if not state["fired"]:
            state["fired"] = True
            db.create_commit_path(
                primary_db, [{"device_id": "D-NEW", "params": {"offset": 9.9}}]
            )
        return real_read(conn, last_seq, limit)

    monkeypatch.setattr(db, "_read_commits_after", spy_read)

    resp = await env["primary"].get(
        "/internal/replay-batch", params={"after": 0, "limit": 100}
    )
    body = resp.json()
    # 应答整体来自写入前的快照：看不到中途的新提交
    assert body["latest_commit"] == 2
    assert [c["seq"] for c in body["commits"]] == [1, 2]
    seen_devices = {
        ch["device_id"] for commit in body["commits"] for ch in commit["changes"]
    }
    assert "D-NEW" not in seen_devices
    assert body["history_digest"] == db.genesis_digest()

    # 下一轮（新快照）即可看到新提交
    resp = await env["primary"].get(
        "/internal/replay-batch", params={"after": 0, "limit": 100}
    )
    body = resp.json()
    assert body["latest_commit"] == 3
    assert [c["seq"] for c in body["commits"]] == [1, 2, 3]


# ---------------------------------------------------------------------------
# 8. 副本旧库同样一次性回填，并与主库链摘要逐字一致（跨库可比对）
# ---------------------------------------------------------------------------

async def test_replica_legacy_db_backfill_matches_primary_digest(env, tmp_path):
    await commit(env["primary"], [{"device_id": "D1", "params": {"offset": 1.0}}])
    await commit(env["primary"], [
        {"device_id": "D1", "params": {"offset": 2.0}},
        {"device_id": "D2", "params": {"gain": 7.5}},
    ])

    # 手工把主库的日志/参数/进度拷到一个「旧结构」副本库，模拟升级前的副本文件
    replica_db = str(tmp_path / "legacy-replica.db")
    conn = sqlite3.connect(replica_db)
    conn.executescript(
        """
        CREATE TABLE commit_log (seq INTEGER PRIMARY KEY, created_at TEXT NOT NULL DEFAULT '', change_cnt INTEGER NOT NULL);
        CREATE TABLE change_log (id INTEGER PRIMARY KEY AUTOINCREMENT, seq INTEGER NOT NULL, device_id TEXT NOT NULL, params TEXT NOT NULL, seq_ord INTEGER NOT NULL);
        CREATE TABLE param_current (device_id TEXT NOT NULL, param_name TEXT NOT NULL, value REAL NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY (device_id, param_name));
        CREATE TABLE replay_progress (id INTEGER PRIMARY KEY CHECK (id = 1), last_seq INTEGER NOT NULL, updated_at TEXT NOT NULL DEFAULT '');
        """
    )
    src = sqlite3.connect(_primary_db(env))
    for table in ("commit_log", "change_log", "param_current"):
        rows = src.execute(f"SELECT * FROM {table}").fetchall()
        placeholders = ",".join("?" for _ in rows[0]) if rows else ""
        conn.executemany(
            f"INSERT INTO {table} VALUES ({placeholders})", rows
        )
    conn.execute("INSERT INTO replay_progress(id, last_seq) VALUES (1, 2)")
    conn.commit()
    src.close()
    conn.close()

    settings = Settings(
        role="replica",
        db_path=replica_db,
        primary_url="http://primary-test",
        max_catchup=2,
        replay_auto_start=False,
    )
    app = create_app(settings, primary_transport=httpx.ASGITransport(app=env["primary_app"]))
    try:
        with db.session(replica_db) as conn:
            local_digest = db.replica_history_digest(conn, 2)
        resp = await env["primary"].get(
            "/internal/replay-batch", params={"after": 2, "limit": 5}
        )
        assert resp.json()["history_digest"] == local_digest

        # 回填后核对通过，空批次轮询结论为 ok
        assert app.state.worker.run_once() == 0
        verdict = db.read_verdict_path(replica_db)
        assert verdict["status"] == "ok"
    finally:
        await app.state.primary_client.aclose()


# ---------------------------------------------------------------------------
# 9. 三种非 ok 状态在 /progress 上可区分
# ---------------------------------------------------------------------------

async def test_progress_distinguishes_all_verdict_states(env):
    # 先写一笔并回放，让副本水位到 1
    await commit(env["primary"], [{"device_id": "D1", "params": {"offset": 1.0}}])
    env["worker"].run_once()

    # 初始 ok
    body = await _progress(env)
    assert body["verification_status"] == "ok"
    assert body["replayed_commit"] == 1

    # check_failed
    worker = env["worker"]

    class _BrokenTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            raise httpx.ConnectError("boom")

    original = worker.client._transport
    _swap_transport(worker, _BrokenTransport())
    try:
        worker.run_once()
    finally:
        _swap_transport(worker, original)
    body = await _progress(env)
    assert body["verification_status"] == "check_failed"
    assert "boom" in (body["verification_detail"] or "")

    # primary_behind：主库恢复成空库，latest=0 < 副本进度 1（先于摘要判空判定）
    _restore_primary_with(_primary_db(env), [])
    worker.run_once()
    body = await _progress(env)
    assert body["verification_status"] == "primary_behind"
    assert body["latest_commit"] == 0
    assert body["replayed_commit"] == 1

    # history_diverged
    _restore_primary_with(
        _primary_db(env),
        [[{"device_id": "D1", "params": {"offset": 42.0}}]],  # seq=1 内容不同且追平
    )
    worker.run_once()
    body = await _progress(env)
    assert body["verification_status"] == "history_diverged"
    assert body["verification_status"] != "check_failed"
    assert body["verification_status"] != "primary_behind"


def _primary_db(env) -> str:
    return env["primary_app"].state.settings.db_path
