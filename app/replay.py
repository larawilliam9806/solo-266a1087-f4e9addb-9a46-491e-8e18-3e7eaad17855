"""副本回放线程：每轮先做历史接续核对，通过后才按序回放，每轮最多 max_catchup 笔。

主库从旧备份恢复后可能用同一提交号记下另一笔标定，因此每轮回放前都要核对
两边「截至副本进度」的整段提交历史（以每笔的设备编号、参数名、数值为准，
用 SHA-256 内容链摘要表示，O(1) 比较，不重传已回放日志）：

- 核对通过：自动接着追主库给的同快照批次；
- 历史分叉（history_diverged）：两边同一进度的链摘要不一致，停住回放，
  副本的参数与进度原样保留；
- 主库尚未追到副本进度（primary_behind）：主库最大提交号小于副本水位，
  不回放，等主库恢复后下轮自动续上；
- 核对失败（check_failed）：主库不可达、应答异常等，保留现场，下轮重试。

回放线程拥有私有事件循环跑异步 HTTP 客户端；SQLite 写入在线程内同步完成，
参数与回放进度同事务落库，不阻塞服务事件循环。run_once 也可在测试协程里
直接调用——它把 HTTP 协程提交到回放线程的私有循环执行。
"""

from __future__ import annotations

import asyncio
import logging
import threading
from typing import Any

from .client import PrimaryClient
from .config import Settings
from . import db

logger = logging.getLogger("replay")


class ReplayWorker:
    def __init__(
        self,
        settings: Settings,
        primary_client: PrimaryClient,
    ) -> None:
        self.settings = settings
        self.client = primary_client
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread: threading.Thread | None = None
        # 回放线程私有事件循环；未启动线程时按需惰性创建并在守护线程里运行
        self._loop: asyncio.AbstractEventLoop | None = None
        self._loop_lock = threading.Lock()
        self._loop_thread: threading.Thread | None = None

    # -- 生命周期 ----------------------------------------------------------

    def start(self) -> None:
        if self._thread is not None:
            return
        self._ensure_loop()
        self._thread = threading.Thread(
            target=self.run_forever, name="replay-worker", daemon=True
        )
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None

    def wake(self) -> None:
        """让等待中的轮询立刻再跑一轮（测试 / 加速用）。"""
        self._wake.set()

    def _ensure_loop(self) -> asyncio.AbstractEventLoop:
        with self._loop_lock:
            if self._loop is not None and self._loop.is_running():
                return self._loop
            loop = asyncio.new_event_loop()

            def _run_loop() -> None:
                asyncio.set_event_loop(loop)
                loop.run_forever()

            self._loop_thread = threading.Thread(
                target=_run_loop, name="replay-loop", daemon=True
            )
            self._loop_thread.start()
            self._loop = loop
            return loop

    # -- 主循环 ------------------------------------------------------------

    def run_forever(self) -> None:
        while not self._stop.is_set():
            try:
                applied = self.run_once()
            except Exception:
                logger.exception("回放轮询失败，下轮重试")
                applied = 0
            wait = self.settings.replay_lag if applied else self.settings.poll_interval
            if wait > 0:
                self._wake.wait(timeout=wait)
                self._wake.clear()

    def run_once(self) -> int:
        """执行一轮：同快照核对 + 回放，返回本轮实际回放的提交数。

        任何核对未通过的情况都不会写副本库（参数与进度原样保留），
        结论持久化到 replay_verdict 供 /progress 观测。
        """
        loop = self._ensure_loop()
        with db.session(self.settings.db_path) as conn:
            last_seq = db.replica_last_seq(conn)
            local_digest = db.replica_history_digest(conn, last_seq)

        try:
            batch = self.client.fetch_replay_batch_sync(
                loop, last_seq, self.settings.max_catchup
            )
        except Exception as exc:  # 主库不可达 / HTTP 错误：核对失败，下轮重试
            self._record(db.VERDICT_CHECK_FAILED, last_seq, f"主库核对请求失败: {exc}")
            logger.warning("回放核对失败（主库不可达），保留副本进度 %s: %s", last_seq, exc)
            return 0

        try:
            self._validate_envelope(batch, last_seq)
        except ValueError as exc:
            self._record(db.VERDICT_CHECK_FAILED, last_seq, str(exc))
            logger.warning("回放核对失败（应答异常），保留副本进度 %s: %s", last_seq, exc)
            return 0

        primary_latest = int(batch["latest_commit"])
        if primary_latest < last_seq:
            # 主库从旧备份恢复，尚未追回到副本进度：不能回放，等主库追上来。
            # 注意必须先于摘要判空：落后场景下主库本来就没有截至 last_seq 的摘要。
            detail = (
                f"主库最大提交号 {primary_latest} 落后于副本进度 {last_seq}，"
                "等待主库恢复后自动续上"
            )
            self._record("primary_behind", last_seq, detail)
            logger.warning("主库尚未追到副本进度（%s < %s），本轮不回放", primary_latest, last_seq)
            return 0

        primary_digest = str(batch["history_digest"])
        if not primary_digest:
            detail = (
                f"主库最大提交号已到 {primary_latest}，但缺少截至提交 {last_seq} "
                "的历史链摘要，无法确认两边历史一致"
            )
            self._record(db.VERDICT_CHECK_FAILED, last_seq, detail)
            logger.warning("回放核对失败：%s", detail)
            return 0

        if primary_digest != local_digest:
            # 即使最后一笔与当前参数相同，较早改动有出入也会让链摘要不同
            detail = (
                f"截至提交 {last_seq} 的历史链与主库不一致："
                f"副本 {local_digest[:12]}… / 主库 {primary_digest[:12]}…"
            )
            self._record(db.VERDICT_DIVERGED, last_seq, detail)
            logger.error("历史分叉，停住回放并保留副本参数与进度 %s", last_seq)
            return 0

        # 核对通过：同快照批次按序回放；结论恢复为 ok 后自动接着追
        commits = batch["commits"]
        applied = 0
        try:
            for commit in commits:
                if self._stop.is_set():
                    break
                with db.session(self.settings.db_path) as conn:
                    db.apply_commit(conn, commit)
                applied += 1
                logger.info("副本已回放提交 %s", commit["seq"])
        except Exception as exc:  # 单事务失败不会留下半截写入，记为核对失败并下轮重试
            self._record(
                db.VERDICT_CHECK_FAILED,
                last_seq + applied,
                f"回放落库失败，已保留事务前状态: {exc}",
            )
            logger.exception("回放落库失败，副本参数与进度保持不变")
            return applied

        self._record(db.VERDICT_OK, last_seq + applied, None)
        return applied

    # -- 内部辅助 ----------------------------------------------------------

    @staticmethod
    def _validate_envelope(batch: Any, expected_after: int) -> None:
        if not isinstance(batch, dict):
            raise ValueError(f"主库应答不是对象: {type(batch).__name__}")
        for key in ("after", "latest_commit", "history_digest", "commits"):
            if key not in batch:
                raise ValueError(f"主库应答缺少字段 {key!r}")
        if int(batch["after"]) != expected_after:
            raise ValueError(
                f"主库应答 after={batch['after']} 与副本进度 {expected_after} 不一致"
            )
        if not isinstance(batch["commits"], list):
            raise ValueError("主库应答 commits 不是数组")
        if not isinstance(batch["history_digest"], str):
            raise ValueError("主库应答 history_digest 不是字符串")

    def _record(self, status: str, at_seq: int, detail: str | None) -> None:
        db.record_verdict_path(self.settings.db_path, status, at_seq, detail)
