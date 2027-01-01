"""相机连接与同步服务：supervisor 状态机、心跳、事件驱动的同步 worker、WebSocket 广播。

对上层（main.py）暴露 CameraService，契约见项目接口文档与 README。
"""
from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import os
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from ptpip import (
    PTP_EC_OBJECT_ADDED,
    ObjectInfo,
    PtpConnectionError,
    PtpDataError,
    PtpError,
    PtpIpClient,
    PtpTimeoutError,
    is_image_info,
    normalize_ptp_time,
)
from storage import (
    ConfigStore,
    HistoryStore,
    cleanup_stale_part_files,
    sanitize_filename,
    unique_destination,
    utc_now_iso,
)

logger = logging.getLogger("km170.service")

# 重连退避：首次失败后等 2s，之后 5s，上限 5s
BACKOFF_FIRST = 2.0
BACKOFF_MAX = 5.0
# 心跳间隔默认值与允许范围（秒）
HEARTBEAT_DEFAULT = 12.0
HEARTBEAT_MIN = 10.0
HEARTBEAT_MAX = 15.0
# 日志保留条数
LOG_LIMIT = 100
# 单客户端发送超时（秒）与待发队列上限：卡死/严重滞后的连接只移除自身，不阻塞其他客户端
WS_SEND_TIMEOUT = 3.0
WS_CLIENT_QUEUE_MAX = 512

# 消息类型（广播 / 客户端事件）
MSG_SNAPSHOT = "snapshot"
MSG_STATUS = "status"
MSG_PROGRESS = "progress"
MSG_PHOTO_ADDED = "photo_added"


def _clamp_heartbeat(value: float) -> float:
    """把心跳间隔限制在 [10.0, 15.0] 秒。"""
    try:
        v = float(value)
    except (TypeError, ValueError):
        return HEARTBEAT_DEFAULT
    if v != v:  # NaN
        return HEARTBEAT_DEFAULT
    return max(HEARTBEAT_MIN, min(HEARTBEAT_MAX, v))


def _resolve_heartbeat_interval(arg: float | None) -> float:
    """心跳间隔 = 参数或环境变量 KM170_HEARTBEAT_INTERVAL 或默认 12s，再 clamp。"""
    if arg is not None:
        return _clamp_heartbeat(arg)
    raw = os.environ.get("KM170_HEARTBEAT_INTERVAL")
    if raw is None or not str(raw).strip():
        return HEARTBEAT_DEFAULT
    try:
        return _clamp_heartbeat(float(raw))
    except (TypeError, ValueError):
        return HEARTBEAT_DEFAULT


def _local_now_iso() -> str:
    """当前本地时间，格式 YYYY-MM-DDTHH:MM:SS（拍摄时间兜底）。"""
    return datetime.now().replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%S")


@dataclass
class _Session:
    """一次相机连接的会话状态：客户端、断线信号、live 队列与唤醒事件。"""

    client: PtpIpClient
    stop_event: asyncio.Event = field(default_factory=asyncio.Event)
    stop_reason: str = ""
    live_queue: deque[int] = field(default_factory=deque)
    live_seen: set[int] = field(default_factory=set)
    # 每次入队 live 事件时递增；worker 通过比较 last_wake 判断是否有新事件
    wake: asyncio.Event = field(default_factory=asyncio.Event)
    # 历史阶段进度（用于 live 插队结束后恢复显示）
    hist_total: int = 0
    hist_done: int = 0
    hist_phase_active: bool = False
    hist_finished: bool = False

    def request_stop(self, reason: str) -> None:
        """记录首个断线原因并置位 stop_event（可同步调用，多次调用安全）。"""
        if not self.stop_event.is_set():
            self.stop_reason = reason
            self.stop_event.set()
        # 同时唤醒在 wait_for_work 中等待的 worker，使其尽快退出
        self.wake.set()

    def pending_live(self) -> int:
        return len(self.live_queue)

    def enqueue_live(self, handle: int) -> bool:
        """加入 live 队列；重复 handle 返回 False。"""
        if handle in self.live_seen:
            return False
        self.live_seen.add(handle)
        self.live_queue.append(handle)
        self.wake.set()
        return True


@dataclass
class _ClientConn:
    """单个 WebSocket 客户端的发送状态：独立队列 + 独立 sender 任务。"""

    ws: Any
    queue: asyncio.Queue[dict[str, Any]]
    task: asyncio.Task[None] | None = None


class CameraService:
    """相机连接与同步服务（单例，由 main.py 持有）。"""

    def __init__(
        self,
        config_store: ConfigStore,
        history: HistoryStore,
        heartbeat_interval: float | None = None,
    ) -> None:
        self.config_store = config_store
        self.history = history
        self.heartbeat_interval = _resolve_heartbeat_interval(heartbeat_interval)

        # ---- 运行状态（对外快照，每次 get_* 返回副本）----
        self._state: str = "disconnected"          # disconnected|connecting|connected|reconnecting
        self._camera_name: str | None = None
        self._connected_at: str | None = None
        self._last_heartbeat: str | None = None
        self._last_error: str | None = None
        self._ever_connected: bool = False

        self._progress: dict[str, Any] = self._idle_progress()
        self._logs: deque[dict[str, str]] = deque(maxlen=LOG_LIMIT)

        # ---- 广播 outbox / WS 客户端 ----
        self._outbox: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=2000)
        self._clients: dict[Any, _ClientConn] = {}
        self._outbox_task: asyncio.Task[None] | None = None
        # 已移除客户端的异步关闭任务（短命任务，名称不带 km170- 前缀）
        self._ws_close_tasks: set[asyncio.Task[None]] = set()

        # ---- 后台任务 ----
        # start/stop 全程互斥：避免慢清理或收尾期间并发交错导致遗留任务/跨代拆会话
        self._lifecycle_lock = asyncio.Lock()
        self._started: bool = False
        self._stopping: bool = False
        self._supervisor_task: asyncio.Task[None] | None = None
        self._connect_task: asyncio.Task[None] | None = None
        self._session: _Session | None = None
        self._worker_task: asyncio.Task[None] | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        # restart() 一个“代次”编号：supervisor 每次连接循环/休眠基于此判断是否被打断
        self._generation: int = 0
        self._restart_signal: asyncio.Event = asyncio.Event()
        self._retry_now: bool = False
        self._supervisor_wake: asyncio.Event = asyncio.Event()

        # 当前会话的清理回调（由 supervisor 在会话结束时调用）
        self._backoff: float = BACKOFF_FIRST

    # ------------------------------------------------------------------
    # 状态/进度辅助
    # ------------------------------------------------------------------

    @staticmethod
    def _idle_progress() -> dict[str, Any]:
        return {
            "phase": "idle",
            "label": "",
            "current": 0,
            "total": 0,
            "percent": 0,
            "current_file": None,
            "queued": 0,
        }

    def get_status(self) -> dict:
        """返回 status 副本；camera_ip/camera_port 总是取 config_store 最新配置。"""
        ip, port = self.config_store.camera_target()
        session = self._session
        return {
            "state": self._state,
            "camera_name": self._camera_name,
            "camera_ip": ip,
            "camera_port": port,
            "connected_at": self._connected_at,
            "last_heartbeat": self._last_heartbeat,
            "last_error": self._last_error,
            "pending_live": session.pending_live() if session is not None else 0,
        }

    def get_progress(self) -> dict:
        p = dict(self._progress)
        return p

    def get_logs(self) -> list[dict]:
        return [dict(x) for x in self._logs]

    def get_snapshot(self) -> dict:
        return {
            "status": self.get_status(),
            "progress": self.get_progress(),
            "photos": self.history.list_active_public(),
            "config": self.config_store.public_config(),
            "logs": self.get_logs(),
        }

    def _set_state(self, state: str, *, emit: bool = True) -> None:
        if self._state != state:
            self._state = state
            if emit:
                self.emit(MSG_STATUS, self.get_status())

    def _emit_status(self) -> None:
        self.emit(MSG_STATUS, self.get_status())

    def _set_progress(self, **fields: Any) -> None:
        """更新内部 progress 并广播 progress 事件。"""
        p = dict(self._progress)
        p.update(fields)
        self._progress = p
        self.emit(MSG_PROGRESS, dict(p))

    def _reset_progress(self) -> None:
        """断线/重连时回到 idle（总是广播一次，方便前端复位）。"""
        self._progress = self._idle_progress()
        self.emit(MSG_PROGRESS, dict(self._progress))

    def add_log(self, level: str, message: str) -> None:
        """追加日志（保留最近 100 条）、写 logger、并广播给客户端。"""
        if level not in ("info", "success", "warning", "error"):
            level = "info"
        entry = {"time": utc_now_iso(), "level": level, "message": str(message)}
        self._logs.append(entry)
        log_fn = {
            "info": logger.info,
            "success": logger.info,
            "warning": logger.warning,
            "error": logger.error,
        }[level]
        log_fn("%s", message)
        self.emit("log", dict(entry))

    # ------------------------------------------------------------------
    # 生命周期：start / stop / restart
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """幂等；启动 outbox 广播任务 + supervisor；立即返回，不阻塞等待相机连接。"""
        async with self._lifecycle_lock:
            if self._started:
                return
            self._started = True
            self._stopping = False
            self._drain_outbox()   # 丢弃上次运行残留的未发送广播
            # 清理上次进程崩溃/断电遗留的 .part 半成品（不阻塞启动，失败只记 debug）
            try:
                cleaned = await asyncio.to_thread(cleanup_stale_part_files, self.config_store.backup_root())
                if cleaned:
                    self.add_log("info", f"已清理上次中断遗留的 {cleaned} 个未完成临时文件")
            except Exception:
                logger.debug("清理遗留 .part 临时文件失败", exc_info=True)
            self._outbox_task = asyncio.create_task(self._outbox_loop(), name="km170-outbox")
            self._supervisor_task = asyncio.create_task(self._supervisor(), name="km170-supervisor")

    async def stop(self) -> None:
        """幂等；立即打断退避/连接/会话，取消并等待所有后台任务，关闭 PTP/IP 客户端。"""
        async with self._lifecycle_lock:
            if not self._started and self._supervisor_task is None and self._outbox_task is None:
                self._stopping = False
                return
            self._started = False
            self._stopping = True
            self._generation += 1
            self._supervisor_wake.set()

            ct = self._connect_task
            if ct is not None and not ct.done():
                ct.cancel()
            session = self._session
            if session is not None:
                session.request_stop("服务停止")

            sup, self._supervisor_task = self._supervisor_task, None
            if sup is not None:
                if not sup.done():
                    sup.cancel()
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    await sup

            # supervisor 的 finally 通常已清理完毕；这里再做一次防御性回收
            ct, self._connect_task = self._connect_task, None
            if ct is not None:
                await self._cancel_connect(ct)
            session = self._session
            if session is not None:
                await self._teardown_session(session)
            self._session = None

            outbox, self._outbox_task = self._outbox_task, None
            if outbox is not None:
                if not outbox.done():
                    outbox.cancel()
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    await outbox

            conns = list(self._clients.values())
            self._clients.clear()
            sender_tasks: list[asyncio.Task[None]] = []
            for conn in conns:
                task = conn.task
                if task is not None and not task.done():
                    task.cancel()
                    sender_tasks.append(task)
            for task in sender_tasks:
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    await task
            # 回收被移除客户端的异步关闭任务，避免 stop 返回后仍有挂起任务
            close_tasks = list(self._ws_close_tasks)
            self._ws_close_tasks.clear()
            for task in close_tasks:
                if not task.done():
                    task.cancel()
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    await task
            self._drain_outbox()

            self._worker_task = None
            self._heartbeat_task = None
            self._state = "disconnected"
            self._camera_name = None
            self._connected_at = None
            self._last_heartbeat = None
            self._progress = self._idle_progress()
            self._stopping = False

    async def restart(self, reason: str = "手动重连") -> None:
        """立即重连：打断退避或取消进行中的 connect()/当前会话；不阻塞到新连接完成。"""
        if not self._started or self._stopping:
            return
        self._generation += 1
        self._supervisor_wake.set()
        ct = self._connect_task
        if ct is not None and not ct.done():
            ct.cancel()
        session = self._session
        if session is not None:
            session.request_stop(reason)
        self.add_log("info", f"{reason}，正在重新连接相机…")

    # ------------------------------------------------------------------
    # 广播 outbox / WebSocket 客户端管理
    # ------------------------------------------------------------------

    @staticmethod
    async def _ws_send(ws: Any, msg: dict[str, Any]) -> None:
        send_json = getattr(ws, "send_json", None)
        if send_json is not None:
            await send_json(msg)
            return
        import json

        await ws.send_text(json.dumps(msg, ensure_ascii=False))

    def emit(self, msg_type: str, data: Any) -> None:
        """入广播队列 {"type": msg_type, "data": data}；无客户端时静默丢弃。"""
        if not self._clients:
            return
        item = {"type": msg_type, "data": data}
        try:
            self._outbox.put_nowait(item)
        except asyncio.QueueFull:
            # 队列积压（慢客户端）：丢弃最旧的一条，保证最新状态优先送达
            with contextlib.suppress(asyncio.QueueEmpty):
                self._outbox.get_nowait()
            with contextlib.suppress(asyncio.QueueFull):
                self._outbox.put_nowait(item)

    async def publish_config(self) -> None:
        self.emit("config", self.config_store.public_config())

    async def _outbox_loop(self) -> None:
        """消费全局广播队列并分发到各客户端自己的发送队列。

        每个客户端由独立 sender 任务发送并带超时；慢/卡死客户端只会被移除，不会阻塞其他客户端。
        """
        try:
            while True:
                msg = await self._outbox.get()
                for ws, conn in list(self._clients.items()):
                    if self._clients.get(ws) is not conn:
                        continue
                    try:
                        conn.queue.put_nowait(msg)
                    except asyncio.QueueFull:
                        # 客户端暂时积压：丢弃其最旧一条以保留最新消息，不直接移除连接；
                        # 真正发送卡死的连接仍由 _client_sender 的发送超时移除
                        with contextlib.suppress(asyncio.QueueEmpty):
                            conn.queue.get_nowait()
                        with contextlib.suppress(asyncio.QueueFull):
                            conn.queue.put_nowait(msg)
                if not self._clients:
                    self._drain_outbox()
                # 每轮分发后让出事件循环，使各客户端 sender 有机会排空队列
                await asyncio.sleep(0)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("广播 outbox 任务异常退出")

    def _drop_client(self, websocket: Any, conn: _ClientConn | None = None) -> None:
        """仅当登记仍指向同一连接时移除，取消其发送任务并主动关闭底层连接。"""
        if conn is None:
            conn = self._clients.get(websocket)
        if conn is None or self._clients.get(websocket) is not conn:
            return
        self._clients.pop(websocket, None)
        task = conn.task
        if task is not None and not task.done() and task is not asyncio.current_task():
            task.cancel()
        self._schedule_ws_close(websocket)
        if not self._clients:
            self._drain_outbox()

    @staticmethod
    async def _safe_close_ws(websocket: Any) -> None:
        """best-effort 关闭被移除客户端：兼容同步 close 与假对象，失败静默。"""
        close = getattr(websocket, "close", None)
        if not callable(close):
            return
        with contextlib.suppress(Exception):
            result = close()
            if inspect.isawaitable(result):
                await asyncio.wait_for(result, timeout=1.0)

    def _schedule_ws_close(self, websocket: Any) -> None:
        """把被移除客户端的连接关闭调度为独立短命任务（任务名不带 km170- 前缀）。"""
        if not callable(getattr(websocket, "close", None)):
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            # 无运行中事件循环：直接同步调用，协程对象立即关闭避免 never awaited 警告
            with contextlib.suppress(Exception):
                result = websocket.close()
                if inspect.iscoroutine(result):
                    result.close()
            return
        task = loop.create_task(self._safe_close_ws(websocket), name="ws-close")
        self._ws_close_tasks.add(task)
        task.add_done_callback(self._ws_close_tasks.discard)

    async def _client_sender(self, websocket: Any, conn: _ClientConn) -> None:
        """单个客户端的发送循环：按序发送；单条超过 WS_SEND_TIMEOUT 即断开该客户端。"""
        try:
            while True:
                msg = await conn.queue.get()
                if self._clients.get(websocket) is not conn:
                    return
                try:
                    await asyncio.wait_for(self._ws_send(websocket, msg), timeout=WS_SEND_TIMEOUT)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.debug("WS 广播失败，移除客户端：%r", exc)
                    self._drop_client(websocket, conn)
                    return
        except asyncio.CancelledError:
            raise
        finally:
            if self._clients.get(websocket) is conn:
                self._clients.pop(websocket, None)
                if not self._clients:
                    self._drain_outbox()

    def _drain_outbox(self) -> None:
        while True:
            try:
                self._outbox.get_nowait()
            except asyncio.QueueEmpty:
                break

    async def add_client(self, websocket: Any) -> None:
        """登记客户端并先直接发送 snapshot；成功后由独立 sender 任务按序推送后续广播。"""
        conn = _ClientConn(websocket, asyncio.Queue(maxsize=WS_CLIENT_QUEUE_MAX))
        # 先登记：snapshot 发送期间 emit 的消息会进入 conn.queue，待 sender 启动后按序送达
        self._clients[websocket] = conn
        try:
            snapshot = {"type": MSG_SNAPSHOT, "data": self.get_snapshot()}
            await asyncio.wait_for(self._ws_send(websocket, snapshot), timeout=WS_SEND_TIMEOUT)
        except asyncio.CancelledError:
            self._drop_client(websocket, conn)
            raise
        except Exception as exc:
            logger.debug("发送 snapshot 失败，移除客户端：%r", exc)
            self._drop_client(websocket, conn)
            return
        if self._clients.get(websocket) is conn:
            conn.task = asyncio.create_task(
                self._client_sender(websocket, conn), name="km170-ws-send"
            )

    async def remove_client(self, websocket: Any) -> None:
        self._drop_client(websocket)

    # ------------------------------------------------------------------
    # supervisor：连接 → 会话 → 清理 → 退避
    # ------------------------------------------------------------------

    async def _supervisor(self) -> None:
        backoff = BACKOFF_FIRST
        try:
            while not self._stopping:
                self._supervisor_wake.clear()
                gen = self._generation
                outcome = await self._run_session(gen)
                if self._stopping:
                    break
                if outcome in ("restart", "stopped") or self._generation != gen:
                    backoff = BACKOFF_FIRST
                    continue
                # "failed" 或 "disconnected"：退避等待（可被 restart 立即打断）
                if outcome == "failed":
                    self._set_state("reconnecting" if self._ever_connected else "connecting")
                else:
                    # 连接成功后断线：退避重新从 2s 开始
                    backoff = BACKOFF_FIRST
                delay = backoff
                backoff = BACKOFF_MAX
                interrupted = await self._sleep_or_wake(delay, gen)
                if interrupted:
                    backoff = BACKOFF_FIRST
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("supervisor 异常退出")
            self._last_error = "连接管理任务异常"
            self._set_state("disconnected")
        finally:
            # 退出时兜底清理（正常路径下 _run_session 已自行清理）
            ct, self._connect_task = self._connect_task, None
            if ct is not None:
                await self._cancel_connect(ct)
            session = self._session
            if session is not None:
                await self._teardown_session(session)
            await self._cancel_connect_tasks()

    async def _cancel_connect_tasks(self) -> None:
        for attr in ("_worker_task", "_heartbeat_task"):
            task = getattr(self, attr)
            setattr(self, attr, None)
            if task is not None and not task.done():
                task.cancel()
            if task is not None:
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    await task

    async def _sleep_or_wake(self, delay: float, gen: int) -> bool:
        """退避等待；被 restart 打断返回 True。"""
        if self._generation != gen or self._stopping:
            return True
        self._supervisor_wake.clear()
        if self._generation != gen or self._stopping:
            return True
        try:
            await asyncio.wait_for(self._supervisor_wake.wait(), timeout=delay)
            return True
        except asyncio.TimeoutError:
            return self._generation != gen or self._stopping

    @staticmethod
    async def _cancel_connect(task: asyncio.Task[Any]) -> None:
        if not task.done():
            task.cancel()
        with contextlib.suppress(BaseException):
            await task

    @staticmethod
    async def _close_client(client: PtpIpClient) -> None:
        with contextlib.suppress(Exception, asyncio.CancelledError):
            await asyncio.wait_for(client.close(), timeout=3.0)

    async def _teardown_session(self, session: _Session) -> None:
        """结束会话：取消 worker/心跳任务并关闭 PTP/IP 客户端（幂等）。"""
        if self._session is session:
            self._session = None
        # 先置断线信号，避免 worker/心跳在取消前又启动新的下载
        session.request_stop("会话结束")
        await self._cancel_connect_tasks()
        await self._close_client(session.client)

    def _log_connect_error(self, msg: str) -> None:
        """连接失败日志去重：相同错误只在首次出现时写入用户日志，避免每次重试刷屏。"""
        if msg != getattr(self, "_last_logged_connect_error", None):
            self._last_logged_connect_error = msg
            self.add_log("warning" if self._ever_connected else "error", msg)
        else:
            logger.debug("连接相机失败（重复）：%s", msg)

    def _handle_event(self, session: _Session, event_code: int, params: list[int]) -> None:
        """Event 通道回调：ObjectAdded(0x4002) → 取 params[0] 入 live 队列并唤醒 worker。"""
        if event_code == PTP_EC_OBJECT_ADDED:
            if not params:
                logger.debug("ObjectAdded 事件缺少 handle 参数，已忽略")
                return
            handle = int(params[0]) & 0xFFFFFFFF
            if session.enqueue_live(handle):
                logger.debug("新拍事件：handle=%d，live 队列=%d", handle, session.pending_live())
                if self._session is session:
                    self._emit_status()
        else:
            logger.debug("忽略 PTP 事件 0x%04X params=%s", event_code, params)

    def _handle_disconnect(self, session: _Session, reason: str) -> None:
        """ptpip disconnect_callback：事件通道意外断开 → 会话断开。"""
        session.request_stop(f"事件通道断开：{reason}" if reason else "事件通道断开")

    async def _run_session(self, gen: int) -> str:
        """连接相机并维持一次会话；返回 'failed'|'disconnected'|'restart'|'stopped'。"""
        ip, port = self.config_store.camera_target()
        guid = self.config_store.client_guid_bytes()
        self._connected_at = None
        self._camera_name = None
        self._last_heartbeat = None
        self._reset_progress()
        if self._generation != gen:
            return "restart"
        self._set_state("reconnecting" if self._ever_connected else "connecting")

        session_box: list[_Session] = []

        def _on_event(code: int, params: list[int]) -> None:
            if session_box:
                self._handle_event(session_box[0], code, params)

        def _on_disconnect(reason: str) -> None:
            if session_box:
                self._handle_disconnect(session_box[0], reason)

        client = PtpIpClient(
            ip, port,
            client_guid=guid,
            event_callback=_on_event,
            disconnect_callback=_on_disconnect,
        )
        session = _Session(client=client)
        session_box.append(session)

        connect_task = asyncio.create_task(client.connect(), name="km170-connect")
        self._connect_task = connect_task
        wake_task = asyncio.create_task(self._supervisor_wake.wait(), name="km170-connect-wake")
        connected = False
        try:
            done, _pending = await asyncio.wait(
                {connect_task, wake_task}, return_when=asyncio.FIRST_COMPLETED
            )
            woke = wake_task in done
            if not wake_task.done():
                wake_task.cancel()
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await wake_task

            if not connect_task.done() or woke or self._generation != gen:
                # 被 restart/stop 打断：取消进行中的 connect() 并丢弃该连接
                await self._cancel_connect(connect_task)
                await self._close_client(client)
                return "stopped" if self._stopping else "restart"

            if connect_task.cancelled():
                if self._stopping:
                    return "stopped"
                return "restart"

            exc = connect_task.exception()
            if exc is not None:
                await self._close_client(client)
                if self._stopping:
                    return "stopped"
                if self._generation != gen:
                    return "restart"
                if isinstance(exc, PtpTimeoutError):
                    msg = f"连接相机超时：{exc}"
                elif isinstance(exc, PtpConnectionError):
                    msg = f"连接相机失败：{exc}"
                else:
                    msg = f"连接相机失败：{exc!r}"
                self._last_error = msg
                self._log_connect_error(msg)
                self._set_state("reconnecting" if self._ever_connected else "connecting")
                self._emit_status()
                return "failed"

            # ---- 连接成功：进入会话 ----
            connected = True
            self._connect_task = None
            self._session = session
            self._ever_connected = True
            self._camera_name = client.camera_name or None
            self._connected_at = utc_now_iso()
            self._last_heartbeat = None
            self._last_error = None
            self._last_logged_connect_error = None
            self._set_state("connected")
            self.add_log("success", f"已连接相机 {self._camera_name or ip}（{ip}:{port}）")

            if not session.stop_event.is_set():
                self._worker_task = asyncio.create_task(
                    self._worker_guard(session), name="km170-worker"
                )
                self._heartbeat_task = asyncio.create_task(
                    self._heartbeat_guard(session), name="km170-heartbeat"
                )

            await session.stop_event.wait()
            reason = session.stop_reason or "连接已断开"
            restarting = self._generation != gen
            await self._teardown_session(session)
            if self._stopping:
                return "stopped"
            if restarting:
                return "restart"
            self._camera_name = None
            self._connected_at = None
            self._last_heartbeat = None
            self._last_error = reason
            self.add_log("warning", f"相机连接断开：{reason}")
            self._reset_progress()
            self._set_state("reconnecting")
            return "disconnected"
        finally:
            self._connect_task = None
            if not connected:
                await self._cancel_connect(connect_task)
                await self._close_client(client)
            else:
                await self._teardown_session(session)

    # ------------------------------------------------------------------
    # 心跳协程
    # ------------------------------------------------------------------

    async def _heartbeat_guard(self, session: _Session) -> None:
        """每 heartbeat_interval 调用 get_device_info()；成功更新 last_heartbeat，失败触发断线。"""
        reason = "心跳失败"
        try:
            while not session.stop_event.is_set() and not self._stopping:
                # 等待一个心跳周期；期间会话结束则立即返回
                try:
                    await asyncio.wait_for(session.stop_event.wait(), timeout=self.heartbeat_interval)
                    return
                except asyncio.TimeoutError:
                    pass
                if session.stop_event.is_set() or self._stopping:
                    return
                try:
                    await session.client.get_device_info()
                except asyncio.CancelledError:
                    raise
                except (PtpConnectionError, PtpTimeoutError, PtpError) as exc:
                    reason = f"心跳失败：{exc}"
                    return
                except Exception as exc:  # 防御：未知异常同样按心跳失败处理
                    logger.exception("心跳协程异常")
                    reason = f"心跳失败：{exc}"
                    return
                self._last_heartbeat = utc_now_iso()
                if self._session is session:
                    self._emit_status()
        except asyncio.CancelledError:
            raise
        finally:
            if not session.stop_event.is_set() and not self._stopping:
                session.request_stop(reason)

    # ------------------------------------------------------------------
    # 同步 worker：枚举 → 历史队列 → live 优先下载循环
    # ------------------------------------------------------------------

    async def _worker_guard(self, session: _Session) -> None:
        """worker 顶层：连接异常/未知异常/Session 结束都转为 request_stop。"""
        reason = "同步任务结束"
        try:
            await self._worker(session)
        except asyncio.CancelledError:
            raise
        except (PtpConnectionError, PtpTimeoutError) as exc:
            reason = f"网络异常：{exc}"
            logger.debug("同步 worker 网络异常：%s", exc)
        except Exception as exc:
            logger.exception("同步 worker 异常")
            reason = f"同步异常：{exc}"
        finally:
            if not session.stop_event.is_set() and not self._stopping:
                session.request_stop(reason)

    async def _worker(self, session: _Session) -> None:
        """同步 worker（每个连接一个）：枚举相机照片，历史队列与 live 插队队列统一调度。"""
        client = session.client
        self._set_progress(
            phase="enumerating",
            label="正在读取相机照片列表…",
            current=0,
            total=0,
            percent=None,
            current_file=None,
            queued=session.pending_live(),
        )

        history_queue: deque[tuple[int, ObjectInfo, str]] = deque()
        skipped_synced = 0
        skipped_non_image = 0
        handle_count = 0

        # ---- 1) 枚举：GetStorageIDs → GetObjectHandles → 去重 → 倒序（最新优先）----
        try:
            storage_ids = await client.get_storage_ids()
            handles: list[int] = []
            seen: set[int] = set()
            for sid in storage_ids:
                for h in await client.get_object_handles(sid, 0, 0):
                    h = int(h)
                    if h not in seen:
                        seen.add(h)
                        handles.append(h)
            handle_count = len(handles)
            handles.reverse()   # 句柄升序=从旧到新，倒序后最新优先
            for h in handles:
                if session.stop_event.is_set() or self._stopping:
                    return
                try:
                    info = await client.get_object_info(h)
                except (PtpConnectionError, PtpTimeoutError):
                    raise
                except (PtpError, PtpDataError) as exc:
                    self.add_log("warning", f"读取相机对象信息失败（handle={h}）：{exc}")
                    continue
                if not is_image_info(info):
                    skipped_non_image += 1
                    continue
                pid = self.history.make_id(info.filename, info.size, info.capture_date)
                if self.history.has(pid):
                    skipped_synced += 1
                    continue
                history_queue.append((h, info, pid))
        except (PtpConnectionError, PtpTimeoutError):
            raise
        except PtpError as exc:
            session.request_stop(f"读取相机照片列表失败：{exc}")
            return

        if session.stop_event.is_set() or self._stopping:
            return

        self.add_log(
            "info",
            f"开始同步：相机对象 {handle_count} 个，待备份 {len(history_queue)} 张，"
            f"已备份跳过 {skipped_synced} 张，跳过非照片 {skipped_non_image} 个",
        )

        # ---- 2) 历史阶段开始 ----
        session.hist_total = len(history_queue)
        session.hist_done = 0
        session.hist_finished = False
        session.hist_phase_active = True
        self._publish_history(session, history_queue[0][1].filename if history_queue else None)

        # ---- 3) 下载循环：live 永远优先于 history ----
        while not session.stop_event.is_set() and not self._stopping:
            if session.live_queue:
                handle = session.live_queue.popleft()
                self._emit_status()   # pending_live 减少
                await self._process_live_item(session, handle)
                if not session.live_queue and self._progress.get("phase") == "live":
                    if session.hist_finished:
                        self._publish_live_done(session)
                    else:
                        nxt = history_queue[0][1].filename if history_queue else None
                        self._publish_history(session, nxt)
                continue

            if history_queue:
                handle, info, pid = history_queue.popleft()
                if self.history.has(pid):
                    # 出队时再次检查：可能已被插队的 live 路径下载入库
                    session.hist_done += 1
                    nxt = history_queue[0][1].filename if history_queue else None
                    self._publish_history(session, nxt)
                    continue
                await self._download_and_store(session, handle, info, pid, "history")
                session.hist_done += 1
                nxt = history_queue[0][1].filename if history_queue else None
                self._publish_history(session, nxt)
                continue

            # 两个队列都空：首次到达时广播历史阶段完成，然后等待新拍唤醒
            if not session.hist_finished:
                session.hist_finished = True
                session.hist_phase_active = False
                self._publish_history_done(session)
            await self._wait_for_work(session)

    async def _wait_for_work(self, session: _Session) -> None:
        """队列空时等待新拍事件唤醒（request_stop 也会置位 wake 让 worker 及时退出）。"""
        session.wake.clear()
        if session.live_queue or session.stop_event.is_set() or self._stopping:
            return
        await session.wake.wait()

    async def _process_live_item(self, session: _Session, handle: int) -> None:
        """处理一条 live 新拍：取 Info → 过滤/去重 → 广播 live 进度 → 下载入库。"""
        client = session.client
        try:
            info = await client.get_object_info(handle)
        except (PtpConnectionError, PtpTimeoutError):
            raise
        except (PtpError, PtpDataError) as exc:
            self.add_log("warning", f"读取新拍照片信息失败（handle={handle}）：{exc}")
            return
        if not is_image_info(info):
            logger.debug("新拍对象不是照片，已忽略：%s（handle=%d）", info.filename, handle)
            return
        pid = self.history.make_id(info.filename, info.size, info.capture_date)
        if self.history.has(pid):
            logger.debug("新拍照片已备份，跳过：%s", info.filename)
            return
        self._publish_live(session, info.filename)
        await self._download_and_store(session, handle, info, pid, "live")

    # ------------------------------------------------------------------
    # 单张下载与入库
    # ------------------------------------------------------------------

    @staticmethod
    def _cleanup_part(part_path: Path) -> None:
        try:
            part_path.unlink(missing_ok=True)
        except OSError as exc:
            logger.debug("清理临时文件失败（%s）：%s", part_path, exc)

    @staticmethod
    def _cleanup_original(path: Path) -> None:
        try:
            path.unlink(missing_ok=True)
        except OSError as exc:
            logger.debug("清理孤立原图失败（%s）：%s", path, exc)

    def _cleanup_thumb(self, pid: str) -> None:
        try:
            (self.history.thumbs_dir / f"{pid}.jpg").unlink(missing_ok=True)
        except OSError as exc:
            logger.debug("清理缩略图失败（%s）：%s", pid, exc)

    async def _download_and_store(
        self, session: _Session, handle: int, info: ObjectInfo, pid: str, source: str
    ) -> bool:
        """下载一张照片到 .part → 校验 → 缩略图 → 原子改名 → 写 history → 广播。

        返回 True 成功 / False 单张失败（已记 warning 并清理 .part，继续下一张）。
        连接层异常（PtpConnectionError/PtpTimeoutError）清理 .part 后向上冒泡。
        """
        client = session.client
        # 拍摄时间：capture_date → modification_date → 当前本地时间
        capture_time = (
            normalize_ptp_time(info.capture_date)
            or normalize_ptp_time(info.modification_date)
            or _local_now_iso()
        )
        capture_raw = info.capture_date or ""
        date_dir = capture_time[:10] or datetime.now().strftime("%Y-%m-%d")
        fname = sanitize_filename(info.filename or f"photo_{handle}.jpg")
        try:
            directory = self.config_store.backup_root() / date_dir
            await asyncio.to_thread(directory.mkdir, parents=True, exist_ok=True)
            final_path = await asyncio.to_thread(unique_destination, directory, fname)
        except OSError as exc:
            self.add_log("warning", f"准备备份目录失败，跳过 {fname}：{exc}")
            return False

        part_path = final_path.with_name(final_path.name + ".part")
        written = 0
        # promoted=True 表示 .part 已原子改名为正式文件；此前失败/取消只清理 .part 与缩略图
        promoted = False
        thumb_name: str | None = None
        tw = th = None
        width = int(info.width or 0)
        height = int(info.height or 0)
        try:
            try:
                written = await client.get_object_to_file(handle, part_path)
            except PtpConnectionError:
                raise
            except (PtpError, PtpDataError) as exc:
                self.add_log("warning", f"下载 {fname} 失败：{exc}")
                return False
            except OSError as exc:
                self.add_log("warning", f"下载 {fname} 失败：{exc}")
                return False

            if written <= 0:
                self.add_log("warning", f"下载 {fname} 失败：相机返回空文件")
                return False
            if info.size > 0 and written != int(info.size):
                self.add_log(
                    "warning",
                    f"下载 {fname} 不完整：应为 {info.size} 字节，实际 {written} 字节",
                )
                return False

            # 缩略图在改名前基于 .part（已是完整文件，Pillow 按内容识别）生成，
            # 避免改名后、入库前被取消留下无记录的原图/缩略图
            thumb_name, tw, th = await self.history.generate_thumbnail(part_path, pid)

            try:
                await asyncio.to_thread(os.replace, part_path, final_path)
            except OSError as exc:
                self.add_log("warning", f"保存 {fname} 失败：{exc}")
                return False
            promoted = True
        finally:
            if not promoted:
                # 单张失败 / 连接异常 / CancelledError：不留下半成品 .part、缩略图与孤立原图
                self._cleanup_part(part_path)
                self._cleanup_thumb(pid)
                self._cleanup_original(final_path)

        # ---- 显示宽高（ObjectInfo 宽高为 0 时回填）----
        if width <= 0 and tw:
            width = int(tw)
        if height <= 0 and th:
            height = int(th)

        record: dict[str, Any] = {
            "id": pid,
            "filename": info.filename or fname,
            "capture_time": capture_time,
            "capture_raw": capture_raw,
            "size": int(written),
            "width": width,
            "height": height,
            "backup_path": str(final_path.resolve()),
            "thumb": thumb_name,
            "format_code": int(info.format_code),
            "storage_id": int(info.storage_id),
            "handle": int(handle),
            "source": source,
            "added_at": utc_now_iso(),
            "status": "active",
        }
        try:
            await self.history.add(record)
        except asyncio.CancelledError:
            # 记录未落库（例如在等 history 锁时被取消）→ 清理孤立原图与缩略图；
            # 记录已落库（取消时写入已完成且保留内存记录）→ 保留文件
            if not self.history.has(pid):
                self._cleanup_original(final_path)
                self._cleanup_thumb(pid)
            raise
        except Exception as exc:
            logger.exception("写入同步历史失败")
            self.add_log("error", f"保存 {fname} 的同步记录失败：{exc}")
            # 入库失败不留孤儿文件，避免重连再下载生成 _1 重复备份
            self._cleanup_original(final_path)
            self._cleanup_thumb(pid)
            return False

        source_cn = "历史" if source == "history" else "新拍"
        self.add_log("success", f"已备份 {info.filename or fname}（{source_cn}）")
        self.emit(MSG_PHOTO_ADDED, self.history.public_photo(record))
        return True

    # ------------------------------------------------------------------
    # 进度广播辅助
    # ------------------------------------------------------------------

    def _publish_history(self, session: _Session, current_file: str | None) -> None:
        done = session.hist_done
        total = session.hist_total
        percent = round(done / total * 100, 1) if total > 0 else 0
        self._set_progress(
            phase="history",
            label=f"正在同步历史照片: {done}/{total}",
            current=done,
            total=total,
            percent=percent,
            current_file=current_file,
            queued=session.pending_live(),
        )

    def _publish_live(self, session: _Session, filename: str | None) -> None:
        self._set_progress(
            phase="live",
            label="正在拉取新照片…",
            current=session.hist_done,
            total=session.hist_total,
            percent=None,
            current_file=filename,
            queued=session.pending_live(),
        )

    def _publish_history_done(self, session: _Session) -> None:
        total = session.hist_total
        label = "相机内照片均已备份" if total == 0 else "历史照片同步完成"
        self._set_progress(
            phase="done",
            label=label,
            current=total,
            total=total,
            percent=100,
            current_file=None,
            queued=session.pending_live(),
        )

    def _publish_live_done(self, session: _Session) -> None:
        self._set_progress(
            phase="done",
            label="新照片已同步",
            current=session.hist_done,
            total=session.hist_total,
            percent=100,
            current_file=None,
            queued=session.pending_live(),
        )


__all__ = ["CameraService"]
