"""WebSocket 广播层快速单元测试：假 WS 直连 CameraService + 真实 uvicorn 首条 snapshot。

运行（PowerShell，项目根目录）：
    python -m pip install -r requirements.txt pytest httpx
    python -m pytest tests\\test_websocket.py -q -p no:cacheprovider

覆盖（读 camera_service.py / main.py / tests\\test_e2e.py 后编写）：
  1. 假 WS 对象 add_client 立即收到首条 snapshot（键集合与值类型），且为副本；
  2. snapshot.logs 受 LOG_LIMIT=100 限制并按时间正序；
  3. 多客户端全部收到广播且顺序/载荷一致；emit 的 log/status/config/photo_added/
     photos_removed（及 progress）均为 {"type", "data"} 结构；
  4. 某客户端 send_json 抛异常 → 自动移除该客户端，其他客户端继续收到后续广播；
     snapshot 阶段失败的客户端不残留；add_client 取消时清理登记；无 send 方法的对象静默移除；
  5. 无客户端 emit 不报错、消息被丢弃不重放；remove_client 幂等并清空滞留 outbox；
  6. 慢客户端隔离：独立 sender + 发送超时，挂起/积压的慢客户端不影响其它客户端，
     超时后自动移除该客户端；remove_client 同样只影响被移除的客户端；
  7. 真实 uvicorn（port=0 动态端口）+ websockets（proxy=None）验证 /ws 首条 snapshot、
     config 广播与断开后的客户端清理；结束后停服并清理临时目录。

约定：
  * 不使用 pytest-asyncio：每个用例是同步函数，内部 asyncio.run(asyncio.wait_for(...)) 驱动；
  * service.start() 的 supervisor 会连相机：测试用“黑洞相机”（接受 TCP 但不回应握手）让
    connect() 悬挂在等待 ack，期间 supervisor 不产生 log/status/progress 广播噪声；
  * httpx 回环一律 trust_env=False；websockets.connect 一律 proxy=None（系统代理会劫持回环）；
  * 全部临时数据写在 pytest tmp_path 与系统临时目录，不写项目目录。
"""
from __future__ import annotations

import asyncio
import atexit
import contextlib
import json
import logging
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

import httpx
import uvicorn
import websockets

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# main.py 顶层会执行 app = create_app()：先把数据目录指向临时目录，避免在项目根下产生 data/ 副作用
_TMP_BASE = Path(tempfile.gettempdir())
_IMPORT_TMP = Path(tempfile.mkdtemp(prefix="km170-ws-import-", dir=str(_TMP_BASE)))
os.environ.setdefault("KM170_DATA_DIR", str(_IMPORT_TMP / "data"))
atexit.register(shutil.rmtree, _IMPORT_TMP, True)

from camera_service import CameraService  # noqa: E402
from main import create_app  # noqa: E402
from storage import ConfigStore, HistoryStore, utc_now_iso  # noqa: E402

# 抑制 add_log 的 logger 输出（日志级别不影响广播行为本身）
logging.getLogger("km170.service").setLevel(logging.ERROR)

SNAPSHOT_TOP_KEYS = {"type", "data"}
SNAPSHOT_DATA_KEYS = {"status", "progress", "photos", "config", "logs"}
STATUS_KEYS = {
    "state", "camera_name", "camera_ip", "camera_port",
    "connected_at", "last_heartbeat", "last_error", "pending_live",
}
PROGRESS_KEYS = {"phase", "label", "current", "total", "percent", "current_file", "queued"}
CONFIG_KEYS = {"camera_ip", "camera_port", "backup_dir", "backup_dir_resolved"}
LOG_KEYS = {"time", "level", "message"}
PHOTO_PUBLIC_KEYS = {
    "id", "filename", "capture_time", "size", "width", "height", "backup_path",
    "source", "added_at", "has_thumb", "thumb_url", "preview_url", "download_url",
}


def _is_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


# ---------------------------------------------------------------------------
# 假 WebSocket 对象与通用辅助
# ---------------------------------------------------------------------------


class FakeWS:
    """假 WebSocket：只实现 send_json，收集收到的消息；fail_after=N 表示第 N+1 次发送起抛错。"""

    def __init__(self, name: str = "fake", *, fail_after: int | None = None) -> None:
        self.name = name
        self.fail_after = fail_after
        self.messages: list[dict] = []
        self.attempts = 0
        self.failures = 0

    async def send_json(self, msg: dict) -> None:
        self.attempts += 1
        if self.fail_after is not None and self.attempts > self.fail_after:
            self.failures += 1
            raise ConnectionError(f"{self.name} 已断开")
        self.messages.append(msg)


class TextOnlyWS:
    """只实现 send_text 的假 WS（旧接口形态），验证 _ws_send 的文本回退与中文不转义。"""

    def __init__(self, name: str = "text") -> None:
        self.name = name
        self.texts: list[str] = []

    async def send_text(self, text: str) -> None:
        self.texts.append(text)


class NoSendWS:
    """既没有 send_json 也没有 send_text 的坏对象。"""


class SlowWS:
    """假 WebSocket：第 block_from 次发送（attempt 从 1 起）开始挂起一次，直到 release 置位。

    block_from=0 → snapshot 首次发送即挂起（用于取消/清理测试）；
    block_from=1 → snapshot 正常，第一条广播开始挂起（用于慢客户端隔离测试）。
    """

    def __init__(self, name: str = "slow", *, block_from: int = 1) -> None:
        self.name = name
        self.block_from = block_from
        self.messages: list[dict] = []
        self.attempts = 0
        self.blocked_count = 0
        self.entered_block = asyncio.Event()
        self.release_block = asyncio.Event()
        self._blocked_once = False

    async def send_json(self, msg: dict) -> None:
        self.attempts += 1
        if not self._blocked_once and self.attempts > self.block_from:
            self._blocked_once = True
            self.blocked_count += 1
            self.entered_block.set()
            await self.release_block.wait()
        self.messages.append(msg)


def _make_service(tmp_path: Path, *, camera_port: int | None = None):
    """在 tmp_path 下构造 ConfigStore/HistoryStore/CameraService；给了 camera_port 则预置 127.0.0.1 配置。"""
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    if camera_port is not None:
        cfg = {
            "camera_ip": "127.0.0.1",
            "camera_port": int(camera_port),
            "backup_dir": str(tmp_path / "backup"),
        }
        (data_dir / "config.json").write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")
    config_store = ConfigStore(data_dir)
    history = HistoryStore(config_store)
    return CameraService(config_store, history), config_store, history


@contextlib.asynccontextmanager
async def _silent_camera():
    """黑洞相机：接受 TCP 连接但永不回应 PTP/IP 握手，让 supervisor 的 connect() 挂在等待 ack。

    这样 service.start() 后 supervisor 停在连接中，测试期间不会产生 log/status/progress 广播噪声。
    """
    release = asyncio.Event()

    async def _hold(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await release.wait()
        finally:
            with contextlib.suppress(Exception):
                writer.close()

    server = await asyncio.start_server(_hold, "127.0.0.1", 0)
    port = int(server.sockets[0].getsockname()[1])
    try:
        yield port
    finally:
        release.set()
        server.close()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(server.wait_closed(), timeout=3.0)


async def _wait_until(predicate, *, timeout: float = 5.0, desc: str = "条件成立") -> None:
    deadline = time.monotonic() + timeout
    while True:
        if predicate():
            return
        if time.monotonic() > deadline:
            raise AssertionError(f"等待超时（{timeout:g}s）：{desc}")
        await asyncio.sleep(0.02)


async def _start_service_connecting(service: CameraService) -> None:
    """start() 并等 supervisor 进入 connecting 且挂在黑洞相机握手等待上（此后无广播噪声）。"""
    await service.start()
    await _wait_until(
        lambda: service.get_status()["state"] == "connecting",
        timeout=3.0,
        desc="supervisor 进入 connecting 并等待握手",
    )


def _run(coro, timeout: float = 25.0) -> None:
    asyncio.run(asyncio.wait_for(coro, timeout=timeout))


# ---------------------------------------------------------------------------
# 1) add_client：立即收到 snapshot（键集合 / 类型 / 副本隔离）
# ---------------------------------------------------------------------------


def test_add_client_snapshot_immediate_structure(tmp_path):
    async def scenario():
        service, _config_store, _history = _make_service(tmp_path)  # 不 start()：add_client 自带 snapshot
        ws = FakeWS("snap")
        await service.add_client(ws)

        # 不依赖 outbox 后台任务：await add_client 返回时 snapshot 已经送达
        assert len(ws.messages) == 1
        assert ws in service._clients

        msg = ws.messages[0]
        assert isinstance(msg, dict) and set(msg) == SNAPSHOT_TOP_KEYS
        assert msg["type"] == "snapshot"
        data = msg["data"]
        assert isinstance(data, dict) and set(data) == SNAPSHOT_DATA_KEYS

        status = data["status"]
        assert isinstance(status, dict) and set(status) == STATUS_KEYS
        assert status["state"] == "disconnected"
        assert status["camera_name"] is None
        assert status["camera_ip"] == "192.168.1.1"
        assert _is_int(status["camera_port"]) and status["camera_port"] == 15740
        assert status["connected_at"] is None and status["last_heartbeat"] is None
        assert status["last_error"] is None
        assert _is_int(status["pending_live"]) and status["pending_live"] == 0

        progress = data["progress"]
        assert isinstance(progress, dict) and set(progress) == PROGRESS_KEYS
        assert progress["phase"] == "idle" and progress["label"] == ""
        assert _is_int(progress["current"]) and progress["current"] == 0
        assert _is_int(progress["total"]) and progress["total"] == 0
        assert progress["percent"] == 0 and progress["current_file"] is None
        assert _is_int(progress["queued"]) and progress["queued"] == 0

        assert isinstance(data["photos"], list) and data["photos"] == []

        config = data["config"]
        assert isinstance(config, dict) and set(config) == CONFIG_KEYS
        assert "client_guid" not in config
        assert config["camera_ip"] == "192.168.1.1"
        assert _is_int(config["camera_port"]) and config["camera_port"] == 15740
        assert config["backup_dir"] == "./backup"
        assert isinstance(config["backup_dir_resolved"], str) and config["backup_dir_resolved"]

        assert isinstance(data["logs"], list) and data["logs"] == []

        # snapshot 是副本：改动返回对象不会污染 service 内部状态
        data["status"]["state"] = "hacked"
        data["photos"].append({"id": "fake"})
        again = service.get_snapshot()
        assert again["status"]["state"] == "disconnected" and again["photos"] == []

        # 第二个客户端各自独立拿到 snapshot
        ws2 = FakeWS("snap2")
        await service.add_client(ws2)
        assert len(ws.messages) == 1 and len(ws2.messages) == 1
        assert ws2.messages[0]["type"] == "snapshot"
        assert ws.messages[0] is not ws2.messages[0]

        await service.remove_client(ws)
        await service.remove_client(ws2)
        assert service._clients == {}

    _run(scenario(), timeout=15.0)


# ---------------------------------------------------------------------------
# 2) snapshot.logs：保留最近 100 条、时间正序、非法 level 归一为 info
# ---------------------------------------------------------------------------


def test_snapshot_logs_capped_at_100_chronological(tmp_path):
    async def scenario():
        service, _config_store, _history = _make_service(tmp_path)
        for i in range(1, 105):
            service.add_log("info", f"log-{i:03d}")
        service.add_log("warning", "warn-last")
        service.add_log("verbose", "level-normalized")  # 非法 level → info

        ws = FakeWS("logs")
        await service.add_client(ws)
        logs = ws.messages[0]["data"]["logs"]
        assert len(logs) == 100  # LOG_LIMIT
        assert all(isinstance(x, dict) and set(x) == LOG_KEYS for x in logs)
        assert all(isinstance(x["time"], str) and x["time"] for x in logs)
        messages = [x["message"] for x in logs]
        # 共写入 106 条，环形缓冲只保留最后 100 条：log-007..log-104 + warn-last + level-normalized
        assert messages[0] == "log-007" and messages[-3] == "log-104"
        assert messages[-2] == "warn-last" and logs[-2]["level"] == "warning"
        assert messages[-1] == "level-normalized" and logs[-1]["level"] == "info"
        assert all(x["level"] == "info" for x in logs[:-2])

    _run(scenario(), timeout=15.0)


# ---------------------------------------------------------------------------
# 3) 多客户端：全部收到广播，顺序与载荷一致
# ---------------------------------------------------------------------------


def test_multiple_clients_all_receive_same_ordered_sequence(tmp_path):
    async def scenario():
        async with _silent_camera() as cam_port:
            service, config_store, _history = _make_service(tmp_path, camera_port=cam_port)
            await _start_service_connecting(service)
            try:
                clients = [FakeWS(f"c{i}") for i in range(3)]
                for c in clients:
                    await service.add_client(c)

                status_sent = service.get_status()
                service.emit("log", {"time": utc_now_iso(), "level": "info", "message": "multi-A"})
                service.emit("status", status_sent)
                service.emit("log", {"time": utc_now_iso(), "level": "warning", "message": "multi-B"})
                await service.publish_config()

                await _wait_until(
                    lambda: all(len(c.messages) == 5 for c in clients),
                    timeout=3.0,
                    desc="3 个客户端都收到 snapshot + 4 条广播",
                )
                for c in clients:
                    types = [m["type"] for m in c.messages]
                    assert types == ["snapshot", "log", "status", "log", "config"], (c.name, types)
                    for m in c.messages:
                        assert set(m) == SNAPSHOT_TOP_KEYS
                    assert c.messages[1]["data"]["message"] == "multi-A"
                    assert c.messages[2]["data"] == status_sent
                    assert c.messages[3]["data"]["message"] == "multi-B"
                    assert c.messages[4]["data"] == config_store.public_config()
                # 顺序与载荷在 3 个客户端上完全一致
                assert clients[0].messages == clients[1].messages == clients[2].messages
            finally:
                await service.stop()

    _run(scenario(), timeout=20.0)


# ---------------------------------------------------------------------------
# 4) emit 各消息类型：{"type", "data"} 结构与载荷形状
# ---------------------------------------------------------------------------


def test_emit_all_message_types_have_type_data_structure(tmp_path):
    async def scenario():
        async with _silent_camera() as cam_port:
            service, config_store, history = _make_service(tmp_path, camera_port=cam_port)
            await _start_service_connecting(service)
            try:
                ws = FakeWS("struct")
                await service.add_client(ws)

                sent_status = service.get_status()
                sent_progress = service.get_progress()
                record = {
                    "id": "a" * 20,
                    "filename": "DSCN9001.JPG",
                    "capture_time": "2027-01-01T10:00:00",
                    "size": 12345,
                    "width": 1600,
                    "height": 1200,
                    "backup_path": str(tmp_path / "backup" / "2027-01-01" / "DSCN9001.JPG"),
                    "source": "live",
                    "added_at": utc_now_iso(),
                    "thumb": None,
                    "format_code": 14337,
                    "storage_id": 0x00010001,
                    "handle": 9,
                    "status": "active",
                }
                public_photo = history.public_photo(record)
                removed_payload = {"ids": ["a" * 20, "b" * 20], "delete_backup": True}

                service.add_log("info", "ws-结构-日志")
                service.emit("status", sent_status)
                await service.publish_config()
                service.emit("photo_added", public_photo)
                service.emit("photos_removed", removed_payload)
                service.emit("progress", sent_progress)

                await _wait_until(lambda: len(ws.messages) == 7, timeout=3.0, desc="收到全部 6 类广播")
                types = [m["type"] for m in ws.messages]
                assert types == [
                    "snapshot", "log", "status", "config", "photo_added", "photos_removed", "progress",
                ], types
                for m in ws.messages:
                    assert isinstance(m, dict) and set(m) == SNAPSHOT_TOP_KEYS, m

                log_data = ws.messages[1]["data"]
                assert set(log_data) == LOG_KEYS
                assert log_data["level"] == "info" and log_data["message"] == "ws-结构-日志"
                assert isinstance(log_data["time"], str) and log_data["time"]

                status_data = ws.messages[2]["data"]
                assert set(status_data) == STATUS_KEYS and status_data == sent_status

                config_data = ws.messages[3]["data"]
                assert set(config_data) == CONFIG_KEYS and config_data == config_store.public_config()
                assert _is_int(config_data["camera_port"]) and config_data["camera_port"] == cam_port
                assert "client_guid" not in config_data

                added_data = ws.messages[4]["data"]
                assert set(added_data) == PHOTO_PUBLIC_KEYS and added_data == public_photo
                assert added_data["filename"] == "DSCN9001.JPG" and added_data["source"] == "live"

                removed_data = ws.messages[5]["data"]
                assert set(removed_data) == {"ids", "delete_backup"}
                assert removed_data["ids"] == ["a" * 20, "b" * 20]
                assert removed_data["delete_backup"] is True

                progress_data = ws.messages[6]["data"]
                assert set(progress_data) == PROGRESS_KEYS and progress_data == sent_progress
            finally:
                await service.stop()

    _run(scenario(), timeout=20.0)


# ---------------------------------------------------------------------------
# 5) 坏客户端：广播抛错自动移除，其他客户端继续收到
# ---------------------------------------------------------------------------


def test_failing_client_removed_others_keep_receiving(tmp_path):
    async def scenario():
        async with _silent_camera() as cam_port:
            service, _config_store, _history = _make_service(tmp_path, camera_port=cam_port)
            await _start_service_connecting(service)
            try:
                good = FakeWS("good")
                bad = FakeWS("bad", fail_after=1)  # snapshot 成功，之后第一次广播发送即抛错
                good2 = FakeWS("good2")
                for c in (good, bad, good2):
                    await service.add_client(c)
                assert set(service._clients) == {good, bad, good2}
                assert [m["type"] for m in bad.messages] == ["snapshot"]

                service.emit("log", {"time": utc_now_iso(), "level": "info", "message": "iso-1"})
                await _wait_until(
                    lambda: bad.failures == 1
                    and bad not in service._clients
                    and any(m["type"] == "log" and m["data"]["message"] == "iso-1" for m in good.messages)
                    and any(m["type"] == "log" and m["data"]["message"] == "iso-1" for m in good2.messages),
                    timeout=3.0,
                    desc="坏客户端抛错被移除，其余客户端收到 iso-1",
                )
                assert len(bad.messages) == 1  # 坏客户端只收到过 snapshot
                assert set(service._clients) == {good, good2}

                service.emit("log", {"time": utc_now_iso(), "level": "info", "message": "iso-2"})
                await _wait_until(
                    lambda: any(m["data"].get("message") == "iso-2" for m in good.messages)
                    and any(m["data"].get("message") == "iso-2" for m in good2.messages),
                    timeout=3.0,
                    desc="移除坏客户端后其余客户端继续收到 iso-2",
                )
                assert bad.attempts == 2 and len(bad.messages) == 1  # 不再尝试给坏客户端发送

                # snapshot 阶段就失败的客户端：add_client 吞掉异常并移除，不残留
                dead = FakeWS("dead", fail_after=0)
                await service.add_client(dead)
                assert dead.failures == 1 and dead not in service._clients
                assert set(service._clients) == {good, good2}

                service.emit("log", {"time": utc_now_iso(), "level": "info", "message": "iso-3"})
                await _wait_until(
                    lambda: any(m["data"].get("message") == "iso-3" for m in good.messages)
                    and any(m["data"].get("message") == "iso-3" for m in good2.messages),
                    timeout=3.0,
                    desc="snapshot 失败客户端不影响后续广播",
                )
            finally:
                await service.stop()

    _run(scenario(), timeout=20.0)


# ---------------------------------------------------------------------------
# 6) 无客户端：emit 静默丢弃，不报错、不重放
# ---------------------------------------------------------------------------


def test_emit_without_clients_is_silent_and_not_replayed(tmp_path):
    async def scenario():
        async with _silent_camera() as cam_port:
            service, _config_store, _history = _make_service(tmp_path, camera_port=cam_port)
            await _start_service_connecting(service)
            try:
                # 无客户端时各类 emit 均不报错
                service.emit("log", {"time": utc_now_iso(), "level": "info", "message": "silent-1"})
                await service.publish_config()
                service.add_log("info", "silent-2")
                assert service._clients == {}
                assert service._outbox.qsize() == 0  # 无客户端直接丢弃，不占队列

                ws = FakeWS("late")
                await service.add_client(ws)
                await asyncio.sleep(0.05)
                assert [m["type"] for m in ws.messages] == ["snapshot"]  # 之前的广播不回放
                snap_logs = [x["message"] for x in ws.messages[0]["data"]["logs"]]
                assert "silent-2" in snap_logs  # 但 add_log 已写入环形缓冲，随 snapshot 下发

                service.emit("log", {"time": utc_now_iso(), "level": "info", "message": "after-1"})
                await _wait_until(
                    lambda: any(m["type"] == "log" and m["data"]["message"] == "after-1" for m in ws.messages),
                    timeout=3.0,
                    desc="有客户端后广播恢复",
                )
                assert service._outbox.qsize() == 0

                # 移除最后一个客户端后再 emit：静默丢弃且不回放
                await service.remove_client(ws)
                assert service._clients == {}
                service.emit("log", {"time": utc_now_iso(), "level": "info", "message": "silent-3"})
                assert service._outbox.qsize() == 0
                ws2 = FakeWS("late2")
                await service.add_client(ws2)
                await asyncio.sleep(0.05)
                assert [m["type"] for m in ws2.messages] == ["snapshot"]
            finally:
                await service.stop()

    _run(scenario(), timeout=20.0)


# ---------------------------------------------------------------------------
# 7) remove_client：幂等，移除最后一个客户端时清空滞留 outbox
# ---------------------------------------------------------------------------


def test_remove_client_idempotent_and_drains_outbox(tmp_path):
    async def scenario():
        service, _config_store, _history = _make_service(tmp_path)  # 不 start()：没有 outbox 消费任务

        # 无客户端 → emit 不报错不排队；移除从未登记的对象也安全
        service.emit("log", {"message": "nobody"})
        assert service._outbox.qsize() == 0
        await service.remove_client(FakeWS("never-added"))
        assert service._clients == {}

        ws = FakeWS("ws")
        await service.add_client(ws)
        assert service._outbox.qsize() == 0

        for i in range(3):
            service.emit("log", {"time": utc_now_iso(), "level": "info", "message": f"queued-{i}"})
        assert service._outbox.qsize() == 3  # 没有消费者，消息滞留在队列里

        await service.remove_client(ws)  # 移除最后一个客户端 → 清空滞留 outbox
        assert service._clients == {}
        assert service._outbox.qsize() == 0

        # 重复移除 / 移除未知对象：幂等、不抛异常
        await service.remove_client(ws)
        await service.remove_client(ws)
        await service.remove_client(FakeWS("unknown"))
        assert service._clients == {}

        # 清理后重新接入：不会收到之前滞留的 queued-* 消息
        await service.add_client(ws)
        assert [m["type"] for m in ws.messages] == ["snapshot", "snapshot"]
        assert service._outbox.qsize() == 0

    _run(scenario(), timeout=15.0)


# ---------------------------------------------------------------------------
# 8) add_client 在 snapshot 发送中被取消：登记被清理，服务仍可用
# ---------------------------------------------------------------------------


def test_add_client_cancelled_during_snapshot_cleans_up(tmp_path):
    async def scenario():
        service, _config_store, _history = _make_service(tmp_path)
        slow = SlowWS("cancel-snapshot", block_from=0)  # 首次发送（snapshot）即挂起
        task = asyncio.create_task(service.add_client(slow))
        await asyncio.wait_for(slow.entered_block.wait(), timeout=2.0)
        assert slow in service._clients

        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        assert task.cancelled()
        assert slow not in service._clients  # 取消后不残留登记

        # 服务仍可用：新客户端正常收到 snapshot
        good = FakeWS("after-cancel")
        await service.add_client(good)
        assert [m["type"] for m in good.messages] == ["snapshot"]
        assert set(service._clients) == {good}

    _run(scenario(), timeout=15.0)


# ---------------------------------------------------------------------------
# 9) _ws_send 回退 send_text（中文不转义）与无发送方法的坏对象
# ---------------------------------------------------------------------------


def test_ws_send_text_fallback_and_bad_object_removed(tmp_path):
    async def scenario():
        service, _config_store, _history = _make_service(tmp_path)

        # 只有 send_text：snapshot 以 JSON 文本发送，仍可解析为 {type, data}
        text_ws = TextOnlyWS("text")
        await service.add_client(text_ws)
        assert text_ws in service._clients
        assert len(text_ws.texts) == 1
        decoded = json.loads(text_ws.texts[0])
        assert decoded["type"] == "snapshot" and set(decoded) == SNAPSHOT_TOP_KEYS
        assert set(decoded["data"]) == SNAPSHOT_DATA_KEYS
        await service.remove_client(text_ws)

        # ensure_ascii=False：中文原样输出，不转义为 \uXXXX
        await CameraService._ws_send(text_ws, {"type": "log", "data": {"message": "中文日志"}})
        assert "中文日志" in text_ws.texts[-1] and "\\u" not in text_ws.texts[-1]

        # 既无 send_json 也无 send_text：add_client 吞掉异常并移除，不向调用方抛出
        bad = NoSendWS()
        await service.add_client(bad)
        assert bad not in service._clients
        assert service._clients == {}

    _run(scenario(), timeout=15.0)


# ---------------------------------------------------------------------------
# 10) 慢客户端隔离：独立 sender + 发送超时，不阻塞其它客户端
# ---------------------------------------------------------------------------


def test_slow_client_is_isolated_and_timed_out(tmp_path, monkeypatch):
    """慢客户端挂起时其他客户端仍立即收到广播；超过 WS_SEND_TIMEOUT 后仅移除该慢客户端。"""
    monkeypatch.setattr("camera_service.WS_SEND_TIMEOUT", 0.4)

    async def scenario():
        async with _silent_camera() as cam_port:
            service, _config_store, _history = _make_service(tmp_path, camera_port=cam_port)
            await _start_service_connecting(service)
            try:
                slow = SlowWS("slow", block_from=1)  # snapshot 正常，第一条广播开始挂起
                good = FakeWS("good")
                await service.add_client(slow)
                await service.add_client(good)
                assert [m["type"] for m in slow.messages] == ["snapshot"]

                service.emit("log", {"time": utc_now_iso(), "level": "info", "message": "ISO-m1"})
                await asyncio.wait_for(slow.entered_block.wait(), timeout=2.0)
                assert slow.blocked_count == 1

                service.emit("log", {"time": utc_now_iso(), "level": "info", "message": "ISO-m2"})
                service.emit("log", {"time": utc_now_iso(), "level": "info", "message": "ISO-m3"})
                await _wait_until(
                    lambda: len([m for m in good.messages if m["type"] == "log"]) == 3,
                    timeout=1.0,
                    desc="慢客户端挂起期间 good 仍立即收到 m1..m3",
                )
                good_logs = [m["data"]["message"] for m in good.messages if m["type"] == "log"]
                assert good_logs == ["ISO-m1", "ISO-m2", "ISO-m3"]
                assert slow.attempts == 2  # snapshot + 挂起中的 m1，m2/m3 排在慢客户端自己的队列里
                assert slow in service._clients

                # 超过发送超时后自动移除慢客户端，无需人工干预
                await _wait_until(
                    lambda: slow not in service._clients,
                    timeout=2.0,
                    desc="慢客户端发送超时后自动移除",
                )
                service.emit("log", {"time": utc_now_iso(), "level": "info", "message": "ISO-m4"})
                await _wait_until(
                    lambda: len([m for m in good.messages if m["type"] == "log"]) == 4,
                    timeout=1.0,
                    desc="移除慢客户端后 good 继续收到 m4",
                )
                good_logs = [m["data"]["message"] for m in good.messages if m["type"] == "log"]
                assert good_logs == ["ISO-m1", "ISO-m2", "ISO-m3", "ISO-m4"]
                slow_logs = [m["data"]["message"] for m in slow.messages if m["type"] == "log"]
                assert slow_logs == []
                assert slow.attempts == 2
                assert set(service._clients) == {good}
                assert service._outbox.qsize() == 0
            finally:
                await service.stop()

    _run(scenario(), timeout=20.0)


def test_remove_client_cancels_blocked_send_and_unblocks_others(tmp_path, monkeypatch):
    """remove_client 立即取消挂起中的发送任务，不需要等待发送超时。"""
    monkeypatch.setattr("camera_service.WS_SEND_TIMEOUT", 30.0)

    async def scenario():
        async with _silent_camera() as cam_port:
            service, _config_store, _history = _make_service(tmp_path, camera_port=cam_port)
            await _start_service_connecting(service)
            try:
                slow = SlowWS("slow", block_from=1)
                good = FakeWS("good")
                await service.add_client(slow)
                await service.add_client(good)

                service.emit("log", {"time": utc_now_iso(), "level": "info", "message": "CANCEL-m1"})
                await asyncio.wait_for(slow.entered_block.wait(), timeout=2.0)
                service.emit("log", {"time": utc_now_iso(), "level": "info", "message": "CANCEL-m2"})
                await _wait_until(
                    lambda: len([m for m in good.messages if m["type"] == "log"]) == 2,
                    timeout=1.0,
                    desc="good 收到 m1..m2",
                )

                conn = service._clients[slow]
                task = conn.task
                assert task is not None and not task.done()
                await service.remove_client(slow)
                assert slow not in service._clients
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await asyncio.wait_for(task, timeout=1.0)
                assert task.cancelled()

                service.emit("log", {"time": utc_now_iso(), "level": "info", "message": "CANCEL-m3"})
                await _wait_until(
                    lambda: len([m for m in good.messages if m["type"] == "log"]) == 3,
                    timeout=1.0,
                    desc="移除慢客户端后 good 收到 m3",
                )
                good_logs = [m["data"]["message"] for m in good.messages if m["type"] == "log"]
                assert good_logs == ["CANCEL-m1", "CANCEL-m2", "CANCEL-m3"]
                assert [m for m in slow.messages if m["type"] == "log"] == []
                assert slow.attempts == 2
                assert set(service._clients) == {good}
                assert service._outbox.qsize() == 0
            finally:
                await service.stop()

    _run(scenario(), timeout=20.0)


# ---------------------------------------------------------------------------
# 11) 真实 uvicorn（动态端口）+ websockets：首条 snapshot、config 广播、断开清理
# ---------------------------------------------------------------------------


def test_real_uvicorn_first_snapshot_config_broadcast_and_cleanup(tmp_path):
    async def scenario():
        async with _silent_camera() as cam_port:
            data_dir = tmp_path / "data"
            backup_dir = tmp_path / "backup"
            data_dir.mkdir(parents=True, exist_ok=True)
            seed = {"camera_ip": "127.0.0.1", "camera_port": cam_port, "backup_dir": str(backup_dir)}
            (data_dir / "config.json").write_text(json.dumps(seed, ensure_ascii=False), encoding="utf-8")

            app = create_app(data_dir)
            service = app.state.service
            config = uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning", access_log=False)
            server = uvicorn.Server(config)
            serve_task = asyncio.create_task(server.serve())
            try:
                await _wait_until(lambda: bool(server.started), timeout=15.0, desc="uvicorn 启动")
                port = int(server.servers[0].sockets[0].getsockname()[1])
                ws_url = f"ws://127.0.0.1:{port}/ws"

                async with websockets.connect(
                    ws_url, max_size=8 * 1024 * 1024, proxy=None, open_timeout=5
                ) as ws1:
                    msg1 = json.loads(await asyncio.wait_for(ws1.recv(), timeout=5.0))
                    assert msg1["type"] == "snapshot"  # 首条必须是 snapshot
                    assert set(msg1) == SNAPSHOT_TOP_KEYS
                    snap = msg1["data"]
                    assert set(snap) == SNAPSHOT_DATA_KEYS
                    assert set(snap["status"]) == STATUS_KEYS
                    assert set(snap["progress"]) == PROGRESS_KEYS
                    assert set(snap["config"]) == CONFIG_KEYS
                    assert snap["status"]["camera_ip"] == "127.0.0.1"
                    assert snap["status"]["camera_port"] == cam_port
                    assert snap["config"]["camera_port"] == cam_port
                    assert snap["photos"] == [] and snap["logs"] == []

                    async with websockets.connect(
                        ws_url, max_size=8 * 1024 * 1024, proxy=None, open_timeout=5
                    ) as ws2:
                        msg2 = json.loads(await asyncio.wait_for(ws2.recv(), timeout=5.0))
                        assert msg2["type"] == "snapshot"  # 第二个客户端同样首条 snapshot
                        await _wait_until(
                            lambda: len(service._clients) == 2,
                            timeout=3.0,
                            desc="两个 WS 客户端已登记",
                        )

                        # 通过真实 HTTP 更新配置 → 服务端广播 config（备份目录未变，无额外 log）
                        async with httpx.AsyncClient(trust_env=False, timeout=5.0) as hc:
                            resp = await hc.put(
                                f"http://127.0.0.1:{port}/api/config",
                                json={"backup_dir": str(backup_dir)},
                            )
                            assert resp.status_code == 200, resp.text
                        cfg_msg = json.loads(await asyncio.wait_for(ws1.recv(), timeout=5.0))
                        assert cfg_msg["type"] == "config", cfg_msg
                        assert set(cfg_msg) == SNAPSHOT_TOP_KEYS
                        assert cfg_msg["data"]["backup_dir"] == str(backup_dir)
                        assert cfg_msg["data"]["camera_port"] == cam_port

                    # ws2 关闭 → ws_endpoint 的 finally 移除该客户端
                    await _wait_until(lambda: len(service._clients) == 1, timeout=3.0, desc="ws2 断开后被移除")

                # ws1 关闭 → 全部移除
                await _wait_until(lambda: len(service._clients) == 0, timeout=3.0, desc="ws1 断开后被移除")
            finally:
                server.should_exit = True
                try:
                    await asyncio.wait_for(serve_task, timeout=10.0)
                except asyncio.TimeoutError:
                    server.force_exit = True
                    await asyncio.wait_for(serve_task, timeout=5.0)

    _run(scenario(), timeout=28.0)




