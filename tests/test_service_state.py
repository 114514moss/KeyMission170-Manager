"""CameraService 状态机专项测试（不经过 FastAPI，直接驱动真实服务与真实模拟相机）。

运行（PowerShell，项目根目录）：
    python -m pip install -r requirements.txt pytest httpx
    python -m pytest tests\\test_service_state.py -q -p no:cacheprovider

约定：
  * 使用真实 MockCameraServer(port=0) 动态端口 + 真实 ConfigStore/HistoryStore（tmp_path），
    不启动 FastAPI/uvicorn，不依赖系统代理（全程回环直连）；
  * 不使用 pytest-asyncio：每个用例是同步函数，内部 asyncio.run(asyncio.wait_for(...))；
  * 每个用例 finally 中 await service.stop()，模拟相机/静默服务器在上下文退出时 stop；
  * 总时长预算 < 45s：图片统一用 160x120；心跳真实 10s 下限单独一个用例，其余走属性覆盖快速验证。

覆盖点：
  1. get_status 反映最新 config IP/port（副本语义）；
  2. 初始连接失败的状态（connecting）与中文错误文案/错误日志去重 → 改配置 + restart 立即连上；
  3. drop_connections() 自动重连并补齐断线期间新拍（source=history），旧文件不重下；
  4. heartbeat_interval 构造参数/环境变量 clamp 到 [10, 15]；心跳刷新 last_heartbeat 与计数；
  5. restart() 在连接中 / 退避中 / 已连接时快速连续调用：不残留任务且最终连上；
  6. stop() 后无挂起任务/套接字（asyncio.all_tasks() 排除当前任务；含退避中/连接中）；
  7. add_client 假 WS 首包收到 snapshot（启动前/同步完成后）与后续广播；
  8. emit 无客户端不阻塞、不入队；有客户端但无消费者时队列满也不阻塞（丢最旧）；
  9. 生命周期并发：慢清理期间 stop（F2）/并发第二次 start（B8）、stop+start 风暴（F3）均无任务泄漏；
 10. 引擎审查修复回归：F1 坏句柄 PtpDataError 只跳过不断线、F5 入库失败清理孤儿且重连无 _1、
     F6 保存/缩略图期间取消后文件与记录一致、B1 突发广播不误删健康客户端、B6 stop/断线清空
     last_heartbeat、X-3 移除客户端时主动关闭连接（含同步/异步/无事件循环兼容）。
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import socket
import sys
import threading
import time
from collections import Counter
from datetime import datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import camera_service  # noqa: E402
import ptpip  # noqa: E402
import storage as storage_mod  # noqa: E402
from camera_service import CameraService  # noqa: E402
from mock_camera import MockCameraServer  # noqa: E402
from storage import ConfigStore, HistoryStore  # noqa: E402

SMALL_W, SMALL_H = 160, 120
# 稳态下太阳服务应有的 km170/ptpip 后台任务（每种恰好 1 个）
_STEADY_KM_TASKS = Counter(
    {"km170-outbox": 1, "km170-supervisor": 1, "km170-worker": 1, "km170-heartbeat": 1}
)


# ---------------------------------------------------------------------------
# 通用辅助
# ---------------------------------------------------------------------------


def _dead_port() -> int:
    """占用后立即释放一个本地端口：随后连接必然被拒绝（快速失败，不依赖外网）。"""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _seed_config(data_dir: Path, port: int, backup_dir: Path, *, ip: str = "127.0.0.1") -> None:
    """在构造 ConfigStore 前写入 config.json，避免在项目根下产生 data/ 副作用。"""
    data_dir.mkdir(parents=True, exist_ok=True)
    payload = {"camera_ip": ip, "camera_port": int(port), "backup_dir": str(backup_dir)}
    (data_dir / "config.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def _build_service(
    tmp_path: Path,
    *,
    port: int,
    ip: str = "127.0.0.1",
    heartbeat_interval: float | None = 12.0,
    backup_dir: Path | None = None,
):
    """用真实 ConfigStore/HistoryStore 构造 CameraService；数据目录固定落在 tmp_path 下。"""
    data_dir = tmp_path / "data"
    backup = backup_dir if backup_dir is not None else (tmp_path / "backup")
    _seed_config(data_dir, port, backup, ip=ip)
    cfg = ConfigStore(data_dir)
    hist = HistoryStore(cfg)
    svc = CameraService(cfg, hist, heartbeat_interval=heartbeat_interval)
    return svc, cfg, hist, backup


@contextlib.asynccontextmanager
async def _mock_camera(**kwargs):
    """启动进程内模拟相机（动态端口）、退出时保证 stop。"""
    params = dict(
        port=0,
        control_port=None,
        history_count=2,
        include_non_images=True,
        width=SMALL_W,
        height=SMALL_H,
    )
    params.update(kwargs)
    server = MockCameraServer(**params)
    await server.start()
    try:
        yield server
    finally:
        with contextlib.suppress(Exception):
            await server.stop()


@contextlib.asynccontextmanager
async def _silent_tcp_server():
    """只接受 TCP、永不回 PTP/IP 握手的本地服务器，用于把 client.connect() 卡在“连接中”。"""
    handler_tasks: set[asyncio.Task] = set()

    async def _handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        if task is not None:
            handler_tasks.add(task)
        try:
            while await reader.read(1024):
                pass
        except (Exception, asyncio.CancelledError):
            pass
        finally:
            with contextlib.suppress(Exception):
                writer.close()
            if task is not None:
                handler_tasks.discard(task)

    server = await asyncio.start_server(_handle, "127.0.0.1", 0)
    port = int(server.sockets[0].getsockname()[1])
    try:
        yield port, handler_tasks
    finally:
        server.close()
        tasks = list(handler_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=2.0)
        with contextlib.suppress(Exception):
            await asyncio.wait_for(server.wait_closed(), timeout=3.0)


def _run(coro, *, timeout: float = 30.0) -> None:
    asyncio.run(asyncio.wait_for(coro, timeout=timeout))


async def _wait_until(predicate, *, timeout: float = 10.0, desc: str = "条件", interval: float = 0.02) -> None:
    deadline = time.monotonic() + timeout
    last_exc: BaseException | None = None
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except Exception as exc:  # noqa: BLE001 - 轮询期间对象可能尚未就绪
            last_exc = exc
        await asyncio.sleep(interval)
    extra = f"；最后异常={last_exc!r}" if last_exc is not None else ""
    raise AssertionError(f"等待超时（{timeout:g}s）：{desc}{extra}")


async def _wait_snapshot(service: CameraService, predicate, *, timeout: float = 10.0, desc: str = "状态"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = service.get_snapshot()
        if predicate(last):
            return last
        await asyncio.sleep(0.02)
    detail = json.dumps(last, ensure_ascii=False, default=str)[:900]
    raise AssertionError(f"等待超时（{timeout:g}s）：{desc}；最后快照={detail}")


async def _wait_sync_done(
    service: CameraService, *, expected_photos: int | None = None, timeout: float = 10.0, desc: str = "同步完成"
):
    def _ok(snap: dict) -> bool:
        st = snap["status"]
        if st["state"] != "connected" or snap["progress"]["phase"] != "done":
            return False
        if expected_photos is not None and len(snap["photos"]) != expected_photos:
            return False
        return True

    return await _wait_snapshot(service, _ok, timeout=timeout, desc=desc)


def _file_meta(directory: Path) -> dict[str, tuple[int, int]]:
    """目录下所有文件的 {绝对路径: (mtime_ns, size)}，用于证明旧备份未被重写。"""
    if not directory.exists():
        return {}
    return {
        str(p): (p.stat().st_mtime_ns, p.stat().st_size)
        for p in sorted(directory.rglob("*"))
        if p.is_file()
    }


def _km_tasks() -> list[asyncio.Task]:
    """当前事件循环中未完成的 km170-* / ptpip-event-* 任务（排除当前任务）。"""
    current = asyncio.current_task()
    return [
        t
        for t in asyncio.all_tasks()
        if t is not current
        and not t.done()
        and (t.get_name().startswith("km170-") or t.get_name().startswith("ptpip-event-"))
    ]


def _km_task_names() -> Counter:
    return Counter(t.get_name() for t in _km_tasks())


class FakeWS:
    """假 WebSocket：仅实现 send_json，收集广播；fail_after=N 表示第 N+1 次发送开始抛错。"""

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


class BlockingFakeWS(FakeWS):
    """snapshot 正常；第一条广播开始挂起发送，直到 release_block 置位或发送超时。"""

    def __init__(self, name: str = "blocking") -> None:
        super().__init__(name)
        self.entered_block = asyncio.Event()
        self.release_block = asyncio.Event()
        self._blocked_once = False

    async def send_json(self, msg: dict) -> None:
        self.attempts += 1
        if not self._blocked_once and msg.get("type") != "snapshot":
            self._blocked_once = True
            self.entered_block.set()
            await self.release_block.wait()
        self.messages.append(msg)


class ClosableFakeWS(FakeWS):
    """带 async close 记录的假 WS（X-3）；close_delay 可模拟卡住的关闭流程。"""

    def __init__(
        self, name: str = "closable", *, fail_after: int | None = None, close_delay: float = 0.0
    ) -> None:
        super().__init__(name, fail_after=fail_after)
        self.close_calls = 0
        self.closed = asyncio.Event()
        self.close_delay = close_delay

    async def close(self) -> None:
        self.close_calls += 1
        if self.close_delay:
            await asyncio.sleep(self.close_delay)
        self.closed.set()


def _backup_files(backup_dir: Path) -> list[str]:
    """备份目录下所有文件的基础文件名（含 .part，用于检查孤儿/重复）。"""
    if not backup_dir.exists():
        return []
    return sorted(p.name for p in backup_dir.rglob("*") if p.is_file())


def _thumb_files(hist: HistoryStore) -> list[str]:
    if not hist.thumbs_dir.exists():
        return []
    return sorted(p.name for p in hist.thumbs_dir.iterdir() if p.is_file())


# ---------------------------------------------------------------------------
# 1) get_status 总是反映 config_store 最新 IP/port（且返回副本）
# ---------------------------------------------------------------------------


def test_get_status_reflects_latest_config(tmp_path):
    async def scenario():
        data_dir = tmp_path / "data"
        cfg = ConfigStore(data_dir)
        hist = HistoryStore(cfg)
        svc = CameraService(cfg, hist, heartbeat_interval=12.0)
        try:
            st0 = svc.get_status()
            assert st0 == {
                "state": "disconnected",
                "camera_name": None,
                "camera_ip": "192.168.1.1",
                "camera_port": 15740,
                "connected_at": None,
                "last_heartbeat": None,
                "last_error": None,
                "pending_live": 0,
            }, st0

            # 返回副本：外部改动不影响服务内部状态
            st0["camera_ip"] = "0.0.0.0"
            st0["state"] = "connected"
            assert svc.get_status()["camera_ip"] == "192.168.1.1"
            assert svc.get_status()["state"] == "disconnected"

            # 更新配置后即使未启动/未重连，get_status 与 snapshot 也立即反映最新 IP/port
            await cfg.update(camera_ip="127.0.0.1", camera_port=23456, backup_dir=str(tmp_path / "backup"))
            st1 = svc.get_status()
            assert (st1["camera_ip"], st1["camera_port"]) == ("127.0.0.1", 23456)
            assert st1["state"] == "disconnected" and st1["camera_name"] is None
            snap = svc.get_snapshot()
            assert snap["status"]["camera_ip"] == "127.0.0.1" and snap["status"]["camera_port"] == 23456
            assert snap["config"]["camera_ip"] == "127.0.0.1" and snap["config"]["camera_port"] == 23456
            assert snap["config"]["backup_dir_resolved"] == str((tmp_path / "backup").resolve())

            # 再次更新：继续跟随最新值
            await cfg.update(camera_ip="192.168.1.50", camera_port=15741)
            st2 = svc.get_status()
            assert (st2["camera_ip"], st2["camera_port"]) == ("192.168.1.50", 15741)
            assert st2["state"] == "disconnected"
        finally:
            await svc.stop()

    _run(scenario(), timeout=10.0)


# ---------------------------------------------------------------------------
# 2) 初始连接失败状态/错误文案 → 改配置 + restart 立即连上
# ---------------------------------------------------------------------------


def test_initial_connect_failure_state_and_error_then_config_restart_connects(tmp_path):
    async def scenario():
        dead = _dead_port()
        async with _mock_camera(history_count=1, include_non_images=True) as mock:
            svc, cfg, hist, backup_dir = _build_service(tmp_path, port=dead)
            try:
                await svc.start()

                def _failed() -> bool:
                    st = svc.get_status()
                    return st["last_error"] is not None and any(
                        x["level"] == "error" and "连接相机失败" in x["message"] for x in svc.get_logs()
                    )

                await _wait_until(_failed, timeout=5.0, desc="初始连接被拒并记录错误")

                # 首次连接失败：按契约 state 保持 connecting（未成功连接过，不应是 reconnecting）
                st = svc.get_status()
                assert st["state"] == "connecting", st
                assert (st["camera_ip"], st["camera_port"]) == ("127.0.0.1", dead)
                assert st["camera_name"] is None and st["connected_at"] is None and st["last_heartbeat"] is None
                err = st["last_error"]
                assert isinstance(err, str) and err.startswith("连接相机失败："), err
                assert "无法连接相机命令通道" in err, err
                assert f"127.0.0.1:{dead}" in err, err
                assert any("\u4e00" <= ch <= "\u9fff" for ch in err), err

                # 错误日志 level=error，且相同错误去重只记一次
                err_logs = [x for x in svc.get_logs() if x["level"] == "error"]
                assert len(err_logs) == 1, err_logs
                assert err_logs[0]["message"] == err
                # 失败后进入 2s 退避：supervisor 仍在运行、无 connect 任务残留
                assert svc._supervisor_task is not None and not svc._supervisor_task.done()
                assert svc._connect_task is None
                assert _km_task_names() == Counter({"km170-outbox": 1, "km170-supervisor": 1}), _km_task_names()

                # 退避期间改配置 + restart：必须立即打断 2s 退避并连接成功（远小于退避时长）
                t0 = time.monotonic()
                updated = await cfg.update(
                    camera_ip="127.0.0.1", camera_port=mock.port, backup_dir=str(backup_dir)
                )
                assert updated["camera_port"] == mock.port
                mid = svc.get_status()
                assert (mid["camera_ip"], mid["camera_port"]) == ("127.0.0.1", mock.port), "改配置后 get_status 未立即反映新 port"
                await svc.restart("配置已更新，正在重新连接相机")
                snap = await _wait_sync_done(
                    svc, expected_photos=1, timeout=2.5, desc="改配置并 restart 后连接成功并完成同步"
                )
                elapsed = time.monotonic() - t0
                assert elapsed < 1.8, f"restart 未立即打断退避/连接：耗时 {elapsed:.2f}s"

                st2 = snap["status"]
                assert st2["state"] == "connected"
                assert (st2["camera_ip"], st2["camera_port"]) == ("127.0.0.1", mock.port)
                assert st2["camera_name"] == "Nikon KeyMission 170"
                assert st2["connected_at"] and st2["last_error"] is None
                assert [p["filename"] for p in snap["photos"]] == ["DSCN0001.JPG"]
                msgs = [x["message"] for x in svc.get_logs()]
                assert any("配置已更新，正在重新连接相机" in m for m in msgs), msgs
                assert any("已连接相机" in m for m in msgs), msgs
                assert svc._connect_task is None
                await _wait_until(lambda: mock.status()["connections"] == 2, timeout=3.0, desc="mock 侧 2 条连接")
            finally:
                await svc.stop()

    _run(scenario(), timeout=20.0)


# ---------------------------------------------------------------------------
# 3) drop_connections() 自动重连并补齐断线期间新拍
# ---------------------------------------------------------------------------


def test_drop_connections_auto_reconnect_and_catch_up(tmp_path):
    async def scenario():
        async with _mock_camera(history_count=2, include_non_images=True) as mock:
            svc, cfg, hist, backup_dir = _build_service(tmp_path, port=mock.port)
            try:
                await svc.start()
                snap0 = await _wait_sync_done(svc, expected_photos=2, timeout=10.0, desc="初始 2 张同步完成")
                await _wait_until(lambda: mock.status()["connections"] == 2, timeout=3.0, desc="初始建立 2 条连接")
                connected0 = snap0["status"]["connected_at"]
                assert connected0
                files0 = _file_meta(backup_dir)
                assert len(files0) == 2, files0

                # 强制踢掉全部 PTP/IP 连接（命令 + 事件），立即在断线期间拍一张
                dropped = await mock.drop_connections()
                assert dropped >= 2, dropped
                missed = await mock.capture()
                missed_name = missed["filename"]
                assert missed_name == "DSCN0003.JPG"

                # 后端感知断线：进入 reconnecting 退避（2s），进度复位 idle，记录断线原因
                await _wait_until(
                    lambda: svc.get_status()["state"] == "reconnecting", timeout=3.0, desc="断线后进入 reconnecting"
                )
                st_down = svc.get_status()
                assert st_down["state"] == "reconnecting"
                assert st_down["connected_at"] is None and st_down["camera_name"] is None
                # 断线原因应为事件通道断开（或同步过程网络异常），而不是空/旧错误
                assert any(
                    kw in (st_down["last_error"] or "") for kw in ("事件通道断开", "网络异常", "连接已关闭")
                ), st_down["last_error"]
                assert svc.get_progress()["phase"] == "idle", svc.get_progress()
                assert not any(
                    p["filename"] == missed_name for p in svc.get_snapshot()["photos"]
                ), "断线期间新拍不应实时入库（事件通道已断）"

                # 约 2s 退避后自动重连；历史枚举补齐断线期间的新拍（source=history）
                snap1 = await _wait_snapshot(
                    svc,
                    lambda s: s["status"]["state"] == "connected"
                    and s["progress"]["phase"] == "done"
                    and len(s["photos"]) == 3
                    and any(p["filename"] == missed_name for p in s["photos"]),
                    timeout=15.0,
                    desc="drop_connections 后自动重连并补齐新拍",
                )
                st1 = snap1["status"]
                assert st1["connected_at"] and st1["connected_at"] != connected0
                assert st1["camera_name"] == "Nikon KeyMission 170" and st1["last_error"] is None
                assert [p["filename"] for p in snap1["photos"]] == [
                    "DSCN0003.JPG",
                    "DSCN0002.JPG",
                    "DSCN0001.JPG",
                ]
                caught = next(p for p in snap1["photos"] if p["filename"] == missed_name)
                assert caught["source"] == "history"
                original = mock.snapshot_object_bytes(missed["handle"])
                assert original is not None
                bp = Path(caught["backup_path"])
                assert bp.is_file() and bp.read_bytes() == original
                assert bp.resolve().is_relative_to(backup_dir.resolve())
                assert caught["has_thumb"] is True and caught["size"] == len(original)

                # 原有两张不重下：旧文件 mtime/size 保持，只新增 1 个文件；无 .part 残留
                files1 = _file_meta(backup_dir)
                new_files = set(files1) - set(files0)
                assert len(new_files) == 1 and next(iter(new_files)).endswith(missed_name), new_files
                for path, meta in files0.items():
                    assert files1[path] == meta, f"已备份文件被重写: {path}"
                assert not [p for p in backup_dir.rglob("*") if p.name.endswith(".part")]

                msgs = [x["message"] for x in svc.get_logs()]
                assert any("相机连接断开" in m for m in msgs), msgs
                assert sum(1 for m in msgs if "已连接相机" in m) >= 2, msgs
                latest_sync = [m for m in msgs if m.startswith("开始同步：")][-1]
                assert "相机对象 5 个，待备份 1 张，已备份跳过 2 张，跳过非照片 2 个" in latest_sync, latest_sync
                await _wait_until(lambda: mock.status()["connections"] == 2, timeout=3.0, desc="重连后 2 条连接")
            finally:
                await svc.stop()

    _run(scenario(), timeout=25.0)


# ---------------------------------------------------------------------------
# 4) heartbeat_interval：构造/环境变量 clamp 到 [10, 15]；心跳刷新 last_heartbeat / 计数
# ---------------------------------------------------------------------------


def test_heartbeat_interval_clamped_to_10_15(tmp_path, monkeypatch):
    """0.25s 小值无法通过构造生效：参数/环境变量都会被 clamp 到 [10, 15]（下限 10s）。"""
    monkeypatch.delenv("KM170_HEARTBEAT_INTERVAL", raising=False)
    data_dir = tmp_path / "data"
    cfg = ConfigStore(data_dir)
    hist = HistoryStore(cfg)

    def make(value=None, *, pass_arg=True):
        if pass_arg:
            return CameraService(cfg, hist, heartbeat_interval=value)
        return CameraService(cfg, hist)

    # 构造参数 clamp
    assert make(0.25).heartbeat_interval == 10.0
    assert make(30).heartbeat_interval == 15.0
    assert make(12.5).heartbeat_interval == 12.5
    assert make(-5).heartbeat_interval == 10.0
    assert make(float("nan"), pass_arg=True).heartbeat_interval == 12.0
    # 未传参：默认 12s；环境变量同样 clamp；显式参数优先于环境变量
    assert make(None, pass_arg=False).heartbeat_interval == 12.0
    monkeypatch.setenv("KM170_HEARTBEAT_INTERVAL", "0.25")
    assert make(None, pass_arg=False).heartbeat_interval == 10.0
    monkeypatch.setenv("KM170_HEARTBEAT_INTERVAL", "20")
    assert make(None, pass_arg=False).heartbeat_interval == 15.0
    monkeypatch.setenv("KM170_HEARTBEAT_INTERVAL", "not-a-number")
    assert make(None, pass_arg=False).heartbeat_interval == 12.0
    monkeypatch.setenv("KM170_HEARTBEAT_INTERVAL", "15")
    assert make(0.25).heartbeat_interval == 10.0
    monkeypatch.delenv("KM170_HEARTBEAT_INTERVAL", raising=False)


def test_heartbeat_refreshes_last_heartbeat_and_counts(tmp_path):
    async def scenario():
        async with _mock_camera(history_count=0, include_non_images=False) as mock:
            svc, cfg, hist, _ = _build_service(tmp_path, port=mock.port, heartbeat_interval=0.25)
            # 构造参数 0.25s 会被 clamp 到 10s（camera_service.py:42-44, 55-76），
            # 构造路径无法得到快速心跳；为在总预算内验证心跳循环本身，显式覆盖公开属性。
            assert svc.heartbeat_interval == 10.0, "0.25s 应被 clamp 到 10s 下限"
            svc.heartbeat_interval = 0.25
            ws = FakeWS("hb")
            await svc.add_client(ws)
            try:
                await svc.start()
                snap = await _wait_sync_done(svc, expected_photos=0, timeout=8.0, desc="心跳场景连接并完成空同步")
                assert snap["status"]["last_heartbeat"] is None
                assert mock.get_device_info_count == 0, "连接阶段不应调用 GetDeviceInfo"

                await _wait_until(
                    lambda: svc.get_status()["last_heartbeat"] is not None and mock.get_device_info_count >= 1,
                    timeout=3.0,
                    desc="首次心跳更新 last_heartbeat 并计数",
                )
                st1 = svc.get_status()
                hb1 = st1["last_heartbeat"]
                count1 = mock.get_device_info_count
                assert hb1 and st1["state"] == "connected"
                connected_at = st1["connected_at"]
                dt1 = datetime.fromisoformat(hb1)
                assert dt1.tzinfo is not None

                await _wait_until(
                    lambda: svc.get_status()["last_heartbeat"] not in (None, hb1)
                    and mock.get_device_info_count >= count1 + 1,
                    timeout=3.0,
                    desc="第二次心跳再次刷新 last_heartbeat 且计数递增",
                )
                st2 = svc.get_status()
                hb2 = st2["last_heartbeat"]
                assert hb2 != hb1 and datetime.fromisoformat(hb2) > dt1
                assert mock.get_device_info_count >= 2
                assert st2["state"] == "connected" and st2["connected_at"] == connected_at
                assert st2["last_error"] is None

                # 心跳成功会广播 status（携带 last_heartbeat），但不写日志（避免刷屏）
                await _wait_until(
                    lambda: any(
                        m.get("type") == "status" and m["data"].get("last_heartbeat") not in (None, "")
                        for m in ws.messages
                    ),
                    timeout=3.0,
                    desc="心跳触发 status 广播",
                )
                assert [x for x in svc.get_logs() if "心跳" in x["message"]] == []
            finally:
                await svc.stop()

    _run(scenario(), timeout=20.0)


def test_heartbeat_real_clamped_interval_is_10s(tmp_path):
    """真实构造路径：0.25s 被 clamp 到 10s，首次心跳确实在约 10s 后发出。"""

    async def scenario():
        async with _mock_camera(history_count=0, include_non_images=False) as mock:
            svc, cfg, hist, _ = _build_service(tmp_path, port=mock.port, heartbeat_interval=0.25)
            assert svc.heartbeat_interval == 10.0
            try:
                t_start = time.monotonic()
                await svc.start()
                snap = await _wait_sync_done(svc, expected_photos=0, timeout=8.0, desc="真实心跳间隔场景连接")
                assert snap["status"]["last_heartbeat"] is None
                assert mock.get_device_info_count == 0
                await _wait_until(
                    lambda: svc.get_status()["last_heartbeat"] is not None and mock.get_device_info_count >= 1,
                    timeout=12.0,
                    desc="按 clamp 后 10s 间隔发出首次心跳",
                )
                elapsed = time.monotonic() - t_start
                assert 9.0 <= elapsed <= 12.5, f"首次心跳间隔异常：{elapsed:.2f}s（期望约 10s）"
                assert svc.get_status()["state"] == "connected"
                assert mock.get_device_info_count == 1
            finally:
                await svc.stop()

    _run(scenario(), timeout=20.0)


# ---------------------------------------------------------------------------
# 5) restart() 在连接中 / 退避中 / 已连接时快速连续调用：不残留任务且最终连上
# ---------------------------------------------------------------------------


def _expected_steady(mock: MockCameraServer) -> Counter:
    expected = Counter(_STEADY_KM_TASKS)
    expected[f"ptpip-event-127.0.0.1:{mock.port}"] = 1
    return expected


def _stable_connected(
    svc: CameraService,
    mock: MockCameraServer,
    *,
    connected_at_not: str | None = None,
    expected_photos: int | None = None,
):
    """判定“最新一代会话已稳定连上”：无待处理 restart（session.stop_event 未置位、无 connect 任务）。"""

    def _ok(snap: dict) -> bool:
        st = snap["status"]
        session = svc._session
        if st["state"] != "connected" or snap["progress"]["phase"] != "done":
            return False
        if st["camera_port"] != mock.port or svc._connect_task is not None:
            return False
        if session is None or session.stop_event.is_set():
            return False
        if connected_at_not is not None and st["connected_at"] in (None, connected_at_not):
            return False
        if expected_photos is not None and len(snap["photos"]) != expected_photos:
            return False
        return True

    return _ok


def test_restart_rapid_while_connecting_no_leftover_tasks(tmp_path):
    """连接中（TCP 已连、PTP/IP 握手无响应）快速连续 restart：旧 connect 回收、不累积、最终连上。"""

    async def scenario():
        async with _silent_tcp_server() as (silent_port, handler_tasks):
            async with _mock_camera(history_count=0, include_non_images=False) as mock:
                svc, cfg, hist, _ = _build_service(tmp_path, port=silent_port)
                try:
                    await svc.start()
                    await _wait_until(
                        lambda: svc.get_status()["state"] == "connecting"
                        and svc._connect_task is not None
                        and not svc._connect_task.done(),
                        timeout=5.0,
                        desc="进入 connect() 握手阶段（连接中）",
                    )
                    first_connect = svc._connect_task
                    assert _km_task_names().get("km170-connect", 0) == 1, _km_task_names()

                    for i in range(5):
                        await svc.restart(f"连接中连续重连 {i}")
                        await asyncio.sleep(0.01)

                    await _wait_until(lambda: first_connect.done(), timeout=3.0, desc="首个 connect 任务被取消回收")
                    names = _km_task_names()
                    assert names.get("km170-connect", 0) <= 1, names
                    assert names.get("km170-connect-wake", 0) <= 1, names
                    assert names.get("km170-supervisor", 0) == 1 and names.get("km170-outbox", 0) == 1, names

                    # 切换到可用 mock 并再 restart：最终连上，只剩稳态任务
                    await cfg.update(camera_ip="127.0.0.1", camera_port=mock.port)
                    await svc.restart("切换到可用相机")
                    snap = await _wait_snapshot(
                        svc,
                        _stable_connected(svc, mock, expected_photos=0),
                        timeout=10.0,
                        desc="连接中连续 restart 后最终连上",
                    )
                    assert snap["status"]["camera_name"] == "Nikon KeyMission 170"
                    assert svc._connect_task is None
                    expected = _expected_steady(mock)
                    await _wait_until(lambda: _km_task_names() == expected, timeout=5.0, desc="仅剩稳态任务")
                    assert all(not t.done() for t in _km_tasks())
                    await _wait_until(lambda: mock.status()["connections"] == 2, timeout=3.0, desc="最终 2 条连接")
                    msgs = [x["message"] for x in svc.get_logs()]
                    for i in range(5):
                        assert any(f"连接中连续重连 {i}" in m for m in msgs), msgs
                finally:
                    await svc.stop()
                await _wait_until(lambda: not _km_tasks(), timeout=2.0, desc="stop 后无 km170/ptpip 任务")
                await _wait_until(lambda: not handler_tasks, timeout=3.0, desc="静默服务器处理任务退出")

        # 静默服务器与模拟相机均已停止：事件循环中排除当前任务应无任何挂起任务
        current = asyncio.current_task()

        def _pending_all():
            return [
                (t.get_name(), getattr(t.get_coro(), "__qualname__", "?"))
                for t in asyncio.all_tasks()
                if t is not current and not t.done()
            ]

        try:
            await _wait_until(
                lambda: not _pending_all(),
                timeout=3.0,
                desc="清理后 asyncio.all_tasks() 无挂起任务（排除当前）",
            )
        except AssertionError as exc:
            raise AssertionError(f"{exc}；残留任务={_pending_all()}") from None
        assert _pending_all() == [], _pending_all()

    _run(scenario(), timeout=25.0)


def test_restart_rapid_while_in_backoff_no_leftover_tasks(tmp_path):
    """退避中（死端口 2s 退避）快速连续 restart：不累积任务，切到可用相机后立即连上。"""

    async def scenario():
        dead = _dead_port()
        async with _mock_camera(history_count=0, include_non_images=False) as mock:
            svc, cfg, hist, _ = _build_service(tmp_path, port=dead)
            try:
                await svc.start()
                await _wait_until(
                    lambda: svc.get_status()["last_error"] is not None
                    and any("连接相机失败" in x["message"] for x in svc.get_logs())
                    and svc._connect_task is None
                    and _km_task_names() == Counter({"km170-outbox": 1, "km170-supervisor": 1}),
                    timeout=5.0,
                    desc="初始连接失败并进入 2s 退避（无 connect 任务）",
                )
                assert svc.get_status()["state"] == "connecting"

                for i in range(5):
                    await svc.restart(f"退避中连续重连 {i}")
                    await asyncio.sleep(0.01)

                names = _km_task_names()
                assert names.get("km170-connect", 0) <= 1, names
                assert names.get("km170-connect-wake", 0) <= 1, names
                assert names.get("km170-supervisor", 0) == 1 and names.get("km170-outbox", 0) == 1, names

                await cfg.update(camera_ip="127.0.0.1", camera_port=mock.port)
                t0 = time.monotonic()
                await svc.restart("退避中切换到可用相机")
                snap = await _wait_snapshot(
                    svc,
                    _stable_connected(svc, mock, expected_photos=0),
                    timeout=3.0,
                    desc="退避中连续 restart 后最终连上",
                )
                elapsed = time.monotonic() - t0
                assert elapsed < 1.8, f"最终 restart 未立即打断退避：耗时 {elapsed:.2f}s"
                assert snap["status"]["last_error"] is None
                assert snap["status"]["camera_name"] == "Nikon KeyMission 170"
                assert svc._connect_task is None
                expected = _expected_steady(mock)
                await _wait_until(lambda: _km_task_names() == expected, timeout=5.0, desc="仅剩稳态任务")
                assert all(not t.done() for t in _km_tasks())
                await _wait_until(lambda: mock.status()["connections"] == 2, timeout=3.0, desc="最终 2 条连接")
                msgs = [x["message"] for x in svc.get_logs()]
                for i in range(5):
                    assert any(f"退避中连续重连 {i}" in m for m in msgs), msgs
            finally:
                await svc.stop()
            await _wait_until(lambda: not _km_tasks(), timeout=2.0, desc="stop 后无 km170/ptpip 任务")

    _run(scenario(), timeout=25.0)


def test_restart_rapid_while_connected_no_leftover_tasks(tmp_path):
    """已连接时快速连续 restart 8 次：旧 worker/心跳/事件任务全部退出，仅剩新稳态任务并最终连上。"""

    async def scenario():
        async with _mock_camera(history_count=1, include_non_images=True) as mock:
            svc, cfg, hist, _ = _build_service(tmp_path, port=mock.port)
            try:
                await svc.start()
                snap0 = await _wait_sync_done(svc, expected_photos=1, timeout=10.0, desc="初始连接并同步 1 张")
                await _wait_until(lambda: mock.status()["connections"] == 2, timeout=3.0, desc="初始 2 条连接")

                old_session = svc._session
                old_worker = svc._worker_task
                old_hb = svc._heartbeat_task
                assert old_session is not None and old_worker is not None and old_hb is not None
                old_client = old_session.client
                old_event_task = old_client._event_task
                assert old_event_task is not None and not old_event_task.done()
                connected0 = snap0["status"]["connected_at"]
                assert connected0

                for i in range(8):
                    await svc.restart(f"已连接连续重连 {i}")
                    if i % 2 == 0:
                        await asyncio.sleep(0.01)

                snap1 = await _wait_snapshot(
                    svc,
                    _stable_connected(svc, mock, connected_at_not=connected0, expected_photos=1),
                    timeout=12.0,
                    desc="已连接时连续 restart 后重新连上并完成同步",
                )
                expected = _expected_steady(mock)
                await _wait_until(lambda: _km_task_names() == expected, timeout=5.0, desc="仅剩稳态任务")
                assert old_worker.done() and old_hb.done(), "旧 worker/心跳任务未退出"
                assert old_event_task.done(), "旧事件读取任务未退出"
                assert old_client.is_connected is False and old_client._event_task is None
                assert svc._connect_task is None
                assert svc._session is not None and svc._session is not old_session
                assert svc._worker_task is not None and svc._worker_task is not old_worker
                assert svc._heartbeat_task is not None and svc._heartbeat_task is not old_hb
                assert all(not t.done() for t in _km_tasks())
                await _wait_until(lambda: mock.status()["connections"] == 2, timeout=3.0, desc="最终仅 2 条连接")
                assert snap1["status"]["last_error"] is None
                assert snap1["status"]["camera_name"] == "Nikon KeyMission 170"
                assert [p["filename"] for p in snap1["photos"]] == ["DSCN0001.JPG"]
                restart_logs = [x for x in svc.get_logs() if x["message"].endswith("正在重新连接相机…")]
                assert len(restart_logs) >= 8, len(restart_logs)
            finally:
                await svc.stop()
            await _wait_until(lambda: not _km_tasks(), timeout=2.0, desc="stop 后无 km170/ptpip 任务")

    _run(scenario(), timeout=25.0)


# ---------------------------------------------------------------------------
# 6) stop() 后无挂起任务/套接字（含退避中 / 连接中）
# ---------------------------------------------------------------------------


def test_stop_no_leftover_tasks_or_sockets(tmp_path):
    async def scenario():
        current = asyncio.current_task()
        async with _mock_camera(history_count=1, include_non_images=True) as mock:
            svc, cfg, hist, _ = _build_service(tmp_path, port=mock.port)
            try:
                await svc.start()
                await _wait_sync_done(svc, expected_photos=1, timeout=10.0, desc="stop 测试初始同步")
                await _wait_until(lambda: mock.status()["connections"] == 2, timeout=3.0, desc="建立 2 条连接")

                old_session = svc._session
                old_client = old_session.client
                old_sup = svc._supervisor_task
                old_outbox = svc._outbox_task
                old_worker = svc._worker_task
                old_hb = svc._heartbeat_task
                old_event_task = old_client._event_task
                cmd_writer = old_client._cmd_writer
                ev_writer = old_client._event_writer
                assert cmd_writer is not None and ev_writer is not None
                cmd_transport = cmd_writer.transport
                ev_transport = ev_writer.transport
                assert cmd_transport is not None and ev_transport is not None
                assert not cmd_transport.is_closing() and not ev_transport.is_closing()

                t0 = time.monotonic()
                await svc.stop()
                elapsed = time.monotonic() - t0
                assert elapsed < 5.0, f"stop 耗时过长：{elapsed:.2f}s"

                # 服务引用与对外状态清空
                assert svc._started is False and svc._stopping is False
                assert svc._state == "disconnected"
                for attr in (
                    "_supervisor_task",
                    "_outbox_task",
                    "_connect_task",
                    "_session",
                    "_worker_task",
                    "_heartbeat_task",
                ):
                    assert getattr(svc, attr) is None, f"stop 后 {attr} 未清空"
                st = svc.get_status()
                assert st["state"] == "disconnected" and st["connected_at"] is None and st["camera_name"] is None
                assert st["pending_live"] == 0

                # 旧后台任务全部结束
                for task, label in (
                    (old_sup, "supervisor"),
                    (old_outbox, "outbox"),
                    (old_worker, "worker"),
                    (old_hb, "heartbeat"),
                    (old_event_task, "ptpip-event"),
                ):
                    assert task is not None and task.done(), f"{label} 任务未结束"
                assert old_client.is_connected is False
                assert old_client._cmd_writer is None and old_client._event_writer is None
                assert old_client._event_task is None
                assert old_client._cmd_reader is None and old_client._event_reader is None

                # 套接字已释放：客户端 transport closing、底层 socket 关闭（fd=-1）；mock 侧连接归零
                await _wait_until(lambda: mock.status()["connections"] == 0, timeout=3.0, desc="stop 后 mock 侧连接归零")
                assert cmd_transport.is_closing(), "命令通道 transport 未关闭"
                assert ev_transport.is_closing(), "事件通道 transport 未关闭"
                for transport, label in ((cmd_transport, "命令通道"), (ev_transport, "事件通道")):
                    sock = transport.get_extra_info("socket")
                    if sock is not None:
                        assert sock.fileno() == -1, f"{label}底层套接字仍打开：{sock}"

                # 挂起任务：km170/ptpip 任务全部退出；除 mock 自身 accept 协程外无其他未完成任务
                await _wait_until(lambda: not _km_tasks(), timeout=3.0, desc="stop 后无 km170/ptpip 任务")

                def _non_mock_pending():
                    return [
                        t
                        for t in asyncio.all_tasks()
                        if t is not current
                        and not t.done()
                        and not getattr(t.get_coro(), "__qualname__", "").startswith("IocpProactor.accept")
                    ]

                await _wait_until(lambda: not _non_mock_pending(), timeout=3.0, desc="stop 后无挂起任务（mock accept 除外）")
                assert not _non_mock_pending(), [(t.get_name(), t.get_coro()) for t in _non_mock_pending()]

                # 幂等：再次 stop 不报错、仍无残留
                await svc.stop()
                assert svc._state == "disconnected"
            finally:
                await svc.stop()

        # 模拟相机也停止后：事件循环中排除当前任务已无任何挂起任务
        await _wait_until(
            lambda: not [t for t in asyncio.all_tasks() if t is not current and not t.done()],
            timeout=3.0,
            desc="mock 停止后 asyncio.all_tasks() 无挂起任务（排除当前）",
        )
        leftovers = [
            (t.get_name(), getattr(t.get_coro(), "__qualname__", "?"))
            for t in asyncio.all_tasks()
            if t is not current and not t.done()
        ]
        assert leftovers == [], leftovers

    _run(scenario(), timeout=20.0)


def test_stop_during_backoff_and_connecting_no_leftover_tasks(tmp_path):
    async def scenario():
        current = asyncio.current_task()

        # ---- 退避中 stop：立即打断 2s 退避 ----
        dead = _dead_port()
        svc_b, _, _, _ = _build_service(tmp_path / "backoff", port=dead)
        try:
            await svc_b.start()
            await _wait_until(
                lambda: svc_b.get_status()["state"] == "connecting"
                and svc_b.get_status()["last_error"] is not None
                and any("连接相机失败" in x["message"] for x in svc_b.get_logs())
                and svc_b._connect_task is None
                and _km_task_names() == Counter({"km170-outbox": 1, "km170-supervisor": 1}),
                timeout=5.0,
                desc="死端口连接失败并进入退避",
            )
            t0 = time.monotonic()
            await svc_b.stop()
            elapsed = time.monotonic() - t0
            assert elapsed < 1.5, f"退避中 stop 未立即打断：{elapsed:.2f}s"
            assert svc_b._started is False and svc_b._state == "disconnected"
            for attr in (
                "_supervisor_task",
                "_outbox_task",
                "_connect_task",
                "_session",
                "_worker_task",
                "_heartbeat_task",
            ):
                assert getattr(svc_b, attr) is None, f"退避中 stop 后 {attr} 未清空"
            await _wait_until(lambda: not _km_tasks(), timeout=2.0, desc="退避中 stop 后无 km170/ptpip 任务")
        finally:
            await svc_b.stop()

        # ---- 连接中 stop：TCP 已连但 PTP/IP 握手无响应 ----
        async with _silent_tcp_server() as (silent_port, handler_tasks):
            svc_c, _, _, _ = _build_service(tmp_path / "connecting", port=silent_port)
            try:
                await svc_c.start()
                await _wait_until(
                    lambda: svc_c.get_status()["state"] == "connecting"
                    and svc_c._connect_task is not None
                    and not svc_c._connect_task.done(),
                    timeout=5.0,
                    desc="connect() 握手进行中",
                )
                assert _km_task_names().get("km170-connect", 0) == 1, _km_task_names()
                t0 = time.monotonic()
                await svc_c.stop()
                elapsed = time.monotonic() - t0
                assert elapsed < 3.0, f"连接中 stop 耗时过长：{elapsed:.2f}s"
                assert svc_c._started is False and svc_c._state == "disconnected"
                for attr in (
                    "_supervisor_task",
                    "_outbox_task",
                    "_connect_task",
                    "_session",
                    "_worker_task",
                    "_heartbeat_task",
                ):
                    assert getattr(svc_c, attr) is None, f"连接中 stop 后 {attr} 未清空"
                await _wait_until(lambda: not _km_tasks(), timeout=2.0, desc="连接中 stop 后无 km170/ptpip 任务")
                # 客户端套接字关闭 → 静默服务器侧连接处理任务应自行退出（无套接字泄漏）
                await _wait_until(
                    lambda: not handler_tasks, timeout=3.0, desc="静默服务器连接处理退出（客户端套接字已关闭）"
                )
            finally:
                await svc_c.stop()

        await _wait_until(
            lambda: not [t for t in asyncio.all_tasks() if t is not current and not t.done()],
            timeout=3.0,
            desc="两种 stop 清理后 asyncio.all_tasks() 无挂起任务（排除当前）",
        )

    _run(scenario(), timeout=20.0)


# ---------------------------------------------------------------------------
# 7) add_client 假 WS 首包收 snapshot（启动前/同步完成后）与后续广播
# ---------------------------------------------------------------------------


def test_add_client_fake_ws_receives_snapshot(tmp_path):
    async def scenario():
        async with _mock_camera(history_count=1, include_non_images=False) as mock:
            svc, cfg, hist, _ = _build_service(tmp_path, port=mock.port)
            ws0 = FakeWS("ws0")
            try:
                # 启动前登记：直接收到 snapshot（此时状态 disconnected）
                await svc.add_client(ws0)
                assert len(ws0.messages) == 1 and ws0.messages[0]["type"] == "snapshot"
                snap0 = ws0.messages[0]["data"]
                assert set(snap0) == {"status", "progress", "photos", "config", "logs"}
                assert snap0["status"]["state"] == "disconnected"
                assert (snap0["status"]["camera_ip"], snap0["status"]["camera_port"]) == ("127.0.0.1", mock.port)
                assert snap0["config"] == cfg.public_config()
                assert snap0["photos"] == [] and snap0["logs"] == []
                assert snap0["progress"]["phase"] == "idle"

                await svc.start()
                await _wait_sync_done(svc, expected_photos=1, timeout=10.0, desc="WS 场景同步完成")
                # snapshot 永远是第一条消息，广播按队列随后到达
                assert ws0.messages[0]["type"] == "snapshot"
                await _wait_until(
                    lambda: any(
                        m.get("type") == "photo_added" and m["data"].get("filename") == "DSCN0001.JPG"
                        for m in ws0.messages
                    ),
                    timeout=3.0,
                    desc="ws0 收到 photo_added 广播",
                )
                types = {m["type"] for m in ws0.messages}
                assert {"snapshot", "status", "progress", "log", "photo_added"} <= types, types
                st_conn = next(
                    m for m in ws0.messages if m.get("type") == "status" and m["data"]["state"] == "connected"
                )
                assert (st_conn["data"]["camera_ip"], st_conn["data"]["camera_port"]) == ("127.0.0.1", mock.port)
                assert st_conn["data"]["camera_name"] == "Nikon KeyMission 170"

                # 同步完成后新接入的客户端：snapshot 反映最新状态（connected + photos + logs）
                ws1 = FakeWS("ws1")
                await svc.add_client(ws1)
                assert ws1.messages[0]["type"] == "snapshot", [m.get("type") for m in ws1.messages]
                snap1 = ws1.messages[0]["data"]
                assert snap1["status"]["state"] == "connected"
                assert snap1["status"]["camera_name"] == "Nikon KeyMission 170"
                assert [p["filename"] for p in snap1["photos"]] == ["DSCN0001.JPG"]
                assert snap1["config"]["camera_port"] == mock.port
                assert snap1["logs"]
                assert snap1["status"]["connected_at"] is not None

                # 广播并发送：移除 ws0 后它不再收到新事件，ws1 正常收到
                await svc.remove_client(ws0)
                svc.emit("custom_event", {"seq": 1})
                await _wait_until(
                    lambda: any(m.get("type") == "custom_event" and m["data"] == {"seq": 1} for m in ws1.messages),
                    timeout=3.0,
                    desc="ws1 收到自定义广播",
                )
                await asyncio.sleep(0.05)
                assert not any(m.get("type") == "custom_event" for m in ws0.messages)

                # snapshot 发送即失败的客户端不残留
                dead_ws = FakeWS("dead", fail_after=0)
                await svc.add_client(dead_ws)
                assert dead_ws.failures == 1 and dead_ws not in svc._clients
                assert ws1 in svc._clients
            finally:
                await svc.stop()
            await _wait_until(lambda: not _km_tasks(), timeout=2.0, desc="stop 后无 km170/ptpip 任务")

    _run(scenario(), timeout=20.0)


# ---------------------------------------------------------------------------
# 8) emit 无客户端不阻塞；队列满也不阻塞（丢最旧）
# ---------------------------------------------------------------------------


def test_emit_without_clients_does_not_block(tmp_path):
    async def scenario():
        data_dir = tmp_path / "data"
        cfg = ConfigStore(data_dir)
        hist = HistoryStore(cfg)
        svc = CameraService(cfg, hist, heartbeat_interval=12.0)
        try:
            assert svc._clients == {}
            assert svc._outbox.qsize() == 0

            # 无客户端：emit 静默丢弃，立即返回且不入队
            t0 = time.monotonic()
            for i in range(3000):
                svc.emit("status", {"i": i, "payload": "x" * 64})
            elapsed = time.monotonic() - t0
            assert elapsed < 0.5, f"无客户端 emit 耗时过长：{elapsed:.3f}s"
            assert svc._outbox.qsize() == 0, "无客户端时不应入队"
            await svc.publish_config()
            assert svc._outbox.qsize() == 0

            # add_log 在无客户端时同样只进日志环（保留最近 100 条），不入队不阻塞
            t1 = time.monotonic()
            for i in range(120):
                svc.add_log("info", f"msg-{i}")
            assert time.monotonic() - t1 < 1.0
            logs = svc.get_logs()
            assert len(logs) == 100 and logs[0]["message"] == "msg-20" and logs[-1]["message"] == "msg-119"
            assert svc._outbox.qsize() == 0

            # 有客户端但 outbox 未启动（无消费者）：队列满时丢最旧、绝不阻塞
            ws = FakeWS("slow")
            await svc.add_client(ws)
            assert svc._outbox.qsize() == 0
            t2 = time.monotonic()
            for i in range(2600):
                svc.emit("status", {"i": i})
            elapsed2 = time.monotonic() - t2
            assert elapsed2 < 0.5, f"队列满时 emit 阻塞：{elapsed2:.3f}s"
            assert svc._outbox.qsize() == svc._outbox.maxsize == 2000
            remaining = []
            while not svc._outbox.empty():
                remaining.append(svc._outbox.get_nowait())
            assert len(remaining) == 2000
            assert remaining[0] == {"type": "status", "data": {"i": 600}}
            assert remaining[-1] == {"type": "status", "data": {"i": 2599}}
            await svc.remove_client(ws)
            assert svc._outbox.qsize() == 0
        finally:
            await svc.stop()

        # 已启动但无客户端（指向死端口，不连接相机）：emit 同样不阻塞、不积压
        dead = _dead_port()
        svc2, _, _, _ = _build_service(tmp_path / "started", port=dead)
        try:
            await svc2.start()
            await _wait_until(
                lambda: svc2.get_status()["last_error"] is not None, timeout=5.0, desc="死端口连接失败（进入退避）"
            )
            t3 = time.monotonic()
            for i in range(2000):
                svc2.emit("status", {"i": i})
            elapsed3 = time.monotonic() - t3
            assert elapsed3 < 0.5, f"已启动无客户端 emit 耗时过长：{elapsed3:.3f}s"
            assert svc2._outbox.qsize() == 0
        finally:
            await svc2.stop()
        await _wait_until(lambda: not _km_tasks(), timeout=2.0, desc="stop 后无 km170/ptpip 任务")

    _run(scenario(), timeout=20.0)


# ---------------------------------------------------------------------------
# 9) 生命周期并发：慢清理期间 stop（F2）/ 并发 start（B8）/ stop+start 风暴（F3）
# ---------------------------------------------------------------------------


def test_start_cleanup_race_stop_cleans_up_without_background_tasks(tmp_path, monkeypatch):
    """F2：start() 清理 .part 期间并发 stop()：stop 等待 start 完成并完整回收，不留任务/连接。"""
    cleanup_calls: list[str] = []

    def slow_cleanup(root):
        cleanup_calls.append(str(root))
        time.sleep(0.5)
        return 0

    monkeypatch.setattr(camera_service, "cleanup_stale_part_files", slow_cleanup)

    async def scenario():
        async with _mock_camera(history_count=1, include_non_images=False) as mock:
            svc, cfg, hist, _ = _build_service(tmp_path, port=mock.port)
            try:
                t = asyncio.create_task(svc.start())
                await asyncio.sleep(0.1)
                # start 仍停在慢清理的 await（已置 _started），outbox/supervisor 尚未创建
                assert not t.done() and cleanup_calls, "start 未进入清理阶段"
                assert svc._outbox_task is None and svc._supervisor_task is None

                t0 = time.monotonic()
                await svc.stop()
                stop_elapsed = time.monotonic() - t0
                # stop 必须等 start 的清理与建任务完成后再完整停止，而不是提前返回
                assert stop_elapsed >= 0.25, f"stop 未等待 start 清理完成：{stop_elapsed:.2f}s"
                await t
                await asyncio.sleep(0.2)

                assert svc._started is False and svc._stopping is False
                assert svc._outbox_task is None and svc._supervisor_task is None
                assert svc.get_status()["state"] == "disconnected", svc.get_status()
                assert _km_tasks() == [], _km_task_names()
                assert mock.status()["connections"] == 0, mock.status()
            finally:
                await svc.stop()
            await _wait_until(lambda: not _km_tasks(), timeout=2.0, desc="F2 stop 后无 km170/ptpip 任务")

    _run(scenario(), timeout=15.0)


def test_concurrent_second_start_waits_for_initialization(tmp_path, monkeypatch):
    """B8：慢清理期间并发第二次 start()：等首次初始化完成后再返回，outbox/supervisor 各恰好 1 个。"""
    cleanup_calls: list[str] = []

    def slow_cleanup(root):
        cleanup_calls.append(str(root))
        time.sleep(0.5)
        return 0

    monkeypatch.setattr(camera_service, "cleanup_stale_part_files", slow_cleanup)

    async def scenario():
        dead = _dead_port()
        svc, cfg, hist, _ = _build_service(tmp_path, port=dead)
        try:
            t1 = asyncio.create_task(svc.start())
            await _wait_until(lambda: bool(cleanup_calls), timeout=2.0, desc="首次 start 进入慢清理")
            assert not t1.done() and svc._outbox_task is None and svc._supervisor_task is None

            t2 = asyncio.create_task(svc.start())
            await t2
            # 第二次 start 返回时首次初始化已完成：任务已创建且 t1 已结束
            assert t1.done(), "第二次 start 返回时首次 start 尚未完成"
            assert svc._outbox_task is not None and not svc._outbox_task.done()
            assert svc._supervisor_task is not None and not svc._supervisor_task.done()
            await t1
            assert len(cleanup_calls) == 1, cleanup_calls

            # 死端口快速失败进入退避：稳态仅剩 outbox + supervisor 各 1 个
            await _wait_until(
                lambda: _km_task_names() == Counter({"km170-outbox": 1, "km170-supervisor": 1}),
                timeout=5.0,
                desc="并发 start 后稳态任务恰好 outbox/supervisor 各 1 个",
            )
            assert _km_task_names() == Counter({"km170-outbox": 1, "km170-supervisor": 1})
        finally:
            await svc.stop()
        await _wait_until(lambda: not _km_tasks(), timeout=2.0, desc="B8 stop 后无 km170/ptpip 任务")
        assert svc._started is False and svc._stopping is False
        assert svc._outbox_task is None and svc._supervisor_task is None
        assert svc.get_status()["state"] == "disconnected"

    _run(scenario(), timeout=15.0)


def test_stop_start_storm_no_leak_or_cross_generation_teardown(tmp_path):
    """F3：已连接后多轮并发 stop/start（两种加锁顺序）：不跨代拆会话、不泄漏 outbox，最终 stop 干净。"""
    async def scenario():
        async with _mock_camera(history_count=1, include_non_images=False) as mock:
            svc, cfg, hist, _ = _build_service(tmp_path, port=mock.port)
            try:
                await svc.start()
                await _wait_sync_done(svc, expected_photos=1, timeout=10.0, desc="F3 初始同步完成")
                await _wait_until(lambda: mock.status()["connections"] == 2, timeout=3.0, desc="F3 初始 2 条连接")

                # 交替两种并发顺序：stop 先拿锁 → 结束于运行中；start 先拿锁 → 结束于已停止
                for i in range(6):
                    if i % 2 == 0:
                        await asyncio.gather(svc.stop(), svc.start())
                    else:
                        await asyncio.gather(svc.start(), svc.stop())
                    names = _km_task_names()
                    assert names.get("km170-outbox", 0) <= 1, names
                    assert names.get("km170-supervisor", 0) <= 1, names
                    await asyncio.sleep(0.05)

                # 风暴后再正常启动：确认无孤儿 outbox 抢队列，服务仍可完整连接并同步
                await svc.start()
                snap = await _wait_sync_done(svc, expected_photos=1, timeout=10.0, desc="F3 风暴后重新连接同步")
                assert snap["status"]["state"] == "connected"
                names = _km_task_names()
                assert names.get("km170-outbox", 0) == 1 and names.get("km170-supervisor", 0) == 1, names

                # 最终 stop：outbox/supervisor 全部清空，状态 disconnected，mock 连接归零
                await svc.stop()
                assert svc._started is False and svc._stopping is False
                assert svc._outbox_task is None and svc._supervisor_task is None
                assert svc.get_status()["state"] == "disconnected", svc.get_status()
                await _wait_until(lambda: not _km_tasks(), timeout=3.0, desc="F3 最终 stop 后无 km170/ptpip 任务")
                assert _km_task_names().get("km170-outbox", 0) == 0, _km_task_names()
                await _wait_until(lambda: mock.status()["connections"] == 0, timeout=5.0, desc="F3 最终 mock 连接归零")
            finally:
                await svc.stop()
            await _wait_until(lambda: not _km_tasks(), timeout=2.0, desc="F3 清理后无 km170/ptpip 任务")

    _run(scenario(), timeout=40.0)


# ---------------------------------------------------------------------------
# 10) 引擎审查修复回归：F1 / F5 / F6 / B1 / B6 / X-3
# ---------------------------------------------------------------------------


def test_f1_ptp_data_error_skips_bad_handle_without_reconnect(tmp_path, monkeypatch):
    """F1：坏句柄短 ObjectInfo（PtpDataError）只记 warning 并跳过；其余照片入库，会话不断开不重连。"""
    orig_get_object_info = ptpip.PtpIpClient.get_object_info
    orig_connect = ptpip.PtpIpClient.connect
    bad_handles: set[int] = set()
    connect_calls: list[int] = []

    async def flaky_get_object_info(self, handle):
        if int(handle) in bad_handles:
            # 复用生产解析路径：短数据抛出 PtpDataError
            ptpip.unpack_object_info(b"\x00" * 10)
        return await orig_get_object_info(self, handle)

    async def counting_connect(self):
        connect_calls.append(1)
        return await orig_connect(self)

    monkeypatch.setattr(ptpip.PtpIpClient, "get_object_info", flaky_get_object_info)
    monkeypatch.setattr(ptpip.PtpIpClient, "connect", counting_connect)

    async def scenario():
        async with _mock_camera(history_count=3, include_non_images=False) as mock:
            objects = mock.list_objects()
            assert [o["handle"] for o in objects] == [1, 2, 3]
            bad_enum = objects[1]["handle"]       # 枚举阶段的坏句柄
            bad_live = objects[-1]["handle"] + 1  # 下一次新拍的句柄也已“损坏”
            bad_handles.update({bad_enum, bad_live})
            svc, cfg, hist, _ = _build_service(tmp_path, port=mock.port)
            try:
                await svc.start()
                snap = await _wait_sync_done(svc, expected_photos=2, timeout=10.0, desc="F1 其余 2 张入库")
                expected_names = sorted(o["filename"] for o in objects if o["handle"] != bad_enum)
                assert sorted(p["filename"] for p in snap["photos"]) == expected_names
                assert svc.get_status()["state"] == "connected"
                assert mock.status()["connections"] == 2
                assert len(connect_calls) == 1, "坏句柄不应触发重连"
                assert mock._next_connection_number == 1  # 仅建立过 1 次命令通道（1 个会话）

                logs = svc.get_logs()
                assert any(
                    x["level"] == "warning"
                    and "读取相机对象信息失败" in x["message"]
                    and f"handle={bad_enum}" in x["message"]
                    for x in logs
                ), logs
                assert any("GetObjectInfo 数据过短" in x["message"] for x in logs), logs
                assert not any("网络异常" in x["message"] or "相机连接断开" in x["message"] for x in logs), logs

                # live 路径：坏句柄同样只 warning，不断开、不重连
                missed = await mock.capture()
                assert missed["handle"] == bad_live
                await _wait_until(
                    lambda: any(
                        x["level"] == "warning"
                        and "读取新拍照片信息失败" in x["message"]
                        and f"handle={bad_live}" in x["message"]
                        for x in svc.get_logs()
                    ),
                    timeout=5.0,
                    desc="live 坏句柄记 warning",
                )
                await asyncio.sleep(0.1)
                assert svc.get_status()["state"] == "connected"
                assert mock.status()["connections"] == 2
                assert len(connect_calls) == 1, "live 坏句柄不应触发重连"
                assert mock._next_connection_number == 1
                assert not any(p["filename"] == missed["filename"] for p in hist.list_active_public())

                # 坏句柄之后的新拍仍能正常入库（worker 未退出）
                good_live = await mock.capture()
                assert good_live["handle"] == bad_live + 1
                snap2 = await _wait_snapshot(
                    svc,
                    lambda s: s["status"]["state"] == "connected"
                    and len(s["photos"]) == 3
                    and any(p["filename"] == good_live["filename"] for p in s["photos"]),
                    timeout=5.0,
                    desc="坏句柄之后的新拍仍正常入库",
                )
                assert len(snap2["photos"]) == 3
                assert len(connect_calls) == 1
                assert mock.status()["connections"] == 2
                assert sum(1 for x in svc.get_logs() if "已连接相机" in x["message"]) == 1
            finally:
                await svc.stop()

    _run(scenario(), timeout=25.0)


def test_f5_history_add_failure_cleans_orphans_and_reconnect_uses_base_name(tmp_path, monkeypatch):
    """F5：入库存盘失败时清理已改名的原图/缩略图；解除故障重连后以基础文件名入库，无 _1 重复。"""
    real_atomic_write = storage_mod.atomic_write_json
    fail_state = {"pending": 1, "failures": 0}

    def flaky_atomic_write_json(path, data):
        if Path(path).name == "synced_history.json" and fail_state["pending"] > 0:
            fail_state["pending"] -= 1
            fail_state["failures"] += 1
            raise OSError("模拟磁盘写入失败")
        return real_atomic_write(path, data)

    monkeypatch.setattr(storage_mod, "atomic_write_json", flaky_atomic_write_json)

    async def scenario():
        async with _mock_camera(history_count=2, include_non_images=False) as mock:
            objects = mock.list_objects()
            svc, cfg, hist, backup_dir = _build_service(tmp_path, port=mock.port)
            try:
                await svc.start()
                # 倒序下载（最新句柄优先）：最高句柄先入库 → 首次写盘失败；另一张随后成功
                snap0 = await _wait_sync_done(svc, expected_photos=1, timeout=10.0, desc="F5 1 张成功 1 张失败")
                assert fail_state["failures"] == 1
                ok_name = snap0["photos"][0]["filename"]
                failed_obj = next(o for o in objects if o["filename"] != ok_name)
                ok_obj = next(o for o in objects if o["filename"] == ok_name)
                failed_pid = hist.make_id(failed_obj["filename"], failed_obj["size"], failed_obj["capture_date"])
                ok_pid = hist.make_id(ok_obj["filename"], ok_obj["size"], ok_obj["capture_date"])

                # 失败照片：无记录、无原图、无缩略图、无 .part；目录里只剩成功那张
                assert not hist.has(failed_pid) and hist.has(ok_pid)
                assert _backup_files(backup_dir) == [ok_name], _backup_files(backup_dir)
                assert _thumb_files(hist) == [f"{ok_pid}.jpg"], _thumb_files(hist)
                assert not (hist.thumbs_dir / f"{failed_pid}.jpg").exists()
                errs = [x["message"] for x in svc.get_logs() if x["level"] == "error"]
                assert len(errs) == 1 and failed_obj["filename"] in errs[0], errs

                # 解除故障并强制断线重连：失败照片重新下载为基础文件名，不产生 _1 重复
                dropped = await mock.drop_connections()
                assert dropped >= 2
                snap1 = await _wait_snapshot(
                    svc,
                    lambda s: s["status"]["state"] == "connected"
                    and s["progress"]["phase"] == "done"
                    and len(s["photos"]) == 2
                    and any(p["filename"] == failed_obj["filename"] for p in s["photos"]),
                    timeout=15.0,
                    desc="F5 解除故障重连后补齐失败照片",
                )
                assert len(snap1["photos"]) == 2
                expected_files = sorted([ok_obj["filename"], failed_obj["filename"]])
                assert _backup_files(backup_dir) == expected_files, _backup_files(backup_dir)
                assert not any("_1" in name for name in _backup_files(backup_dir))
                assert _thumb_files(hist) == sorted([f"{ok_pid}.jpg", f"{failed_pid}.jpg"])
                # 内存记录与磁盘记录一致，且均指向基础文件名
                reloaded = HistoryStore(cfg)
                for pid, obj in ((ok_pid, ok_obj), (failed_pid, failed_obj)):
                    rec = hist.get(pid)
                    assert rec is not None and Path(rec["backup_path"]).is_file()
                    assert Path(rec["backup_path"]).name == obj["filename"]
                    assert reloaded.has(pid) and reloaded.get(pid)["backup_path"] == rec["backup_path"]
            finally:
                await svc.stop()

    _run(scenario(), timeout=35.0)


def test_f6_cancel_during_save_or_thumbnail_keeps_files_and_records_consistent(tmp_path, monkeypatch):
    """F6：入库中途取消（慢写盘 / 缩略图期间 restart）后，备份文件、内存记录与磁盘记录一致且无孤儿。"""
    real_atomic_write = storage_mod.atomic_write_json
    real_generate_thumbnail = HistoryStore.generate_thumbnail
    write_entered = threading.Event()
    write_release = threading.Event()
    gate_state = {"slow": True}

    def slow_atomic_write_json(path, data):
        if gate_state["slow"] and Path(path).name == "synced_history.json":
            write_entered.set()
            write_release.wait(timeout=10.0)
        return real_atomic_write(path, data)

    monkeypatch.setattr(storage_mod, "atomic_write_json", slow_atomic_write_json)

    async def scenario():
        # ---- 1) 慢写盘期间 stop：取消时写入已成功落盘 → 保留原图/缩略图与内存记录，三者一致 ----
        async with _mock_camera(history_count=1, include_non_images=False) as mock:
            obj = mock.list_objects()[0]
            svc, cfg, hist, backup_dir = _build_service(tmp_path / "slow-save", port=mock.port)
            try:
                await svc.start()
                await _wait_until(lambda: write_entered.is_set(), timeout=10.0, desc="进入慢写盘")
                pid = hist.make_id(obj["filename"], obj["size"], obj["capture_date"])
                assert hist.has(pid), "写盘进行中记录应已在内存"
                assert _backup_files(backup_dir) == [obj["filename"]], "写盘时原图已改名落盘"

                stop_task = asyncio.create_task(svc.stop())
                await asyncio.sleep(0.1)  # 让 stop 取消 worker，worker 等待写盘线程结束
                write_release.set()
                await asyncio.wait_for(stop_task, timeout=8.0)
            finally:
                write_release.set()
                await svc.stop()

            # 备份文件存在 ⇔ 内存记录存在 ⇔ 磁盘记录存在，且无 .part/缩略图孤儿
            assert svc._state == "disconnected"
            assert _backup_files(backup_dir) == [obj["filename"]], _backup_files(backup_dir)
            assert _thumb_files(hist) == [f"{pid}.jpg"], _thumb_files(hist)
            assert hist.has(pid)
            reloaded = HistoryStore(cfg)
            assert reloaded.has(pid)
            assert reloaded.get(pid)["backup_path"] == hist.get(pid)["backup_path"]
            assert Path(hist.get(pid)["backup_path"]).read_bytes() == mock.snapshot_object_bytes(obj["handle"])

        # ---- 2) 缩略图期间 restart 取消（尚未改名）：清理 .part/缩略图，重连后以基础名入库无 _1 ----
        gate_state["slow"] = False
        write_entered.clear()
        thumb_gate = {"armed": True}
        thumb_entered = asyncio.Event()
        thumb_release = asyncio.Event()

        async def gated_generate_thumbnail(self, source_path, photo_id):
            if thumb_gate["armed"]:
                thumb_gate["armed"] = False
                thumb_entered.set()
                await thumb_release.wait()
            return await real_generate_thumbnail(self, source_path, photo_id)

        monkeypatch.setattr(HistoryStore, "generate_thumbnail", gated_generate_thumbnail)

        async with _mock_camera(history_count=1, include_non_images=False) as mock2:
            obj2 = mock2.list_objects()[0]
            svc2, cfg2, hist2, backup2 = _build_service(tmp_path / "thumb-cancel", port=mock2.port)
            try:
                await svc2.start()
                await asyncio.wait_for(thumb_entered.wait(), timeout=10.0)
                # 此时尚未改名：只应有 .part，备份目录无正式文件，history 无记录
                assert _backup_files(backup2) == [obj2["filename"] + ".part"], _backup_files(backup2)
                assert hist2.all_items() == []

                await svc2.restart("缩略图生成期间重连")
                snap = await _wait_snapshot(
                    svc2,
                    lambda s: s["status"]["state"] == "connected"
                    and s["progress"]["phase"] == "done"
                    and len(s["photos"]) == 1,
                    timeout=12.0,
                    desc="缩略图期间取消后重连补齐",
                )
                assert [p["filename"] for p in snap["photos"]] == [obj2["filename"]]
                assert _backup_files(backup2) == [obj2["filename"]], _backup_files(backup2)
                assert not any("_1" in name for name in _backup_files(backup2))
                pid2 = snap["photos"][0]["id"]
                assert _thumb_files(hist2) == [f"{pid2}.jpg"], _thumb_files(hist2)
                assert hist2.has(pid2) and HistoryStore(cfg2).has(pid2)
            finally:
                thumb_release.set()
                await svc2.stop()

    _run(scenario(), timeout=45.0)


def test_b1_outbox_burst_drops_oldest_and_keeps_healthy_client_while_slow_times_out(tmp_path, monkeypatch):
    """B1：同 tick 连续 emit 600 条（>512）时健康客户端不被移除并收齐消息；发送超时的慢客户端仍被移除。"""
    monkeypatch.setattr(camera_service, "WS_SEND_TIMEOUT", 1.5)

    async def scenario():
        async with _mock_camera(history_count=0, include_non_images=False) as mock:
            svc, cfg, hist, _ = _build_service(tmp_path, port=mock.port)
            try:
                await svc.start()
                await _wait_sync_done(svc, expected_photos=0, timeout=10.0, desc="B1 空同步完成")
                good = FakeWS("good")
                slow = BlockingFakeWS("slow")
                await svc.add_client(good)
                await svc.add_client(slow)
                assert set(svc._clients) == {good, slow}

                # 先发一条让慢客户端卡在第一条广播发送上
                svc.emit("log", {"time": "x", "level": "info", "message": "B1-m0"})
                await asyncio.wait_for(slow.entered_block.wait(), timeout=3.0)
                await _wait_until(
                    lambda: any(
                        m["type"] == "log" and m["data"].get("message") == "B1-m0" for m in good.messages
                    ),
                    timeout=3.0,
                    desc="健康客户端收到先导消息",
                )

                # 同一 tick 同步 emit 600 条（超过单客户端队列上限 512）
                total = 600
                for i in range(total):
                    svc.emit("burst", {"i": i})

                await _wait_until(
                    lambda: len([m for m in good.messages if m["type"] == "burst"]) == total,
                    timeout=5.0,
                    desc="健康客户端收到全部 600 条突发广播",
                )
                burst_seq = [m["data"]["i"] for m in good.messages if m["type"] == "burst"]
                assert burst_seq == list(range(total)), burst_seq[:5]
                # 队列满时丢最旧保留最新，不直接移除连接
                assert good in svc._clients and slow in svc._clients, "队列积压不应移除任何连接"
                slow_conn = svc._clients[slow]
                queued = []
                while not slow_conn.queue.empty():
                    queued.append(slow_conn.queue.get_nowait())
                assert len(queued) == camera_service.WS_CLIENT_QUEUE_MAX
                assert queued[0] == {"type": "burst", "data": {"i": total - camera_service.WS_CLIENT_QUEUE_MAX}}
                assert queued[-1] == {"type": "burst", "data": {"i": total - 1}}

                # 真正卡死的慢客户端仍由发送超时移除，且不影响健康客户端
                await _wait_until(lambda: slow not in svc._clients, timeout=4.0, desc="慢客户端发送超时被移除")
                assert good in svc._clients
                assert slow.attempts == 2  # snapshot + 阻塞中的第一条广播
                svc.emit("log", {"time": "x", "level": "info", "message": "B1-m4"})
                await _wait_until(
                    lambda: any(
                        m["type"] == "log" and m["data"].get("message") == "B1-m4" for m in good.messages
                    ),
                    timeout=3.0,
                    desc="慢客户端移除后健康客户端继续收到新广播",
                )
                assert good in svc._clients
            finally:
                await svc.stop()
        await _wait_until(lambda: not _km_tasks(), timeout=2.0, desc="B1 stop 后无 km170/ptpip 任务")

    _run(scenario(), timeout=25.0)


def test_b6_last_heartbeat_cleared_on_stop_and_disconnect(tmp_path):
    """B6：连接并心跳成功后 stop() 或断线时 last_heartbeat 清空为 None（status 与 snapshot 一致）。"""

    async def scenario():
        async with _mock_camera(history_count=0, include_non_images=False) as mock:
            svc, cfg, hist, _ = _build_service(tmp_path, port=mock.port, heartbeat_interval=0.25)
            svc.heartbeat_interval = 0.25  # 构造参数被 clamp 到 10s，测试内显式覆盖以便快速心跳
            try:
                await svc.start()
                await _wait_sync_done(svc, expected_photos=0, timeout=8.0, desc="B6 首次连接")
                await _wait_until(
                    lambda: svc.get_status()["last_heartbeat"] is not None,
                    timeout=3.0,
                    desc="首次心跳刷新 last_heartbeat",
                )
                assert svc.get_status()["last_heartbeat"] is not None

                # stop 后 last_heartbeat 清空
                await svc.stop()
                assert svc.get_status()["last_heartbeat"] is None, svc.get_status()
                assert svc.get_snapshot()["status"]["last_heartbeat"] is None
                await _wait_until(lambda: not _km_tasks(), timeout=2.0, desc="B6 stop 后无 km170/ptpip 任务")

                # 重新启动并心跳成功后强制断线：reconnecting 的 last_heartbeat 为 None
                await svc.start()
                await _wait_sync_done(svc, expected_photos=0, timeout=8.0, desc="B6 重新连接")
                await _wait_until(
                    lambda: svc.get_status()["last_heartbeat"] is not None,
                    timeout=3.0,
                    desc="重连后心跳刷新 last_heartbeat",
                )
                hb1 = svc.get_status()["last_heartbeat"]
                assert hb1 is not None and mock.get_device_info_count >= 2

                dropped = await mock.drop_connections()
                assert dropped >= 2
                await _wait_until(
                    lambda: svc.get_status()["state"] == "reconnecting",
                    timeout=3.0,
                    desc="断线后进入 reconnecting",
                )
                st_down = svc.get_status()
                assert st_down["last_heartbeat"] is None, st_down
                assert svc.get_snapshot()["status"]["last_heartbeat"] is None
                assert st_down["camera_name"] is None and st_down["connected_at"] is None
                assert any("相机连接断开" in x["message"] for x in svc.get_logs())

                # 自动重连后心跳恢复刷新
                await _wait_until(
                    lambda: svc.get_status()["state"] == "connected"
                    and svc.get_status()["last_heartbeat"] not in (None, hb1),
                    timeout=12.0,
                    desc="重连后心跳恢复刷新",
                )
            finally:
                await svc.stop()
            assert svc.get_status()["last_heartbeat"] is None

    _run(scenario(), timeout=35.0)


def test_x3_drop_client_closes_websocket_on_failure_timeout_and_remove(tmp_path, monkeypatch):
    """X-3：被移除的客户端连接会被主动关闭（add_client 失败 / 发送超时 / remove_client），假 WS 不抛错。"""
    monkeypatch.setattr(camera_service, "WS_SEND_TIMEOUT", 0.4)

    async def scenario():
        async with _mock_camera(history_count=0, include_non_images=False) as mock:
            svc, cfg, hist, _ = _build_service(tmp_path, port=mock.port)
            try:
                await svc.start()
                await _wait_sync_done(svc, expected_photos=0, timeout=10.0, desc="X-3 空同步完成")

                # 1) snapshot 阶段失败（fail_after=0）→ 移除并 close
                dead = ClosableFakeWS("dead", fail_after=0)
                await svc.add_client(dead)
                assert dead.failures == 1 and dead not in svc._clients
                await asyncio.wait_for(dead.closed.wait(), timeout=2.0)
                assert dead.close_calls == 1

                # 2) 发送超时移除 → close
                slow = BlockingFakeWS("slow-timeout")
                slow_close_calls: list[int] = []
                slow_closed = asyncio.Event()

                async def slow_close():
                    slow_close_calls.append(1)
                    slow_closed.set()

                slow.close = slow_close
                await svc.add_client(slow)
                svc.emit("log", {"time": "x", "level": "info", "message": "X3-m1"})
                await asyncio.wait_for(slow.entered_block.wait(), timeout=2.0)
                await _wait_until(lambda: slow not in svc._clients, timeout=3.0, desc="发送超时移除慢客户端")
                await asyncio.wait_for(slow_closed.wait(), timeout=2.0)
                assert len(slow_close_calls) == 1

                # 3) remove_client（WS 端点断开路径）→ 主动 close；重复移除不重复 close
                ws = ClosableFakeWS("removed")
                await svc.add_client(ws)
                await svc.remove_client(ws)
                await asyncio.wait_for(ws.closed.wait(), timeout=2.0)
                assert ws.close_calls == 1
                await svc.remove_client(ws)
                await asyncio.sleep(0.05)
                assert ws.close_calls == 1

                # 4) close 抛错 / 同步 close / 无 close 的假对象均不抛错
                class RaisingCloseWS(ClosableFakeWS):
                    async def close(self):
                        self.close_calls += 1
                        raise RuntimeError("已关闭")

                class SyncCloseWS(FakeWS):
                    def __init__(self, name: str = "sync"):
                        super().__init__(name)
                        self.close_calls = 0

                    def close(self):
                        self.close_calls += 1

                raising = RaisingCloseWS("raising")
                await svc.add_client(raising)
                await svc.remove_client(raising)
                sync_ws = SyncCloseWS("sync")
                await svc.add_client(sync_ws)
                await svc.remove_client(sync_ws)
                await asyncio.sleep(0.05)
                assert raising.close_calls == 1 and sync_ws.close_calls == 1
                plain = FakeWS("plain-no-close")
                await svc.add_client(plain)
                await svc.remove_client(plain)

                # 5) close 挂起时 stop() 取消/等待关闭任务，不残留且任务名不影响 _km_tasks 统计
                hanging = ClosableFakeWS("hanging", close_delay=5.0)
                await svc.add_client(hanging)
                await svc.remove_client(hanging)
                await _wait_until(lambda: hanging.close_calls == 1, timeout=2.0, desc="挂起的 close 已启动")
                pending = [t for t in svc._ws_close_tasks if not t.done()]
                assert len(pending) == 1 and pending[0].get_name() == "ws-close"
                assert "ws-close" not in _km_task_names()

                t0 = time.monotonic()
                await svc.stop()
                assert time.monotonic() - t0 < 1.5, "stop 应快速取消挂起的关闭任务"
                assert svc._ws_close_tasks == set()
                await _wait_until(lambda: not _km_tasks(), timeout=2.0, desc="stop 后无 km170/ptpip 任务")
            finally:
                await svc.stop()
        await _wait_until(lambda: not _km_tasks(), timeout=2.0, desc="X-3 清理后无 km170/ptpip 任务")

    _run(scenario(), timeout=25.0)


def test_x3_drop_client_without_running_loop_handles_sync_and_async_close(tmp_path):
    """X-3：无运行中事件循环时 _drop_client 仍安全：同步 close 被调用，异步 close 协程被关闭。"""
    data_dir = tmp_path / "data"
    cfg = ConfigStore(data_dir)
    hist = HistoryStore(cfg)
    svc = CameraService(cfg, hist, heartbeat_interval=12.0)

    class SyncCloseWS:
        def __init__(self):
            self.close_calls = 0

        def close(self):
            self.close_calls += 1

    class AsyncCloseWS:
        async def close(self):
            pass

    sync_ws = SyncCloseWS()
    svc._clients[sync_ws] = camera_service._ClientConn(sync_ws, asyncio.Queue())
    svc._drop_client(sync_ws)
    assert sync_ws.close_calls == 1 and sync_ws not in svc._clients

    async_ws = AsyncCloseWS()
    svc._clients[async_ws] = camera_service._ClientConn(async_ws, asyncio.Queue())
    svc._drop_client(async_ws)
    assert async_ws not in svc._clients
    assert svc._ws_close_tasks == set()


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q", "-p", "no:cacheprovider"]))




