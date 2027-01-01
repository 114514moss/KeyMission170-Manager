"""后端进程内 pytest：配置、历史同步、资源端点、ZIP、删除墓碑、WS 广播、断线重连与任务清理。

运行（PowerShell，项目根目录）：
    python -m pip install -r requirements.txt pytest httpx
    python -m pytest tests\\test_backend.py -q -p no:cacheprovider

约定：
  * 不使用 pytest-asyncio：每个用例是同步函数，内部用 asyncio.run(asyncio.wait_for(...)) 驱动；
  * httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://127.0.0.1", trust_env=False)
    访问进程内应用（回环绝不走系统代理）；
  * WebSocket 用假对象（仅实现 send_json）直接传给 service.add_client 收集广播；
  * MockCameraServer(port=0) 动态端口；create_app(tmp_path) + app.router.lifespan_context(app)；
  * 每个用例 finally 中 stop service 与 mock 相机，临时文件只落在 tmp_path / 系统临时目录。
"""
from __future__ import annotations

import asyncio
import atexit
import contextlib
import io
import json
import os
import re
import shutil
import socket
import sys
import tempfile
import time
import zipfile
from collections import Counter
from pathlib import Path

import httpx
import pytest
from PIL import Image

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# main.py 顶层会执行 app = create_app()：先把数据目录指向临时目录，避免在项目根下产生 data/ 副作用
_TMP_BASE = Path(tempfile.gettempdir())
_IMPORT_TMP = Path(tempfile.mkdtemp(prefix="km170-backend-import-", dir=str(_TMP_BASE)))
os.environ.setdefault("KM170_DATA_DIR", str(_IMPORT_TMP / "data"))
atexit.register(shutil.rmtree, _IMPORT_TMP, True)

from main import create_app  # noqa: E402
from mock_camera import MockCameraServer  # noqa: E402

IMAGE_W, IMAGE_H = 320, 240
BASE_URL = "http://127.0.0.1"
SYNC_LOG_PREFIX = "开始同步："
CAPTURE_TIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$")
PHOTO_ID_RE = re.compile(r"^[0-9a-f]{20}$")
PHOTO_KEYS = {
    "id",
    "filename",
    "capture_time",
    "size",
    "width",
    "height",
    "backup_path",
    "source",
    "added_at",
    "has_thumb",
    "thumb_url",
    "preview_url",
    "download_url",
}


# ---------------------------------------------------------------------------
# 通用辅助
# ---------------------------------------------------------------------------


def _seed_config(data_dir: Path, port: int, backup_dir: Path, *, ip: str = "127.0.0.1") -> None:
    """首次写入 config.json（已存在则不覆盖，便于验证配置/历史跨实例持久化）。"""
    data_dir.mkdir(parents=True, exist_ok=True)
    path = data_dir / "config.json"
    if path.exists():
        return
    payload = {"camera_ip": ip, "camera_port": int(port), "backup_dir": str(backup_dir)}
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def _dead_port() -> int:
    """取一个本机刚释放的端口：连接必然被拒绝，且不会访问外网地址。"""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@contextlib.asynccontextmanager
async def _mock_camera(**kwargs):
    """启动进程内模拟相机（动态端口），退出时保证 stop。"""
    params = dict(
        port=0,
        control_port=None,
        history_count=2,
        include_non_images=True,
        width=IMAGE_W,
        height=IMAGE_H,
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
async def _app_session(data_dir: Path, mock_port: int, backup_dir: Path):
    """预置配置 → create_app → 进入 lifespan；退出时停止 service 并关闭 HTTP 客户端。"""
    _seed_config(data_dir, mock_port, backup_dir)
    app = create_app(data_dir)
    service = app.state.service
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url=BASE_URL,
        trust_env=False,
        timeout=10.0,
    )
    try:
        async with app.router.lifespan_context(app):
            try:
                yield app, service, client
            finally:
                await service.stop()
    finally:
        await service.stop()
        await client.aclose()


async def _get_json(client: httpx.AsyncClient, path: str) -> dict:
    resp = await client.get(path)
    assert resp.status_code == 200, f"GET {path} -> {resp.status_code}: {resp.text}"
    return resp.json()


async def _wait_for(client: httpx.AsyncClient, predicate, *, timeout: float = 15.0, desc: str = "条件") -> dict:
    """轮询 GET /api/state 直到 predicate(state) 为真，返回最后的 state。"""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = await _get_json(client, "/api/state")
        if predicate(last):
            return last
        await asyncio.sleep(0.05)
    raise AssertionError(
        f"等待超时（{timeout:g}s）：{desc}；最后状态={json.dumps(last, ensure_ascii=False)[:1200]}"
    )


async def _wait_until(predicate, *, timeout: float = 5.0, desc: str = "条件", interval: float = 0.02) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"等待超时（{timeout:g}s）：{desc}")


async def _wait_sync_done(
    client: httpx.AsyncClient, expected_photos: int | None = None, *, timeout: float = 15.0, desc: str = "同步完成"
) -> dict:
    def _ok(state: dict) -> bool:
        if state["status"]["state"] != "connected" or state["progress"]["phase"] != "done":
            return False
        if expected_photos is not None and len(state["photos"]) != expected_photos:
            return False
        return True

    return await _wait_for(client, _ok, timeout=timeout, desc=desc)


async def _wait_new_sync_log(
    client: httpx.AsyncClient,
    previous_count: int,
    expected_phrase: str | None = None,
    *,
    timeout: float = 15.0,
    desc: str = "重连后完成同步",
) -> dict:
    """等待出现新的「开始同步：」日志（可附带内容断言），且状态 connected、进度 done。"""

    def _ok(state: dict) -> bool:
        starts = [x["message"] for x in state["logs"] if x["message"].startswith(SYNC_LOG_PREFIX)]
        if len(starts) <= previous_count:
            return False
        if expected_phrase is not None and expected_phrase not in starts[-1]:
            return False
        return state["status"]["state"] == "connected" and state["progress"]["phase"] == "done"

    return await _wait_for(client, _ok, timeout=timeout, desc=desc)


def _count_logs(state: dict, needle: str) -> int:
    return sum(1 for item in state["logs"] if needle in item["message"])


def _log_messages(state: dict) -> list[str]:
    return [item["message"] for item in state["logs"]]


def _mock_obj(mock: MockCameraServer, filename: str) -> dict:
    for obj in mock.list_objects():
        if obj["filename"] == filename:
            return obj
    raise AssertionError(f"mock 相机中不存在对象 {filename!r}")


def _snapshot_bytes(mock: MockCameraServer, filename: str) -> bytes:
    obj = _mock_obj(mock, filename)
    data = mock.snapshot_object_bytes(obj["handle"])
    assert data is not None
    return data


def _backup_files(directory: Path) -> dict[str, tuple[int, int]]:
    """目录下所有文件的 {绝对路径: (mtime_ns, size)}，用于证明“重连没有重新下载/改写”。"""
    if not directory.exists():
        return {}
    return {
        str(p): (p.stat().st_mtime_ns, p.stat().st_size)
        for p in sorted(directory.rglob("*"))
        if p.is_file()
    }


def _capture_time_of(capture_date: str) -> str:
    """PTP 原始时间 YYYYMMDDTHHMMSS → YYYY-MM-DDTHH:MM:SS。"""
    return f"{capture_date[0:4]}-{capture_date[4:6]}-{capture_date[6:8]}T{capture_date[9:11]}:{capture_date[11:13]}:{capture_date[13:15]}"


class FakeWS:
    """假 WebSocket：只实现 send_json，收集广播；fail_after=N 表示第 N+1 次发送开始抛错。"""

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


async def _wait_msg(fake: FakeWS, predicate, *, timeout: float = 8.0, desc: str = "WS 消息") -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for msg in list(fake.messages):
            if predicate(msg):
                return msg
        await asyncio.sleep(0.02)
    kinds = [m.get("type") for m in fake.messages[-10:]]
    raise AssertionError(f"等待 WS 消息超时（{timeout:g}s）：{desc}；最近消息类型={kinds}")


def _km_tasks() -> list[asyncio.Task]:
    """当前事件循环中所有 km170-* / ptpip-event-* 任务（不含当前任务）。"""
    current = asyncio.current_task()
    return [
        t
        for t in asyncio.all_tasks()
        if t is not current and (t.get_name().startswith("km170-") or t.get_name().startswith("ptpip-event-"))
    ]


def _km_task_names() -> Counter:
    return Counter(t.get_name() for t in _km_tasks())


async def _assert_no_km_tasks(*, timeout: float = 3.0, desc: str = "无 km170/ptpip 残留任务") -> None:
    await _wait_until(lambda: not _km_tasks(), timeout=timeout, desc=desc)
    leftovers = [(t.get_name(), t.done()) for t in _km_tasks()]
    assert not leftovers, leftovers


def _run(coro, timeout: float = 40.0) -> None:
    asyncio.run(asyncio.wait_for(coro, timeout=timeout))


# ---------------------------------------------------------------------------
# 1) 配置 GET / PUT：合法、非法、持久化
# ---------------------------------------------------------------------------


async def _scenario_config(tmp_path: Path) -> None:
    async with _mock_camera(history_count=0, include_non_images=False) as mock:
        data_dir = tmp_path / "data"
        backup_dir = tmp_path / "backup"
        app = create_app(data_dir)
        service = app.state.service
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url=BASE_URL,
            trust_env=False,
            timeout=10.0,
        )
        guid0 = ""
        connected_at = ""
        backup2 = tmp_path / "backup2"
        try:
            async with app.router.lifespan_context(app):
                try:
                    # 默认配置（首次启动落盘 config.json，并生成持久化 GUID）
                    cfg = await _get_json(client, "/api/config")
                    assert set(cfg) == {"camera_ip", "camera_port", "backup_dir", "backup_dir_resolved"}
                    assert cfg["camera_ip"] == "192.168.1.1"
                    assert cfg["camera_port"] == 15740
                    assert cfg["backup_dir"] == "./backup"
                    assert Path(cfg["backup_dir_resolved"]) == (ROOT / "backup").resolve()
                    raw_before = (data_dir / "config.json").read_text(encoding="utf-8")
                    disk = json.loads(raw_before)
                    guid0 = disk["client_guid"]
                    assert isinstance(guid0, str) and len(guid0) == 32
                    bytes.fromhex(guid0)

                    # 健康检查与 /api/state 基本结构
                    assert (await client.get("/api/health")).json() == {"ok": True}
                    state0 = await _get_json(client, "/api/state")
                    assert set(state0) == {"status", "progress", "photos", "config", "logs"}
                    assert state0["photos"] == []
                    assert state0["config"] == cfg

                    # 非法配置：一律 400、中文 detail、不改内存配置也不写盘
                    not_a_dir = tmp_path / "not_a_dir.txt"
                    not_a_dir.write_text("x", encoding="utf-8")
                    bad_payloads = [
                        {"camera_ip": ""},
                        {"camera_ip": "http://192.168.1.1"},
                        {"camera_ip": "192.168.1.1/path"},
                        {"camera_ip": "bad host"},
                        {"camera_ip": "-bad-"},
                        {"camera_port": 0},
                        {"camera_port": -1},
                        {"camera_port": 65536},
                        {"camera_port": 70000},
                        {"camera_port": True},
                        {"camera_port": False},
                        {"camera_port": "abc"},
                        {"backup_dir": ""},
                        {"backup_dir": str(not_a_dir)},
                    ]
                    for payload in bad_payloads:
                        resp = await client.put("/api/config", json=payload)
                        assert resp.status_code == 400, f"{payload} -> {resp.status_code}: {resp.text}"
                        detail = resp.json().get("detail")
                        assert isinstance(detail, str) and re.search(r"[\u4e00-\u9fff]", detail), (payload, detail)
                    assert await _get_json(client, "/api/config") == cfg
                    assert (data_dir / "config.json").read_text(encoding="utf-8") == raw_before

                    # 类型/JSON 格式非法：422 中文提示
                    resp = await client.put(
                        "/api/config", content=b"{not-json", headers={"content-type": "application/json"}
                    )
                    assert resp.status_code == 422, resp.text
                    assert "JSON" in resp.json()["detail"]
                    resp = await client.put("/api/config", json={"camera_ip": 12345})
                    assert resp.status_code == 422, resp.text
                    assert "camera_ip" in resp.json()["detail"]
                    assert re.search(r"[\u4e00-\u9fff]", resp.json()["detail"])
                    assert await _get_json(client, "/api/config") == cfg

                    # 合法更新：相机地址 + 端口 + 备份目录；立即连接 mock 并持久化
                    resp = await client.put(
                        "/api/config",
                        json={
                            "camera_ip": "127.0.0.1",
                            "camera_port": mock.port,
                            "backup_dir": str(backup_dir),
                        },
                    )
                    assert resp.status_code == 200, resp.text
                    updated = resp.json()
                    assert set(updated) == set(cfg)
                    assert updated["camera_ip"] == "127.0.0.1"
                    assert updated["camera_port"] == mock.port
                    assert updated["backup_dir"] == str(backup_dir)
                    assert Path(updated["backup_dir_resolved"]) == backup_dir.resolve()
                    assert backup_dir.is_dir()
                    disk = json.loads((data_dir / "config.json").read_text(encoding="utf-8"))
                    assert disk["camera_ip"] == "127.0.0.1" and disk["camera_port"] == mock.port
                    assert disk["backup_dir"] == str(backup_dir)
                    assert disk["client_guid"] == guid0

                    state = await _wait_sync_done(
                        client, expected_photos=0, timeout=10.0, desc="配置更新后连接 mock 并完成空历史同步"
                    )
                    assert state["status"]["camera_ip"] == "127.0.0.1"
                    assert state["status"]["camera_port"] == mock.port
                    assert state["status"]["camera_name"] == "Nikon KeyMission 170"
                    assert state["config"] == updated
                    connected_at = state["status"]["connected_at"]
                    assert connected_at
                    assert any("相机地址已更新为 127.0.0.1" in m for m in _log_messages(state))
                    await _wait_until(lambda: mock.status()["connections"] == 2, timeout=3.0, desc="mock 建立命令+事件两条连接")

                    # 仅改备份目录：不重连（connected_at 不变、相机会话连接数不变）
                    resp = await client.put("/api/config", json={"backup_dir": str(backup2)})
                    assert resp.status_code == 200, resp.text
                    cfg2 = resp.json()
                    assert cfg2["backup_dir"] == str(backup2)
                    assert Path(cfg2["backup_dir_resolved"]) == backup2.resolve()
                    assert cfg2["camera_ip"] == "127.0.0.1" and cfg2["camera_port"] == mock.port
                    assert backup2.is_dir()
                    await asyncio.sleep(0.25)
                    state2 = await _get_json(client, "/api/state")
                    assert state2["status"]["state"] == "connected"
                    assert state2["status"]["connected_at"] == connected_at, "仅改备份目录不应触发重连"
                    assert mock.status()["connections"] == 2
                    assert any("本地备份目录已更新" in m for m in _log_messages(state2))
                    disk = json.loads((data_dir / "config.json").read_text(encoding="utf-8"))
                    assert disk["backup_dir"] == str(backup2) and disk["client_guid"] == guid0
                finally:
                    await service.stop()
        finally:
            await service.stop()
            await client.aclose()

        # 持久化：新 app 实例读取同一 data_dir，配置与 GUID 保持一致
        app2 = create_app(data_dir)
        service2 = app2.state.service
        client2 = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app2),
            base_url=BASE_URL,
            trust_env=False,
            timeout=10.0,
        )
        try:
            async with app2.router.lifespan_context(app2):
                try:
                    cfg3 = await _get_json(client2, "/api/config")
                    assert cfg3["camera_ip"] == "127.0.0.1" and cfg3["camera_port"] == mock.port
                    assert cfg3["backup_dir"] == str(backup2)
                    assert Path(cfg3["backup_dir_resolved"]) == backup2.resolve()
                    disk2 = json.loads((data_dir / "config.json").read_text(encoding="utf-8"))
                    assert disk2["client_guid"] == guid0
                finally:
                    await service2.stop()
        finally:
            await service2.stop()
            await client2.aclose()


def test_config_get_put_validation_and_persistence(tmp_path):
    _run(_scenario_config(tmp_path), timeout=35.0)


# ---------------------------------------------------------------------------
# 1b) 并发 PUT /api/config：串行化“读旧值→更新→比较→记日志/重连”（B7）
# ---------------------------------------------------------------------------


async def _scenario_concurrent_config_put(tmp_path: Path) -> None:
    async with _mock_camera(history_count=2, include_non_images=False) as mock:
        data_dir = tmp_path / "data"
        backup_dir = tmp_path / "backup"
        backup2 = tmp_path / "backup2"
        _seed_config(data_dir, _dead_port(), backup_dir)
        app = create_app(data_dir)
        service = app.state.service
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url=BASE_URL,
            trust_env=False,
            timeout=10.0,
        )
        try:
            async with app.router.lifespan_context(app):
                try:
                    # 8 个并发 PUT 把 dead port 改为 mock 端口：全部成功，最终配置一致
                    payload = {
                        "camera_ip": "127.0.0.1",
                        "camera_port": mock.port,
                        "backup_dir": str(backup_dir),
                    }
                    responses = await asyncio.gather(
                        *(client.put("/api/config", json=payload) for _ in range(8))
                    )
                    for resp in responses:
                        assert resp.status_code == 200, resp.text
                    updated = responses[-1].json()
                    assert updated["camera_ip"] == "127.0.0.1"
                    assert updated["camera_port"] == mock.port
                    assert Path(updated["backup_dir_resolved"]) == backup_dir.resolve()
                    assert all(resp.json() == updated for resp in responses)

                    state = await _wait_sync_done(
                        client, expected_photos=2, timeout=20.0, desc="并发 PUT 后连接 mock 并完成同步"
                    )
                    assert state["status"]["camera_port"] == mock.port
                    assert state["status"]["camera_name"] == "Nikon KeyMission 170"
                    assert await _get_json(client, "/api/config") == updated
                    disk = json.loads((data_dir / "config.json").read_text(encoding="utf-8"))
                    assert disk["camera_ip"] == "127.0.0.1" and disk["camera_port"] == mock.port
                    assert disk["backup_dir"] == str(backup_dir)
                    assert len(_backup_files(backup_dir)) == 2

                    # 仅首个请求以旧配置为 before：恰好 1 条地址变更日志 + 1 次 restart，而非 8 次
                    assert _count_logs(state, "相机地址已更新为") == 1, _log_messages(state)
                    assert _count_logs(state, "正在重新连接相机") == 1, _log_messages(state)
                    connected_at = state["status"]["connected_at"]
                    assert connected_at
                    await _wait_until(
                        lambda: mock.status()["connections"] == 2, timeout=3.0, desc="仅建立命令+事件两条连接"
                    )

                    # 5 个并发“仅改备份目录”PUT：仅首个真正变更，不重连、connected_at 不变、只记一次日志
                    responses2 = await asyncio.gather(
                        *(client.put("/api/config", json={"backup_dir": str(backup2)}) for _ in range(5))
                    )
                    for resp in responses2:
                        assert resp.status_code == 200, resp.text
                        assert resp.json()["backup_dir"] == str(backup2)
                    await asyncio.sleep(0.25)
                    state2 = await _get_json(client, "/api/state")
                    cfg2 = await _get_json(client, "/api/config")
                    assert cfg2["backup_dir"] == str(backup2)
                    assert Path(cfg2["backup_dir_resolved"]) == backup2.resolve()
                    assert cfg2["camera_ip"] == "127.0.0.1" and cfg2["camera_port"] == mock.port
                    assert backup2.is_dir()
                    assert state2["status"]["state"] == "connected"
                    assert state2["status"]["connected_at"] == connected_at, "仅改备份目录不应触发重连"
                    assert mock.status()["connections"] == 2
                    assert _count_logs(state2, "相机地址已更新为") == 1
                    assert _count_logs(state2, "正在重新连接相机") == 1
                    assert _count_logs(state2, "本地备份目录已更新") == 1, _log_messages(state2)
                    disk2 = json.loads((data_dir / "config.json").read_text(encoding="utf-8"))
                    assert disk2["backup_dir"] == str(backup2) and disk2["camera_port"] == mock.port
                finally:
                    await service.stop()
        finally:
            await service.stop()
            await client.aclose()


def test_concurrent_config_put_serialized(tmp_path):
    _run(_scenario_concurrent_config_put(tmp_path), timeout=45.0)


# ---------------------------------------------------------------------------
# 2) 历史同步：倒序、去重、跳过 MP4/THM、字段、原图字节、缩略图、三端点、重连不重下
# ---------------------------------------------------------------------------


async def _scenario_history(tmp_path: Path) -> None:
    async with _mock_camera(history_count=4, include_non_images=True) as mock:
        data_dir = tmp_path / "data"
        backup_dir = tmp_path / "backup"
        thumbs_dir = data_dir / "thumbs"
        ids_before: list[str] = []
        files_once: dict[str, tuple[int, int]] = {}
        thumbs_once: dict[str, tuple[int, int]] = {}
        async with _app_session(data_dir, mock.port, backup_dir) as (app, service, client):
            state = await _wait_sync_done(client, expected_photos=4, timeout=15.0, desc="4 张历史照片同步完成")
            photos = state["photos"]
            ids_before = [p["id"] for p in photos]

            # 相机对象确实含 1 个 MP4 + 1 个 THM 干扰项，但均未入库
            objects = mock.list_objects()
            assert sum(1 for o in objects if o["is_image"]) == 4
            assert any(o["filename"].upper().endswith(".MP4") and not o["is_image"] for o in objects)
            assert any(o["filename"].upper().endswith(".THM") and not o["is_image"] for o in objects)
            assert [p["filename"] for p in photos] == [
                "DSCN0004.JPG",
                "DSCN0003.JPG",
                "DSCN0002.JPG",
                "DSCN0001.JPG",
            ]
            assert not any(p["filename"].upper().endswith((".MP4", ".THM")) for p in photos)

            # GET /api/photos 与 /api/state 一致，且按 (capture_time, added_at) 倒序
            listed = (await _get_json(client, "/api/photos"))["photos"]
            assert listed == photos
            keys = [(p["capture_time"], p["added_at"]) for p in photos]
            assert keys == sorted(keys, reverse=True), keys

            # 持久化历史文件
            hist = json.loads((data_dir / "synced_history.json").read_text(encoding="utf-8"))
            assert hist["version"] == 1 and set(hist["items"]) == set(ids_before)
            hist_names = {rec["filename"] for rec in hist["items"].values()}
            assert not any(n.upper().endswith((".MP4", ".THM")) for n in hist_names)

            # 每张照片：字段、原图字节 == snapshot、缩略图、三个端点
            for photo in photos:
                assert PHOTO_KEYS <= set(photo), set(photo)
                assert PHOTO_ID_RE.match(photo["id"]), photo["id"]
                assert CAPTURE_TIME_RE.match(photo["capture_time"]), photo["capture_time"]
                assert photo["source"] == "history"
                assert photo["added_at"]
                assert photo["has_thumb"] is True
                assert photo["width"] == IMAGE_W and photo["height"] == IMAGE_H
                assert photo["thumb_url"] == f"/api/photos/{photo['id']}/thumb"
                assert photo["preview_url"] == f"/api/photos/{photo['id']}/file"
                assert photo["download_url"] == f"/api/photos/{photo['id']}/download"

                obj = _mock_obj(mock, photo["filename"])
                original = mock.snapshot_object_bytes(obj["handle"])
                assert original is not None
                bp = Path(photo["backup_path"])
                assert bp.is_file()
                assert bp.resolve().is_relative_to(backup_dir.resolve())
                assert bp.parent == backup_dir.resolve() / photo["capture_time"][:10]
                assert bp.name == photo["filename"]
                assert bp.read_bytes() == original
                assert photo["size"] == len(original) == obj["size"]
                with Image.open(bp) as im:
                    assert im.size == (IMAGE_W, IMAGE_H)

                rec = hist["items"][photo["id"]]
                assert rec["status"] == "active" and rec["source"] == "history"
                assert rec["backup_path"] == photo["backup_path"]
                assert rec["filename"] == photo["filename"]
                assert rec["capture_raw"] == obj["capture_date"]
                assert rec["handle"] == obj["handle"]
                assert rec["format_code"] == 0x3801 and rec["storage_id"] == 0x00010001
                assert rec["thumb"] == f"{photo['id']}.jpg"
                assert rec["size"] == len(original)

                # 缩略图：文件存在、JPEG、最长边 <= 640、比例不变
                thumb_path = thumbs_dir / f"{photo['id']}.jpg"
                assert thumb_path.is_file()
                resp = await client.get(photo["thumb_url"])
                assert resp.status_code == 200, resp.text
                assert resp.headers["content-type"].startswith("image/jpeg")
                assert resp.content == thumb_path.read_bytes()
                with Image.open(io.BytesIO(resp.content)) as tim:
                    tw, th = tim.size
                assert max(tw, th) <= 640, (tw, th)
                assert abs(tw / th - IMAGE_W / IMAGE_H) < 0.02, (tw, th)

                # 原图内联 / 附件下载：字节与原图一致
                r_file = await client.get(photo["preview_url"])
                assert r_file.status_code == 200, r_file.text
                assert r_file.content == original
                assert r_file.headers["content-type"].startswith("image/jpeg")
                cd_inline = r_file.headers.get("content-disposition", "").lower()
                assert "inline" in cd_inline and photo["filename"].lower() in cd_inline, cd_inline

                r_dl = await client.get(photo["download_url"])
                assert r_dl.status_code == 200, r_dl.text
                assert r_dl.content == original
                cd_att = r_dl.headers.get("content-disposition", "").lower()
                assert "attachment" in cd_att and photo["filename"].lower() in cd_att, cd_att

            # 不存在的 id：三个端点均 404，detail 中文非空
            for bad_id in ("no-such-id", "0" * 20):
                for suffix in ("thumb", "file", "download"):
                    resp = await client.get(f"/api/photos/{bad_id}/{suffix}")
                    assert resp.status_code == 404, f"{bad_id}/{suffix}: {resp.status_code} {resp.text}"
                    detail = resp.json().get("detail")
                    assert isinstance(detail, str) and re.search(r"[\u4e00-\u9fff]", detail), detail

            # 无 .part / 临时文件残留
            assert not [p for p in backup_dir.rglob("*") if p.name.endswith(".part")]
            assert not [p for p in thumbs_dir.glob("*.tmp-*")]

            # 重连不重下：新会话枚举全部命中历史去重，原图/缩略图文件集与 mtime 不变
            files_once = _backup_files(backup_dir)
            thumbs_once = _backup_files(thumbs_dir)
            state_before = await _get_json(client, "/api/state")
            starts = _count_logs(state_before, SYNC_LOG_PREFIX)
            connected_before = state_before["status"]["connected_at"]
            resp = await client.post("/api/camera/reconnect")
            assert resp.status_code == 200 and resp.json() == {"ok": True}, resp.text
            state_after = await _wait_new_sync_log(
                client,
                starts,
                "相机对象 6 个，待备份 0 张，已备份跳过 4 张，跳过非照片 2 个",
                timeout=15.0,
                desc="重连后命中历史去重",
            )
            assert [p["id"] for p in state_after["photos"]] == ids_before
            assert state_after["status"]["connected_at"] != connected_before
            assert any("手动重连" in m for m in _log_messages(state_after))
            assert _backup_files(backup_dir) == files_once
            assert _backup_files(thumbs_dir) == thumbs_once

        # 跨实例（重启 app）仍按持久化历史去重，不重新下载
        guid_once = json.loads((data_dir / "config.json").read_text(encoding="utf-8"))["client_guid"]
        async with _app_session(data_dir, mock.port, backup_dir) as (_app2, _service2, client2):
            state2 = await _wait_sync_done(client2, expected_photos=4, timeout=15.0, desc="新 app 实例同步完成")
            msgs2 = _log_messages(state2)
            assert any(
                "相机对象 6 个，待备份 0 张，已备份跳过 4 张，跳过非照片 2 个" in m for m in msgs2
            ), msgs2
            assert [p["id"] for p in state2["photos"]] == ids_before
        assert _backup_files(backup_dir) == files_once
        assert _backup_files(thumbs_dir) == thumbs_once
        assert json.loads((data_dir / "config.json").read_text(encoding="utf-8"))["client_guid"] == guid_once


def test_history_sync_assets_reconnect_dedupe(tmp_path):
    _run(_scenario_history(tmp_path), timeout=40.0)


# ---------------------------------------------------------------------------
# 3) capture 实时入库：source == "live"
# ---------------------------------------------------------------------------


async def _scenario_live_capture(tmp_path: Path) -> None:
    async with _mock_camera(history_count=2, include_non_images=True) as mock:
        data_dir = tmp_path / "data"
        backup_dir = tmp_path / "backup"
        async with _app_session(data_dir, mock.port, backup_dir) as (app, service, client):
            state = await _wait_sync_done(client, expected_photos=2, timeout=15.0, desc="2 张历史照片同步完成")
            assert all(p["source"] == "history" for p in state["photos"])

            # 第一次实时新拍
            cap1 = await mock.capture()
            assert cap1["filename"] == "DSCN0003.JPG"
            state1 = await _wait_for(
                client,
                lambda s: any(p["filename"] == cap1["filename"] for p in s["photos"]),
                timeout=10.0,
                desc="第一次 live 新拍入库",
            )
            p1 = next(p for p in state1["photos"] if p["filename"] == cap1["filename"])
            assert p1["source"] == "live"
            assert state1["photos"][0]["id"] == p1["id"], "新拍时间最新，应排在列表首位"
            assert p1["capture_time"] == _capture_time_of(cap1["capture_date"])
            assert p1["size"] == cap1["size"]
            assert p1["width"] == IMAGE_W and p1["height"] == IMAGE_H
            assert p1["has_thumb"] is True
            obj1 = _mock_obj(mock, cap1["filename"])
            assert obj1["handle"] == cap1["handle"]
            data1 = mock.snapshot_object_bytes(cap1["handle"])
            assert data1 is not None
            bp1 = Path(p1["backup_path"])
            assert bp1.is_file() and bp1.read_bytes() == data1
            assert bp1.parent == backup_dir.resolve() / p1["capture_time"][:10]
            assert bp1.name == cap1["filename"]
            th1 = await client.get(p1["thumb_url"])
            assert th1.status_code == 200 and th1.headers["content-type"].startswith("image/jpeg")
            fl1 = await client.get(p1["preview_url"])
            assert fl1.status_code == 200 and fl1.content == data1
            hist = json.loads((data_dir / "synced_history.json").read_text(encoding="utf-8"))
            assert hist["items"][p1["id"]]["source"] == "live"
            assert hist["items"][p1["id"]]["handle"] == cap1["handle"]
            done1 = await _wait_for(
                client,
                lambda s: s["progress"]["phase"] == "done"
                and any(f"已备份 {cap1['filename']}（新拍）" in x["message"] for x in s["logs"])
                and any("已备份 DSCN0001.JPG（历史）" in x["message"] for x in s["logs"]),
                timeout=8.0,
                desc="live 完成后的进度与日志",
            )
            assert done1["progress"]["label"] == "新照片已同步"

            # 第二次实时新拍：worker 回到等待后仍能被再次唤醒
            cap2 = await mock.capture()
            assert cap2["filename"] == "DSCN0004.JPG"
            state2 = await _wait_for(
                client,
                lambda s: any(p["filename"] == cap2["filename"] for p in s["photos"]),
                timeout=10.0,
                desc="第二次 live 新拍入库",
            )
            p2 = next(p for p in state2["photos"] if p["filename"] == cap2["filename"])
            assert p2["source"] == "live"
            assert [p["filename"] for p in state2["photos"]] == [
                "DSCN0004.JPG",
                "DSCN0003.JPG",
                "DSCN0002.JPG",
                "DSCN0001.JPG",
            ]
            assert sum(1 for p in state2["photos"] if p["source"] == "live") == 2
            assert sum(1 for p in state2["photos"] if p["source"] == "history") == 2
            data2 = mock.snapshot_object_bytes(cap2["handle"])
            assert data2 is not None and data2 != data1
            assert Path(p2["backup_path"]).read_bytes() == data2
            done2 = await _wait_for(
                client,
                lambda s: s["progress"]["phase"] == "done"
                and any(f"已备份 {cap2['filename']}（新拍）" in x["message"] for x in s["logs"]),
                timeout=8.0,
                desc="第二次 live 完成",
            )
            assert done2["progress"]["label"] == "新照片已同步"


def test_capture_live_source_is_live(tmp_path):
    _run(_scenario_live_capture(tmp_path), timeout=35.0)


# ---------------------------------------------------------------------------
# 4) 流式 ZIP：zipfile 校验、空/缺失 ids
# ---------------------------------------------------------------------------


async def _scenario_zip(tmp_path: Path) -> None:
    async with _mock_camera(history_count=3, include_non_images=True) as mock:
        data_dir = tmp_path / "data"
        backup_dir = tmp_path / "backup"
        async with _app_session(data_dir, mock.port, backup_dir) as (app, service, client):
            state = await _wait_sync_done(client, expected_photos=3, timeout=15.0, desc="3 张历史照片同步完成")
            photos = state["photos"]

            # 空 ids → 400（中文 detail）
            for payload in ({"ids": []}, {"ids": None}, {}):
                resp = await client.post("/api/photos/zip", json=payload)
                assert resp.status_code == 400, f"{payload} -> {resp.status_code}: {resp.text}"
                detail = resp.json().get("detail")
                assert isinstance(detail, str) and re.search(r"[\u4e00-\u9fff]", detail), detail

            # 正常打包：按 ids 顺序、重复 id 去重、zipfile 校验 CRC/条目/字节
            selected = [photos[0], photos[2], photos[1]]
            ids = [selected[0]["id"], selected[1]["id"], selected[1]["id"], selected[2]["id"]]
            resp = await client.post("/api/photos/zip", json={"ids": ids}, timeout=20.0)
            assert resp.status_code == 200, resp.text
            assert resp.headers["content-type"].startswith("application/zip")
            cd = resp.headers.get("content-disposition", "")
            assert cd.startswith("attachment;") and ".zip" in cd, cd
            assert resp.headers.get("cache-control") == "no-store"
            expected_names = [f"{p['capture_time'][:10]}/{p['filename']}" for p in selected]
            with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
                assert zf.testzip() is None
                assert zf.namelist() == expected_names, zf.namelist()
                for name, photo in zip(expected_names, selected):
                    info = zf.getinfo(name)
                    assert info.compress_type == zipfile.ZIP_STORED
                    assert info.flag_bits & 0x800, info.flag_bits  # UTF-8 文件名标志
                    original = _snapshot_bytes(mock, photo["filename"])
                    assert zf.read(name) == original == Path(photo["backup_path"]).read_bytes()

            # 全部未知 id → 404；未知 + 有效混合 → 只打包有效的
            resp = await client.post("/api/photos/zip", json={"ids": ["no-such-photo-id"]})
            assert resp.status_code == 404, resp.text
            detail = resp.json().get("detail")
            assert isinstance(detail, str) and re.search(r"[\u4e00-\u9fff]", detail), detail
            resp = await client.post("/api/photos/zip", json={"ids": ["no-such-photo-id", photos[0]["id"]]})
            assert resp.status_code == 200, resp.text
            with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
                assert zf.testzip() is None
                assert zf.namelist() == [f"{photos[0]['capture_time'][:10]}/{photos[0]['filename']}"]

            # 原图文件在磁盘上丢失：单张 → 404；混合 → 跳过缺失项；/file 与 /download 返回 404
            missing = photos[1]
            Path(missing["backup_path"]).unlink()
            resp = await client.post("/api/photos/zip", json={"ids": [missing["id"]]})
            assert resp.status_code == 404, resp.text
            resp = await client.post(
                "/api/photos/zip", json={"ids": [photos[0]["id"], missing["id"], photos[2]["id"]]}
            )
            assert resp.status_code == 200, resp.text
            with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
                assert zf.testzip() is None
                assert zf.namelist() == [
                    f"{p['capture_time'][:10]}/{p['filename']}" for p in (photos[0], photos[2])
                ]
            for suffix in ("file", "download"):
                rr = await client.get(f"/api/photos/{missing['id']}/{suffix}")
                assert rr.status_code == 404, rr.text
                assert rr.json()["detail"] == "备份原图文件已丢失"
            assert (await client.get(missing["thumb_url"])).status_code == 200


def test_zip_download_validation(tmp_path):
    _run(_scenario_zip(tmp_path), timeout=35.0)


# ---------------------------------------------------------------------------
# 5) DELETE：cache-only / delete_backup / ids=[] / 无 ids 清空 / 墓碑重连不重下
# ---------------------------------------------------------------------------


async def _scenario_delete(tmp_path: Path) -> None:
    async with _mock_camera(history_count=4, include_non_images=True) as mock:
        data_dir = tmp_path / "data"
        backup_dir = tmp_path / "backup"
        thumbs_dir = data_dir / "thumbs"
        async with _app_session(data_dir, mock.port, backup_dir) as (app, service, client):
            state = await _wait_sync_done(client, expected_photos=4, timeout=15.0, desc="4 张历史照片同步完成")
            photos = state["photos"]
            by_name = {p["filename"]: p for p in photos}
            victim_a = by_name["DSCN0003.JPG"]
            victim_b = by_name["DSCN0002.JPG"]
            keep = [by_name["DSCN0004.JPG"], by_name["DSCN0001.JPG"]]

            def hist_items() -> dict:
                return json.loads((data_dir / "synced_history.json").read_text(encoding="utf-8"))["items"]

            # ids=[]：不移除任何照片（即使 delete_backup=True）
            resp = await client.request("DELETE", "/api/photos", json={"ids": [], "delete_backup": True})
            assert resp.status_code == 200, resp.text
            assert resp.json() == {
                "removed": [],
                "backups_deleted": 0,
                "backups_missing": 0,
                "kept_backups": 0,
                "failed": [],
            }
            assert [p["id"] for p in (await _get_json(client, "/api/photos"))["photos"]] == [p["id"] for p in photos]
            assert all(Path(p["backup_path"]).is_file() for p in photos)
            assert all(hist_items()[p["id"]]["status"] == "active" for p in photos)

            # 模式 A：仅移除网页缓存，保留硬盘原图
            resp = await client.request("DELETE", "/api/photos", json={"ids": [victim_a["id"]], "delete_backup": False})
            assert resp.status_code == 200, resp.text
            res_a = resp.json()
            assert res_a["removed"] == [victim_a["id"]]
            assert res_a["kept_backups"] == 1
            assert res_a["backups_deleted"] == 0 and res_a["backups_missing"] == 0 and res_a["failed"] == []
            assert Path(victim_a["backup_path"]).is_file()
            assert not (thumbs_dir / f"{victim_a['id']}.jpg").exists()
            rec_a = hist_items()[victim_a["id"]]
            assert rec_a["status"] == "cache_removed" and rec_a["status_changed_at"]
            listed_ids = [p["id"] for p in (await _get_json(client, "/api/photos"))["photos"]]
            assert victim_a["id"] not in listed_ids and len(listed_ids) == 3
            for suffix in ("thumb", "file", "download"):
                rr = await client.get(f"/api/photos/{victim_a['id']}/{suffix}")
                assert rr.status_code == 404, f"cache_removed {suffix}: {rr.status_code} {rr.text}"
                assert rr.json()["detail"]

            # 模式 B：同时删除硬盘备份原文件
            resp = await client.request("DELETE", "/api/photos", json={"ids": [victim_b["id"]], "delete_backup": True})
            assert resp.status_code == 200, resp.text
            res_b = resp.json()
            assert res_b["removed"] == [victim_b["id"]]
            assert res_b["backups_deleted"] == 1
            assert res_b["kept_backups"] == 0 and res_b["backups_missing"] == 0 and res_b["failed"] == []
            assert not Path(victim_b["backup_path"]).exists()
            assert not (thumbs_dir / f"{victim_b['id']}.jpg").exists()
            rec_b = hist_items()[victim_b["id"]]
            assert rec_b["status"] == "deleted" and rec_b["status_changed_at"]
            assert [p["id"] for p in (await _get_json(client, "/api/photos"))["photos"]] == [p["id"] for p in keep]
            for suffix in ("thumb", "file", "download"):
                rr = await client.get(f"/api/photos/{victim_b['id']}/{suffix}")
                assert rr.status_code == 404, f"deleted {suffix}: {rr.status_code} {rr.text}"

            # 墓碑语义：重连后不再出现、不再重下，状态保持
            files_before = _backup_files(backup_dir)
            state_before = await _get_json(client, "/api/state")
            starts = _count_logs(state_before, SYNC_LOG_PREFIX)
            resp = await client.post("/api/camera/reconnect")
            assert resp.status_code == 200 and resp.json() == {"ok": True}, resp.text
            state_after = await _wait_new_sync_log(
                client,
                starts,
                "相机对象 6 个，待备份 0 张，已备份跳过 4 张，跳过非照片 2 个",
                timeout=15.0,
                desc="墓碑重连跳过已移除照片",
            )
            assert [p["id"] for p in state_after["photos"]] == [p["id"] for p in keep]
            names_after = {p["filename"] for p in state_after["photos"]}
            assert victim_a["filename"] not in names_after and victim_b["filename"] not in names_after
            assert Path(victim_a["backup_path"]).is_file()
            assert not Path(victim_b["backup_path"]).exists()
            assert _backup_files(backup_dir) == files_before
            assert hist_items()[victim_a["id"]]["status"] == "cache_removed"
            assert hist_items()[victim_b["id"]]["status"] == "deleted"

            # 无 ids（键省略）：清空全部 active，仅移除缓存；原图保留
            resp = await client.request("DELETE", "/api/photos", json={"delete_backup": False})
            assert resp.status_code == 200, resp.text
            res_all = resp.json()
            assert len(res_all["removed"]) == 2 and set(res_all["removed"]) == {p["id"] for p in keep}
            assert res_all["kept_backups"] == 2
            assert res_all["backups_deleted"] == 0 and res_all["backups_missing"] == 0 and res_all["failed"] == []
            assert all(Path(p["backup_path"]).is_file() for p in keep)
            assert await _get_json(client, "/api/photos") == {"photos": []}
            for p in keep:
                assert hist_items()[p["id"]]["status"] == "cache_removed"
                assert not (thumbs_dir / f"{p['id']}.jpg").exists()

            # 清空后重连：全部命中墓碑，列表保持为空、备份文件不变
            starts = _count_logs(await _get_json(client, "/api/state"), SYNC_LOG_PREFIX)
            resp = await client.post("/api/camera/reconnect")
            assert resp.status_code == 200 and resp.json() == {"ok": True}, resp.text
            state_cleared = await _wait_new_sync_log(
                client,
                starts,
                "相机对象 6 个，待备份 0 张，已备份跳过 4 张，跳过非照片 2 个",
                timeout=15.0,
                desc="清空后重连保持空列表",
            )
            assert state_cleared["photos"] == []
            assert _backup_files(backup_dir) == files_before

            # ids 显式为 null（列表已空）：200 且 removed 为空
            resp = await client.request("DELETE", "/api/photos", json={"ids": None, "delete_backup": False})
            assert resp.status_code == 200, resp.text
            assert resp.json()["removed"] == [] and resp.json()["kept_backups"] == 0


def test_delete_modes_and_tombstones(tmp_path):
    _run(_scenario_delete(tmp_path), timeout=40.0)


# ---------------------------------------------------------------------------
# 6) 假 WebSocket：snapshot / config / log / photo_added / photos_removed / 坏客户端自动移除
# ---------------------------------------------------------------------------


async def _scenario_ws(tmp_path: Path) -> None:
    async with _mock_camera(history_count=2, include_non_images=True) as mock:
        data_dir = tmp_path / "data"
        backup_dir = tmp_path / "backup"
        backup2 = tmp_path / "backup2"
        _seed_config(data_dir, mock.port, backup_dir)
        app = create_app(data_dir)
        service = app.state.service
        good = FakeWS("good")
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url=BASE_URL,
            trust_env=False,
            timeout=10.0,
        )
        try:
            # 在 service.start() 之前登记：snapshot 必须先到，之后才收到广播
            await service.add_client(good)
            assert good.messages and good.messages[0]["type"] == "snapshot"
            snap0 = good.messages[0]["data"]
            assert set(snap0) == {"status", "progress", "photos", "config", "logs"}
            assert snap0["status"]["state"] == "disconnected"
            assert snap0["photos"] == []
            assert snap0["config"]["camera_ip"] == "127.0.0.1"
            assert snap0["config"]["camera_port"] == mock.port
            assert snap0["logs"] == []

            async with app.router.lifespan_context(app):
                try:
                    state = await _wait_sync_done(client, expected_photos=2, timeout=15.0, desc="WS 场景历史同步")
                    await _wait_msg(
                        good,
                        lambda m: m.get("type") == "photo_added" and m["data"]["filename"] == "DSCN0001.JPG",
                        timeout=5.0,
                        desc="DSCN0001 photo_added",
                    )
                    # snapshot 永远是第一条消息
                    assert good.messages[0]["type"] == "snapshot"
                    # photo_added：历史照片按倒序（最新优先）逐张到达，载荷与公开照片字段一致
                    added_hist = [m["data"]["filename"] for m in good.messages if m.get("type") == "photo_added"]
                    assert added_hist == ["DSCN0002.JPG", "DSCN0001.JPG"], added_hist
                    ev2 = next(
                        m
                        for m in good.messages
                        if m.get("type") == "photo_added" and m["data"]["filename"] == "DSCN0002.JPG"
                    )
                    assert ev2["data"] == state["photos"][0]
                    assert ev2["data"]["source"] == "history"
                    # status / progress / log 广播均已到达
                    types = {m["type"] for m in good.messages}
                    assert {"snapshot", "status", "progress", "log", "photo_added"} <= types, types
                    st_connected = await _wait_msg(
                        good,
                        lambda m: m.get("type") == "status" and m["data"]["state"] == "connected",
                        timeout=5.0,
                        desc="status connected 广播",
                    )
                    assert st_connected["data"]["camera_ip"] == "127.0.0.1"
                    assert st_connected["data"]["camera_port"] == mock.port
                    log_msgs = [m["data"] for m in good.messages if m.get("type") == "log"]
                    assert all(set(x) == {"time", "level", "message"} for x in log_msgs)
                    assert any("已连接相机" in x["message"] for x in log_msgs)
                    assert any(x["message"].startswith(SYNC_LOG_PREFIX) for x in log_msgs)
                    assert any("已备份 DSCN0002.JPG（历史）" in x["message"] for x in log_msgs)

                    # 同步完成后新接入的客户端：先收到含照片的 snapshot
                    late = FakeWS("late")
                    await service.add_client(late)
                    assert late.messages[0]["type"] == "snapshot"
                    late_snap = late.messages[0]["data"]
                    assert [p["filename"] for p in late_snap["photos"]] == ["DSCN0002.JPG", "DSCN0001.JPG"]
                    assert late_snap["status"]["state"] == "connected"
                    assert late_snap["config"]["camera_ip"] == "127.0.0.1"
                    assert late_snap["logs"]
                    await service.remove_client(late)

                    # config + log 广播（仅改备份目录，不重连）
                    resp = await client.put("/api/config", json={"backup_dir": str(backup2)})
                    assert resp.status_code == 200, resp.text
                    cfg_msg = await _wait_msg(
                        good,
                        lambda m: m.get("type") == "config" and m["data"].get("backup_dir") == str(backup2),
                        timeout=5.0,
                        desc="config 广播",
                    )
                    assert Path(cfg_msg["data"]["backup_dir_resolved"]) == backup2.resolve()
                    log_upd = await _wait_msg(
                        good,
                        lambda m: m.get("type") == "log" and "本地备份目录已更新" in m["data"]["message"],
                        timeout=5.0,
                        desc="log 广播（备份目录更新）",
                    )
                    assert log_upd["data"]["level"] == "info"

                    # photo_added：实时新拍 source == "live"
                    cap = await mock.capture()
                    pa = await _wait_msg(
                        good,
                        lambda m: m.get("type") == "photo_added" and m["data"].get("filename") == cap["filename"],
                        timeout=8.0,
                        desc="live photo_added 广播",
                    )
                    assert pa["data"]["source"] == "live"
                    assert pa["data"]["has_thumb"] is True
                    state3 = await _wait_for(
                        client,
                        lambda s: len(s["photos"]) == 3 and s["progress"]["phase"] == "done",
                        timeout=8.0,
                        desc="live 新拍入库完成",
                    )
                    assert state3["photos"][0]["filename"] == cap["filename"]

                    # photos_removed 广播（仅移除缓存）
                    victim = state3["photos"][1]
                    resp = await client.request(
                        "DELETE", "/api/photos", json={"ids": [victim["id"]], "delete_backup": False}
                    )
                    assert resp.status_code == 200, resp.text
                    pr = await _wait_msg(
                        good,
                        lambda m: m.get("type") == "photos_removed" and m["data"].get("ids") == [victim["id"]],
                        timeout=5.0,
                        desc="photos_removed 广播",
                    )
                    assert pr["data"]["delete_backup"] is False
                    log_rm = await _wait_msg(
                        good,
                        lambda m: m.get("type") == "log" and "已移除 1 张照片" in m["data"]["message"],
                        timeout=5.0,
                        desc="log 广播（移除照片）",
                    )
                    assert "保留硬盘备份原图" in log_rm["data"]["message"]
                    assert log_rm["data"]["level"] == "info"

                    # 坏客户端：snapshot 成功后广播抛错 → outbox 自动移除；好客户端不受影响
                    bad = FakeWS("bad", fail_after=1)
                    await service.add_client(bad)
                    assert len(bad.messages) == 1 and bad.messages[0]["type"] == "snapshot"
                    assert bad in service._clients
                    service.add_log("info", "bad-client-probe-1")
                    await _wait_until(
                        lambda: bad.failures >= 1 and bad not in service._clients,
                        timeout=5.0,
                        desc="坏客户端广播失败后自动移除",
                    )
                    service.add_log("info", "after-bad-probe-2")
                    await _wait_msg(
                        good,
                        lambda m: m.get("type") == "log" and m["data"]["message"] == "after-bad-probe-2",
                        timeout=5.0,
                        desc="移除坏客户端后好客户端仍收到广播",
                    )
                    assert set(service._clients) == {good}

                    # snapshot 阶段就失败的客户端不得残留
                    dead = FakeWS("dead", fail_after=0)
                    await service.add_client(dead)
                    assert dead.failures == 1 and dead not in service._clients
                    service.add_log("info", "after-dead-probe-3")
                    await _wait_msg(
                        good,
                        lambda m: m.get("type") == "log" and m["data"]["message"] == "after-dead-probe-3",
                        timeout=5.0,
                        desc="snapshot 失败客户端不残留",
                    )
                    assert set(service._clients) == {good}

                    await service.remove_client(good)
                    assert service._clients == {}
                finally:
                    await service.stop()
            await _wait_until(lambda: mock.status()["connections"] == 0, timeout=3.0, desc="停止后 mock 侧连接归零")
        finally:
            await service.stop()
            await client.aclose()


def test_websocket_fake_client_broadcasts(tmp_path):
    _run(_scenario_ws(tmp_path), timeout=35.0)


# ---------------------------------------------------------------------------
# 7) drop_connections()：自动重连 + 断线期间捕获补齐
# ---------------------------------------------------------------------------


async def _scenario_drop_reconnect(tmp_path: Path) -> None:
    async with _mock_camera(history_count=2, include_non_images=True) as mock:
        data_dir = tmp_path / "data"
        backup_dir = tmp_path / "backup"
        async with _app_session(data_dir, mock.port, backup_dir) as (app, service, client):
            state = await _wait_sync_done(client, expected_photos=2, timeout=15.0, desc="断线前 2 张同步完成")
            files_before = _backup_files(backup_dir)
            starts_before = _count_logs(state, SYNC_LOG_PREFIX)
            connected_before = state["status"]["connected_at"]

            # 强制踢掉全部 PTP/IP 连接（命令 + 事件），等后端感知断线
            dropped = await mock.drop_connections()
            assert dropped >= 2, dropped
            await _wait_for(
                client,
                lambda s: s["status"]["state"] != "connected",
                timeout=3.0,
                desc="后端感知连接断开",
            )

            # 断线退避期间新拍一张：事件通道已不存在，收不到 ObjectAdded
            missed = await mock.capture()
            missed_name = missed["filename"]
            assert missed_name == "DSCN0003.JPG"
            immediate = await _get_json(client, "/api/state")
            assert immediate["status"]["state"] != "connected"
            assert not any(p["filename"] == missed_name for p in immediate["photos"]), "断线期间不应有实时入库"

            # 约 2s 退避后自动重连，历史枚举把断线期间的新拍补齐
            state_after = await _wait_for(
                client,
                lambda s: s["status"]["state"] == "connected"
                and s["progress"]["phase"] == "done"
                and any(p["filename"] == missed_name for p in s["photos"])
                and _count_logs(s, SYNC_LOG_PREFIX) > starts_before,
                timeout=20.0,
                desc="drop_connections 后自动重连并补齐断线期间新拍",
            )
            photos = state_after["photos"]
            assert [p["filename"] for p in photos] == ["DSCN0003.JPG", "DSCN0002.JPG", "DSCN0001.JPG"]
            caught = next(p for p in photos if p["filename"] == missed_name)
            assert caught["source"] == "history", "断线期间的新拍由重连后的历史枚举补齐"
            assert caught["size"] == missed["size"]
            data_missed = mock.snapshot_object_bytes(missed["handle"])
            assert data_missed is not None
            assert Path(caught["backup_path"]).read_bytes() == data_missed
            assert caught["capture_time"] == _capture_time_of(missed["capture_date"])
            assert caught["has_thumb"] is True
            assert (await client.get(caught["thumb_url"])).status_code == 200
            assert (await client.get(caught["preview_url"])).content == data_missed

            # 日志体现：对象 5 个、待备份 1 张、已备份跳过 2 张、跳过非照片 2 个
            msgs = _log_messages(state_after)
            latest_sync = [m for m in msgs if m.startswith(SYNC_LOG_PREFIX)][-1]
            assert "相机对象 5 个，待备份 1 张，已备份跳过 2 张，跳过非照片 2 个" in latest_sync, latest_sync
            assert any("相机连接断开" in m for m in msgs), msgs
            assert any("已连接相机" in m for m in msgs), msgs
            assert state_after["status"]["connected_at"] != connected_before
            assert state_after["status"]["last_error"] is None

            # 原有两张不重下：只新增断线期间那一张，旧文件 mtime/size 不变
            files_after = _backup_files(backup_dir)
            new_files = set(files_after) - set(files_before)
            assert len(new_files) == 1 and next(iter(new_files)).endswith(missed_name), new_files
            for path, meta in files_before.items():
                assert files_after[path] == meta, f"已备份文件被重写: {path}"
            assert not [p for p in backup_dir.rglob("*") if p.name.endswith(".part")]


def test_drop_connections_reconnect_catches_up_capture(tmp_path):
    _run(_scenario_drop_reconnect(tmp_path), timeout=40.0)


# ---------------------------------------------------------------------------
# 8) restart / stop 无任务残留
# ---------------------------------------------------------------------------

_STEADY_KM_TASKS = Counter(
    {"km170-outbox": 1, "km170-supervisor": 1, "km170-worker": 1, "km170-heartbeat": 1}
)


async def _scenario_restart_stop(tmp_path: Path) -> None:
    async with _mock_camera(history_count=2, include_non_images=True) as mock:
        data_dir = tmp_path / "data"
        backup_dir = tmp_path / "backup"
        async with _app_session(data_dir, mock.port, backup_dir) as (app, service, client):
            expected_tasks = Counter(_STEADY_KM_TASKS)
            expected_tasks[f"ptpip-event-127.0.0.1:{mock.port}"] = 1
            state = await _wait_sync_done(client, expected_photos=2, timeout=15.0, desc="生命周期用例初始同步")
            old_session = service._session
            old_worker = service._worker_task
            old_hb = service._heartbeat_task
            assert old_session is not None and old_worker is not None and old_hb is not None
            old_client = old_session.client
            old_event_task = old_client._event_task
            assert old_event_task is not None and not old_event_task.done()
            assert old_client.is_connected and not old_worker.done() and not old_hb.done()
            assert service._connect_task is None
            assert _km_task_names() == expected_tasks, _km_task_names()

            # 第一次 restart：走 HTTP /api/camera/reconnect
            starts = _count_logs(state, SYNC_LOG_PREFIX)
            resp = await client.post("/api/camera/reconnect")
            assert resp.status_code == 200 and resp.json() == {"ok": True}, resp.text
            state1 = await _wait_new_sync_log(
                client, starts, "待备份 0 张，已备份跳过 2 张，跳过非照片 2 个", timeout=15.0, desc="API 重连完成"
            )
            await _wait_until(
                lambda: service._session is not None
                and service._session is not old_session
                and service._worker_task is not None
                and service._worker_task is not old_worker
                and service._heartbeat_task is not None
                and service._heartbeat_task is not old_hb,
                timeout=5.0,
                desc="旧会话/worker/心跳被新会话替换",
            )
            assert old_worker.done() and old_hb.done(), "restart 后旧 worker/心跳任务未退出"
            assert old_event_task.done(), "restart 后旧事件读取任务未退出"
            assert old_client.is_connected is False and old_client._event_task is None
            new_session = service._session
            new_worker = service._worker_task
            new_hb = service._heartbeat_task
            assert new_session is not None and new_worker is not None and new_hb is not None
            assert not new_worker.done() and not new_hb.done()
            assert service._connect_task is None
            assert _km_task_names() == expected_tasks, _km_task_names()
            await _wait_until(lambda: mock.status()["connections"] == 2, timeout=3.0, desc="旧连接关闭，仅新会话 2 条连接")

            # 第二次 restart：直接调用 service.restart()
            old2_worker = service._worker_task
            old2_hb = service._heartbeat_task
            old2_client = new_session.client
            old2_event_task = old2_client._event_task
            assert old2_event_task is not None and not old2_event_task.done()
            starts = _count_logs(state1, SYNC_LOG_PREFIX)
            await service.restart("测试再次重连")
            state2 = await _wait_new_sync_log(
                client, starts, "待备份 0 张，已备份跳过 2 张，跳过非照片 2 个", timeout=15.0, desc="第二次重连完成"
            )
            await _wait_until(
                lambda: service._session not in (None, new_session)
                and service._worker_task not in (None, old2_worker)
                and service._heartbeat_task not in (None, old2_hb),
                timeout=5.0,
                desc="第二次重连建立新会话",
            )
            assert old2_worker.done() and old2_hb.done(), "第二次 restart 后上一代 worker/心跳任务未退出"
            assert old2_event_task.done(), "第二次 restart 后上一代事件读取任务未退出"
            assert old2_client.is_connected is False
            assert _km_task_names() == expected_tasks, _km_task_names()
            assert all(not t.done() for t in _km_tasks())
            await _wait_until(lambda: mock.status()["connections"] == 2, timeout=3.0, desc="第二次重连后连接数=2")
            assert state2["photos"] == state["photos"]

            # stop：立即中断后台任务并清空引用
            t0 = time.monotonic()
            await service.stop()
            elapsed = time.monotonic() - t0
            assert elapsed < 5.0, f"stop 耗时过长: {elapsed:.2f}s"
            assert service._started is False and service._state == "disconnected"
            for attr in (
                "_supervisor_task",
                "_outbox_task",
                "_connect_task",
                "_session",
                "_worker_task",
                "_heartbeat_task",
            ):
                assert getattr(service, attr) is None, f"stop 后 {attr} 未清空"
            await _assert_no_km_tasks(timeout=3.0, desc="stop 后 km170/ptpip 任务全部退出")
            await _wait_until(lambda: mock.status()["connections"] == 0, timeout=3.0, desc="stop 后相机会话连接归零")
            # 幂等：再次 stop 不报错、仍无残留
            await service.stop()
            assert service._state == "disconnected"
            assert not _km_tasks()
        # lifespan 退出（再次调用 stop）后仍无残留
        await _assert_no_km_tasks(timeout=3.0, desc="lifespan 退出后无残留任务")
        assert not _km_tasks()


def test_restart_stop_no_leftover_tasks(tmp_path):
    _run(_scenario_restart_stop(tmp_path), timeout=40.0)


async def _scenario_stop_during_backoff(tmp_path: Path) -> None:
    # 占用后立即释放一个本地端口：连接必然被拒绝，supervisor 随即进入 2s 退避
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        dead_port = int(sock.getsockname()[1])
    data_dir = tmp_path / "data"
    backup_dir = tmp_path / "backup"
    _seed_config(data_dir, dead_port, backup_dir)
    app = create_app(data_dir)
    service = app.state.service
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url=BASE_URL,
        trust_env=False,
        timeout=10.0,
    )
    try:
        async with app.router.lifespan_context(app):
            try:
                await _wait_for(
                    client,
                    lambda s: any(
                        ("连接相机失败" in x["message"]) or ("连接相机超时" in x["message"])
                        for x in s["logs"]
                    ),
                    timeout=12.0,
                    desc="连接被拒后记录失败日志",
                )
                assert _km_task_names() == Counter({"km170-outbox": 1, "km170-supervisor": 1}), _km_task_names()
                t0 = time.monotonic()
                await service.stop()
                elapsed = time.monotonic() - t0
                assert elapsed < 1.5, f"stop 未打断退避等待，耗时 {elapsed:.2f}s"
                assert service._started is False and service._state == "disconnected"
                for attr in (
                    "_supervisor_task",
                    "_outbox_task",
                    "_connect_task",
                    "_session",
                    "_worker_task",
                    "_heartbeat_task",
                ):
                    assert getattr(service, attr) is None, f"退避中 stop 后 {attr} 未清空"
                await _assert_no_km_tasks(timeout=2.0, desc="退避中 stop 后无残留任务")
                await service.stop()  # 幂等
            finally:
                await service.stop()
        await _assert_no_km_tasks(timeout=2.0, desc="lifespan 退出后无残留任务")
    finally:
        await service.stop()
        await client.aclose()


def test_stop_during_backoff_no_leftover_tasks(tmp_path):
    _run(_scenario_stop_during_backoff(tmp_path), timeout=25.0)


async def _scenario_stop_during_connect(tmp_path: Path) -> None:
    handler_tasks: set[asyncio.Task] = set()

    async def _silent_server(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """接受 TCP 但永不回 PTP/IP 握手，让客户端停留在 connect() 握手读取阶段。"""
        task = asyncio.current_task()
        if task is not None:
            handler_tasks.add(task)
        try:
            while await reader.read(1024):
                pass
        except Exception:
            pass
        finally:
            with contextlib.suppress(Exception):
                writer.close()
            if task is not None:
                handler_tasks.discard(task)

    server = await asyncio.start_server(_silent_server, "127.0.0.1", 0)
    port = int(server.sockets[0].getsockname()[1])
    data_dir = tmp_path / "data"
    backup_dir = tmp_path / "backup"
    _seed_config(data_dir, port, backup_dir)
    app = create_app(data_dir)
    service = app.state.service
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url=BASE_URL,
        trust_env=False,
        timeout=10.0,
    )
    try:
        async with app.router.lifespan_context(app):
            try:
                await _wait_for(
                    client,
                    lambda s: s["status"]["state"] == "connecting"
                    and service._connect_task is not None
                    and not service._connect_task.done(),
                    timeout=5.0,
                    desc="connect() 握手进行中",
                )
                assert _km_task_names().get("km170-connect", 0) == 1, _km_task_names()
                t0 = time.monotonic()
                await service.stop()
                elapsed = time.monotonic() - t0
                assert elapsed < 3.0, f"连接中 stop 耗时过长: {elapsed:.2f}s"
                assert service._started is False and service._state == "disconnected"
                for attr in (
                    "_supervisor_task",
                    "_outbox_task",
                    "_connect_task",
                    "_session",
                    "_worker_task",
                    "_heartbeat_task",
                ):
                    assert getattr(service, attr) is None, f"连接中 stop 后 {attr} 未清空"
                await _assert_no_km_tasks(timeout=2.0, desc="连接中 stop 后无残留任务")
                await service.stop()  # 幂等
            finally:
                await service.stop()
        await _assert_no_km_tasks(timeout=2.0, desc="lifespan 退出后无残留任务")
    finally:
        await service.stop()
        await client.aclose()
        server.close()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(server.wait_closed(), timeout=3.0)
        for task in list(handler_tasks):
            task.cancel()
        if handler_tasks:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(asyncio.gather(*handler_tasks, return_exceptions=True), timeout=2.0)


def test_stop_during_connect_no_leftover_tasks(tmp_path):
    _run(_scenario_stop_during_connect(tmp_path), timeout=25.0)


async def _scenario_restart_interrupts_backoff(tmp_path: Path) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        dead_port = int(sock.getsockname()[1])
    # 0 张照片：只需完成连接与空枚举，尽量排除图片下载耗时对 1.8s 阈值的干扰
    async with _mock_camera(history_count=0, include_non_images=False) as mock:
        data_dir = tmp_path / "data"
        backup_dir = tmp_path / "backup"
        _seed_config(data_dir, dead_port, backup_dir)
        app = create_app(data_dir)
        service = app.state.service
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url=BASE_URL,
            trust_env=False,
            timeout=10.0,
        )
        try:
            async with app.router.lifespan_context(app):
                try:
                    await _wait_for(
                        client,
                        lambda s: any(
                            ("连接相机失败" in x["message"]) or ("连接相机超时" in x["message"])
                            for x in s["logs"]
                        ),
                        timeout=12.0,
                        desc="死端口连接失败并进入退避",
                    )
                    assert _km_task_names() == Counter({"km170-outbox": 1, "km170-supervisor": 1}), _km_task_names()

                    # 退避中修改相机地址：PUT 内部 restart 必须立即打断 2s 退避，而不是等退避结束
                    t0 = time.monotonic()
                    resp = await client.put(
                        "/api/config", json={"camera_ip": "127.0.0.1", "camera_port": mock.port}
                    )
                    assert resp.status_code == 200, resp.text
                    state = await _wait_sync_done(
                        client, expected_photos=0, timeout=1.9, desc="退避中 restart 后立即重连并完成空枚举"
                    )
                    elapsed = time.monotonic() - t0
                    assert elapsed < 1.8, f"restart 未打断退避等待，耗时 {elapsed:.2f}s"
                    assert state["status"]["camera_port"] == mock.port
                    assert state["status"]["camera_name"] == "Nikon KeyMission 170"
                    expected = Counter(_STEADY_KM_TASKS)
                    expected[f"ptpip-event-127.0.0.1:{mock.port}"] = 1
                    assert service._connect_task is None
                    assert _km_task_names() == expected, _km_task_names()
                    assert all(not t.done() for t in _km_tasks())
                finally:
                    await service.stop()
            await _assert_no_km_tasks(timeout=2.0, desc="退避中 restart 后 stop 无残留任务")
        finally:
            await service.stop()
            await client.aclose()


def test_restart_interrupts_backoff_no_leftover_tasks(tmp_path):
    _run(_scenario_restart_interrupts_backoff(tmp_path), timeout=25.0)


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q", "-p", "no:cacheprovider"]))
