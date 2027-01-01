"""mock_camera.py（模拟相机）与 PtpIpClient 互通快速测试。

运行（PowerShell，项目根目录）：
    python -m pip install -r requirements.txt pytest httpx
    python -m pytest tests\\test_mock_camera.py -q -p no:cacheprovider

说明：
  * 环境未安装 pytest-asyncio，异步用例统一用 ``asyncio.run`` 驱动；
  * 所有用例使用 port=0（OS 自动分配空闲端口）与 320x240 小图以保持快速；
  * 本机系统代理会劫持回环地址：httpx 客户端一律 trust_env=False；
  * 每个用例在 finally 中停止自己启动的 MockCameraServer，并关闭自建客户端。
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from mock_camera import MockCameraServer  # noqa: E402
from ptpip import (  # noqa: E402
    PTP_EC_OBJECT_ADDED,
    PtpConnectionError,
    PtpError,
    PtpIpClient,
    is_image_info,
    normalize_ptp_time,
)

CAMERA_NAME = "Nikon KeyMission 170"
CAMERA_GUID = bytes(range(0x10, 0x20))
STORAGE_ID = 0x00010001
SMALL_W, SMALL_H = 320, 240
LIST_OBJECT_KEYS = {"handle", "filename", "format_code", "is_image", "capture_date", "size"}
STATUS_KEYS = {"connections", "events_sent", "get_device_info_count", "objects"}
PTP_TIME_RE = re.compile(r"^\d{8}T\d{6}$")
# 与 mock_camera.py:94-95 的控制面限制保持一致
HTTP_MAX_BODY = 64 * 1024
HTTP_MAX_HEADERS = 100


# ---------------------------------------------------------------------------
# 通用辅助
# ---------------------------------------------------------------------------

def _make_client(port: int, **kwargs) -> PtpIpClient:
    """创建带短超时的客户端，避免真实缺陷时用例长时间挂起。"""
    kwargs.setdefault("connect_timeout", 3.0)
    kwargs.setdefault("io_timeout", 3.0)
    return PtpIpClient("127.0.0.1", port, **kwargs)


async def _start_server(**kwargs) -> MockCameraServer:
    params = dict(port=0, control_port=None, history_count=4, width=SMALL_W, height=SMALL_H)
    params.update(kwargs)
    server = MockCameraServer(**params)
    await server.start()
    return server


async def _close_client(*clients: PtpIpClient | None) -> None:
    for client in clients:
        if client is not None:
            with contextlib.suppress(Exception):
                await client.close()


async def _stop_server(*servers: MockCameraServer | None) -> None:
    for server in servers:
        if server is not None:
            with contextlib.suppress(Exception):
                await server.stop()


async def _wait_until(predicate, timeout: float = 3.0, interval: float = 0.02) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(interval)
    return bool(predicate())


async def _raw_http(port: int, raw: bytes, timeout: float = 5.0) -> tuple[int, dict]:
    """把 raw 原样写入控制面 TCP 连接，返回 (HTTP 状态码, JSON body)。"""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(raw)
        await writer.drain()
        data = await asyncio.wait_for(reader.read(), timeout=timeout)
    finally:
        with contextlib.suppress(Exception):
            writer.close()
    head, _, body = data.partition(b"\r\n\r\n")
    status = int(head.split(b"\r\n", 1)[0].split()[1])
    return status, json.loads(body.decode("utf-8"))


# ---------------------------------------------------------------------------
# 1. 握手、存储与句柄顺序
# ---------------------------------------------------------------------------

def test_handshake_storage_and_handle_order():
    """动态空闲端口、小尺寸；握手/设备名/存储/句柄升序=旧→新；GetDeviceInfo 型号一致。"""

    async def run():
        server = MockCameraServer(
            port=0, control_port=None, history_count=4, width=SMALL_W, height=SMALL_H
        )
        client = None
        try:
            assert server.port is None
            await server.start()
            assert isinstance(server.port, int) and server.port > 0
            assert server.control_port is None

            client = _make_client(
                server.port, friendly_name="pytest-km170", client_guid=bytes(range(0x40, 0x50))
            )
            await client.connect()
            assert client.is_connected is True
            assert client.camera_name == CAMERA_NAME
            assert client.camera_guid == CAMERA_GUID and len(client.camera_guid) == 16
            assert client.protocol_version == (1, 0)
            assert client.connection_number >= 1

            # 事件通道握手后模拟相机主动发 PING，客户端应自动回 PONG
            assert await _wait_until(lambda: server.pongs_received >= 1), "事件通道 PING/PONG 未完成"

            # GetDeviceInfo 数据集中的厂牌/型号与握手名称一致
            device_info = await client.get_device_info()
            assert isinstance(device_info, bytes) and device_info
            assert "Nikon Corporation".encode("utf-16-le") in device_info
            assert CAMERA_NAME.encode("utf-16-le") in device_info
            assert server.get_device_info_count == 1

            # 存储卡与句柄
            storage_ids = await client.get_storage_ids()
            assert storage_ids == [STORAGE_ID]
            handles = await client.get_object_handles(storage_ids[0])
            assert handles == [1, 2, 3, 4, 5, 6]
            assert handles == sorted(handles)

            objects = server.list_objects()
            assert [o["handle"] for o in objects] == handles
            photos = [o for o in objects if o["is_image"]]
            assert [o["filename"] for o in photos] == [f"DSCN{i:04d}.JPG" for i in range(1, 5)]
            photo_times = [normalize_ptp_time(o["capture_date"]) for o in photos]
            assert all(photo_times)
            assert photo_times == sorted(photo_times) and len(set(photo_times)) == len(photos)
            # 句柄升序 = 拍摄时间从旧到新（MP4/THM 拍摄时间相同，按句柄稳定排序）
            by_time = [o["handle"] for o in sorted(objects, key=lambda o: (o["capture_date"], o["handle"]))]
            assert by_time == handles
        finally:
            await _close_client(client)
            await _stop_server(server)

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 2. GetObjectInfo / GetObject 与过滤
# ---------------------------------------------------------------------------

def test_object_info_fields_and_get_object_bytes_match_snapshot():
    """GetObjectInfo 字段（文件名/时间/尺寸/size）与 GetObjectBytes == snapshot_object_bytes。"""

    async def run():
        # chunk_size=4096：对象被拆为多个 Data 包 + 最后一个 End 包，同时覆盖分块传输路径
        server = await _start_server(history_count=4, chunk_size=4096)
        client = None
        try:
            client = _make_client(server.port)
            await client.connect()
            handles = await client.get_object_handles(STORAGE_ID)
            assert handles == [1, 2, 3, 4, 5, 6]
            registry = {o["handle"]: o for o in server.list_objects()}
            infos = {}
            for handle in handles:
                info = await client.get_object_info(handle)
                obj = registry[handle]
                infos[handle] = info
                assert info.filename == obj["filename"]
                assert info.capture_date == obj["capture_date"]
                assert info.modification_date == obj["capture_date"]
                assert normalize_ptp_time(info.capture_date) is not None
                assert info.storage_id == STORAGE_ID
                assert info.format_code == obj["format_code"]
                assert info.size == obj["size"] == len(server.snapshot_object_bytes(handle))

                data = await client.get_object_bytes(handle)
                assert data == server.snapshot_object_bytes(handle)
                assert len(data) == info.size

            # 小尺寸照片：320x240、24 位、完整 JPEG（FFD8..FFD9），体积大于 chunk_size
            photo_handles = [h for h in handles if infos[h].filename.endswith(".JPG")]
            assert photo_handles == [1, 2, 3, 4]
            for handle in photo_handles:
                info = infos[handle]
                assert (info.width, info.height) == (SMALL_W, SMALL_H)
                assert info.bit_depth == 24
                assert info.format_code == 0x3801
                data = server.snapshot_object_bytes(handle)
                assert data[:2] == b"\xff\xd8" and data[-2:] == b"\xff\xd9"
                assert len(data) > 4096

            # 干扰项元数据仍应可解析（MP4 1920x1080 / THM 160x120）
            by_name = {i.filename: i for i in infos.values()}
            mp4, thm = by_name["DSCN0101.MP4"], by_name["DSCN0101.THM"]
            assert (mp4.width, mp4.height) == (1920, 1080) and mp4.format_code == 0x300D
            assert (thm.width, thm.height) == (160, 120)

            # 未知句柄 → InvalidObjectHandle(0x2009)，且不影响后续事务/连接
            for call in (client.get_object_info, client.get_object_bytes):
                with pytest.raises(PtpError) as ei:
                    await call(999)
                assert ei.value.code == 0x2009
            assert client.is_connected is True
            assert await client.get_object_handles(STORAGE_ID) == handles
        finally:
            await _close_client(client)
            await _stop_server(server)

    asyncio.run(run())


def test_filter_skips_mp4_and_thm():
    """客户端过滤规则（is_image_info）跳过 MP4 与 THM；THM 是 JPEG 格式码，必须靠扩展名排除。"""

    async def run():
        server = await _start_server(history_count=3)
        client = None
        try:
            client = _make_client(server.port)
            await client.connect()
            handles = await client.get_object_handles(STORAGE_ID)
            assert handles == [1, 2, 3, 4, 5]
            infos = [await client.get_object_info(h) for h in handles]
            by_name = {i.filename: i for i in infos}
            assert set(by_name) == {
                "DSCN0001.JPG", "DSCN0002.JPG", "DSCN0003.JPG", "DSCN0101.MP4", "DSCN0101.THM",
            }
            # 可备份照片 = 3 张 JPG；MP4 与 THM 均被过滤
            kept = [i for i in infos if is_image_info(i)]
            assert [i.filename for i in kept] == ["DSCN0001.JPG", "DSCN0002.JPG", "DSCN0003.JPG"]
            mp4, thm = by_name["DSCN0101.MP4"], by_name["DSCN0101.THM"]
            assert mp4.format_code == 0x300D and is_image_info(mp4) is False
            assert thm.format_code == 0x3801 and is_image_info(thm) is False   # 扩展名 .THM 排除

            # 相机侧按格式码过滤：0x3801 会包含 .THM（它本身就是 JPEG 数据），必须叠加扩展名规则
            assert await client.get_object_handles(STORAGE_ID, 0x3801) == [1, 2, 3, 5]
            assert await client.get_object_handles(STORAGE_ID, 0x300D) == [4]

            # 干扰项真实存在且可完整下载（证明过滤发生在客户端规则，而非相机隐藏了它们）
            thm_handle = next(h for h, i in zip(handles, infos) if i.filename == "DSCN0101.THM")
            mp4_handle = next(h for h, i in zip(handles, infos) if i.filename == "DSCN0101.MP4")
            thm_bytes = await client.get_object_bytes(thm_handle)
            mp4_bytes = await client.get_object_bytes(mp4_handle)
            assert thm_bytes == server.snapshot_object_bytes(thm_handle)
            assert thm_bytes[:2] == b"\xff\xd8"
            assert mp4_bytes == server.snapshot_object_bytes(mp4_handle)
            assert mp4_bytes[4:8] == b"ftyp"
        finally:
            await _close_client(client)
            await _stop_server(server)

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 3. list_objects 与 capture 事件
# ---------------------------------------------------------------------------

def test_list_objects_fields_and_snapshot():
    """list_objects() 字段完整、句柄升序、size 与 snapshot 一致；include_non_images 可关闭干扰项。"""

    async def run():
        server = await _start_server(history_count=3)
        server_plain = None
        try:
            objects = server.list_objects()
            assert [o["handle"] for o in objects] == [1, 2, 3, 4, 5]
            assert [
                (o["filename"], o["format_code"], o["is_image"]) for o in objects
            ] == [
                ("DSCN0001.JPG", 0x3801, True),
                ("DSCN0002.JPG", 0x3801, True),
                ("DSCN0003.JPG", 0x3801, True),
                ("DSCN0101.MP4", 0x300D, False),
                ("DSCN0101.THM", 0x3801, False),
            ]
            for obj in objects:
                assert set(obj) == LIST_OBJECT_KEYS
                assert PTP_TIME_RE.match(obj["capture_date"])
                data = server.snapshot_object_bytes(obj["handle"])
                assert isinstance(data, bytes) and len(data) == obj["size"] > 0
            assert server.snapshot_object_bytes(0) is None
            assert server.snapshot_object_bytes(999) is None
            assert server.status()["objects"] == objects

            # include_non_images=False：只生成照片，无 MP4/THM；后续 capture 句柄继续递增
            server_plain = await _start_server(history_count=2, include_non_images=False)
            plain = server_plain.list_objects()
            assert [o["filename"] for o in plain] == ["DSCN0001.JPG", "DSCN0002.JPG"]
            assert all(o["is_image"] for o in plain)
            captured = await server_plain.capture()
            assert captured["handle"] == 3 and captured["filename"] == "DSCN0003.JPG"
        finally:
            await _stop_server(server, server_plain)

    asyncio.run(run())


def test_capture_increments_handle_and_emits_object_added():
    """await cam.capture()：新句柄递增、时间更新，事件通道收到 ObjectAdded(0x4002,[handle])。"""

    async def run():
        server = await _start_server(history_count=2)   # 1,2 照片；3 MP4；4 THM
        client = None
        events: list[tuple[int, list[int]]] = []
        try:
            client = _make_client(
                server.port,
                event_callback=lambda code, params: events.append((code, list(params))),
            )
            await client.connect()
            assert await _wait_until(lambda: server.pongs_received >= 1)

            before = server.list_objects()
            assert [o["handle"] for o in before] == [1, 2, 3, 4]
            last_time = max(o["capture_date"] for o in before)

            first = await server.capture()
            assert set(first) == {"handle", "filename", "capture_date", "size"}
            assert first["handle"] == 5 and first["filename"] == "DSCN0003.JPG"
            assert first["capture_date"] > last_time and PTP_TIME_RE.match(first["capture_date"])
            snap = server.snapshot_object_bytes(5)
            assert first["size"] == len(snap) > 1000
            assert snap[:2] == b"\xff\xd8" and snap[-2:] == b"\xff\xd9"

            assert await _wait_until(lambda: len(events) >= 1), "未在事件通道收到 ObjectAdded"
            assert events[0] == (PTP_EC_OBJECT_ADDED, [5])
            assert server.events_sent == 1

            # 连续第二次拍摄：即使处于同一自然秒，capture_date 也必须严格递增
            second = await server.capture()
            assert second["handle"] == 6 and second["filename"] == "DSCN0004.JPG"
            assert second["capture_date"] > first["capture_date"]
            assert await _wait_until(lambda: len(events) >= 2), "第二张新拍未收到 ObjectAdded"
            assert events[1] == (PTP_EC_OBJECT_ADDED, [6])
            assert server.events_sent == 2

            objects = server.list_objects()
            assert [o["handle"] for o in objects] == [1, 2, 3, 4, 5, 6]
            assert [o["filename"] for o in objects[-2:]] == ["DSCN0003.JPG", "DSCN0004.JPG"]

            # 客户端可立即枚举并读取新拍对象
            handles = await client.get_object_handles(STORAGE_ID)
            assert handles == [1, 2, 3, 4, 5, 6]
            info = await client.get_object_info(first["handle"])
            assert (info.filename, info.size) == (first["filename"], first["size"])
            assert await client.get_object_bytes(first["handle"]) == snap
        finally:
            await _close_client(client)
            await _stop_server(server)

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 4. HTTP 控制面
# ---------------------------------------------------------------------------

def test_control_plane_status_capture_and_disconnect():
    """HTTP 控制面：GET /status、POST /capture、POST /disconnect 与事件/断线联动（httpx trust_env=False）。"""

    async def run():
        server = await _start_server(history_count=2, control_port=0)
        client = None
        events: list[tuple[int, list[int]]] = []
        disconnects: list[str] = []
        disconnected = asyncio.Event()
        try:
            assert server.control_port not in (None, 0)
            assert server.control_port != server.port
            base_url = f"http://127.0.0.1:{server.control_port}"

            client = _make_client(
                server.port,
                event_callback=lambda code, params: events.append((code, list(params))),
                disconnect_callback=lambda reason: (disconnects.append(reason), disconnected.set()),
            )
            await client.connect()
            assert await _wait_until(lambda: server.pongs_received >= 1)

            async with httpx.AsyncClient(base_url=base_url, trust_env=False, timeout=5.0) as http:
                resp = await http.get("/status")
                assert resp.status_code == 200
                status = resp.json()
                assert set(status) == STATUS_KEYS
                assert status["connections"] == 2
                assert status["events_sent"] == 0
                assert status["get_device_info_count"] == 0
                assert status["objects"] == server.list_objects()
                assert len(status["objects"]) == 4

                # 心跳命令计入 get_device_info_count
                await client.get_device_info()
                status = (await http.get("/status")).json()
                assert status["get_device_info_count"] == 1

                # POST /capture（容忍任意 JSON body）→ 新对象 + 事件广播
                resp = await http.post("/capture", content=b'{"ignored": true}')
                assert resp.status_code == 200
                captured = resp.json()
                assert set(captured) == {"handle", "filename", "capture_date", "size"}
                assert captured["handle"] == 5 and captured["filename"] == "DSCN0003.JPG"
                assert await _wait_until(lambda: len(events) >= 1), "HTTP /capture 未广播 ObjectAdded"
                assert events == [(PTP_EC_OBJECT_ADDED, [5])]
                status = (await http.get("/status")).json()
                assert status["events_sent"] == 1
                assert len(status["objects"]) == 5
                assert status["objects"][-1]["handle"] == 5
                assert status["objects"][-1]["size"] == captured["size"]

                # 查询串被忽略；未知路径 → 404 JSON
                assert (await http.get("/status?verbose=1")).status_code == 200
                resp = await http.get("/no-such-path")
                assert resp.status_code == 404 and "error" in resp.json()

                # POST /disconnect → 强制断开全部 PTP/IP 连接并触发客户端断线回调
                resp = await http.post("/disconnect")
                assert resp.status_code == 200 and resp.json() == {"dropped": 2}
                await asyncio.wait_for(disconnected.wait(), timeout=3.0)
                assert client.is_connected is False
                assert len(disconnects) == 1 and disconnects[0]

                status = (await http.get("/status")).json()
                assert status["connections"] == 0
                assert status["events_sent"] == 1
                assert (await http.post("/disconnect")).json() == {"dropped": 0}

                # 断线期间新拍仍落库（handle 继续递增），但无人可广播 → events_sent 不变
                resp = await http.post("/capture")
                assert resp.status_code == 200
                captured2 = resp.json()
                assert captured2["handle"] == 6 and captured2["filename"] == "DSCN0004.JPG"
                status = (await http.get("/status")).json()
                assert len(status["objects"]) == 6
                assert status["events_sent"] == 1
        finally:
            await _close_client(client)
            await _stop_server(server)

    asyncio.run(run())


def test_control_plane_http_limits_and_errors():
    """控制面限制：100 个头部/64KiB body 为上限，超限分别 400/413；畸形请求 400；未知路由 404。"""

    async def run():
        server = await _start_server(history_count=1, control_port=0)
        try:
            port = server.control_port
            assert port not in (None, 0)

            status, payload = await _raw_http(port, b"GET /status HTTP/1.1\r\nHost: x\r\n\r\n")
            assert status == 200
            assert set(payload) == STATUS_KEYS
            assert payload["connections"] == 0 and len(payload["objects"]) == 3

            # 畸形请求行（不发送多余字节，避免服务端带未读数据关闭）→ 400
            status, payload = await _raw_http(port, b"BADLINE\r\n")
            assert status == 400 and payload == {"error": "bad request"}

            # 头部数量上限 100（含 Host）：100 个放行，101 个 → 400
            ok_headers = b"GET /status HTTP/1.1\r\nHost: x\r\n" + b"".join(
                b"X-Pad-%d: 1\r\n" % i for i in range(HTTP_MAX_HEADERS - 1)
            ) + b"\r\n"
            assert (await _raw_http(port, ok_headers))[0] == 200
            too_many = b"GET /status HTTP/1.1\r\nHost: x\r\n" + b"".join(
                b"X-Pad-%d: 1\r\n" % i for i in range(HTTP_MAX_HEADERS)
            )
            status, payload = await _raw_http(port, too_many)
            assert status == 400 and payload == {"error": "too many headers"}

            # 请求体上限 64KiB：恰好 65536 字节放行并完成拍摄；声明 65537 → 413 且不拍摄
            body = b"x" * HTTP_MAX_BODY
            at_limit = (
                b"POST /capture HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n" % len(body)
            ) + body
            status, payload = await _raw_http(port, at_limit)
            assert status == 200
            assert payload["handle"] == 4 and payload["filename"] == "DSCN0002.JPG"

            over_limit = (
                b"POST /capture HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n"
                % (HTTP_MAX_BODY + 1)
            )
            status, payload = await _raw_http(port, over_limit)
            assert status == 413 and payload == {"error": "request body too large"}

            status, payload = await _raw_http(port, b"GET /status HTTP/1.1\r\nHost: x\r\n\r\n")
            assert status == 200 and len(payload["objects"]) == 4   # 413 未触发拍摄

            # 路径/方法不匹配 → 404；畸形/超限请求后服务仍可用
            for raw in (
                b"GET /nope HTTP/1.1\r\nHost: x\r\n\r\n",
                b"POST /status HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n",
                b"GET /capture HTTP/1.1\r\nHost: x\r\n\r\n",
            ):
                status, payload = await _raw_http(port, raw)
                assert status == 404 and payload == {"error": "not found"}
            status, payload = await _raw_http(port, b"GET /status HTTP/1.1\r\nHost: x\r\n\r\n")
            assert status == 200 and len(payload["objects"]) == 4
        finally:
            await _stop_server(server)

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 5. 断线、生命周期与 CLI
# ---------------------------------------------------------------------------

def test_drop_connections_disconnects_and_allows_reconnect():
    """drop_connections()：断开全部 PTP/IP 连接（返回数量）、触发断线回调；之后可重连。"""

    async def run():
        server = await _start_server(history_count=2)
        client = client2 = None
        reasons: list[str] = []
        disconnected = asyncio.Event()
        try:
            client = _make_client(
                server.port,
                disconnect_callback=lambda reason: (reasons.append(reason), disconnected.set()),
            )
            await client.connect()
            assert await _wait_until(lambda: server.pongs_received >= 1)
            handles = await client.get_object_handles(STORAGE_ID)
            assert handles == [1, 2, 3, 4]
            first_conn_no = client.connection_number

            dropped = await server.drop_connections()
            assert dropped == 2                     # 命令通道 + 事件通道
            await asyncio.wait_for(disconnected.wait(), timeout=3.0)
            assert client.is_connected is False
            assert len(reasons) == 1 and isinstance(reasons[0], str) and reasons[0]
            assert server.status()["connections"] == 0
            assert await server.drop_connections() == 0    # 幂等：无连接可断

            with pytest.raises(PtpConnectionError):
                await client.get_storage_ids()

            # 主动 close 不会重复触发断线回调
            await client.close()
            client = None
            await asyncio.sleep(0.05)
            assert len(reasons) == 1

            # 模拟相机仍可接受新连接，对象表与连接号保持连续
            client2 = _make_client(server.port)
            await client2.connect()
            assert client2.is_connected is True
            assert client2.connection_number == first_conn_no + 1
            assert await client2.get_storage_ids() == [STORAGE_ID]
            assert await client2.get_object_handles(STORAGE_ID) == handles
        finally:
            await _close_client(client, client2)
            await _stop_server(server)

    asyncio.run(run())


def test_stop_releases_ports_and_reclaims_tasks():
    """stop()：取消自动拍摄任务、关闭连接与监听、释放端口；stop 幂等且可再次 start()。"""

    async def run():
        server = MockCameraServer(
            port=0, control_port=0, history_count=2, auto_interval=0.2,
            width=SMALL_W, height=SMALL_H,
        )
        client = client2 = rebind = None
        events: list[tuple[int, list[int]]] = []

        def mock_tasks() -> list[str]:
            current = asyncio.current_task()
            leftovers = []
            for task in asyncio.all_tasks():
                if task is current or task.done():
                    continue
                qual = getattr(task.get_coro(), "__qualname__", "")
                if task.get_name() == "mock-auto-capture" or "MockCameraServer" in qual:
                    leftovers.append(f"{task.get_name()}:{qual}")
            return leftovers

        try:
            await server.start()
            ptp_port, ctrl_port = server.port, server.control_port
            assert ptp_port and ctrl_port and ptp_port != ctrl_port

            client = _make_client(
                server.port,
                event_callback=lambda code, params: events.append((code, list(params))),
            )
            await client.connect()
            # 自动拍摄任务应实际运行并广播事件（间隔 0.2s 远大于 connect() 耗时，首张必为句柄 5）
            assert await _wait_until(lambda: len(events) >= 1, timeout=4.0), "自动拍摄未产生事件"
            assert events[0] == (PTP_EC_OBJECT_ADDED, [5])
            assert server._auto_task is not None and not server._auto_task.done()
            assert [o["handle"] for o in server.list_objects()][:5] == [1, 2, 3, 4, 5]

            started = time.monotonic()
            await server.stop()
            elapsed = time.monotonic() - started
            assert elapsed < 2.0, f"stop() 耗时过长：{elapsed:.2f}s"
            assert server._auto_task is None
            assert server._ptp_server is None and server._control_server is None
            # 停止时对象表完整保留，供再次 start() 复用（不重复生成）
            objects_after_stop = server.list_objects()
            assert [o["handle"] for o in objects_after_stop][:5] == [1, 2, 3, 4, 5]

            await _close_client(client)
            client = None
            assert await _wait_until(lambda: not mock_tasks(), timeout=1.5), mock_tasks()
            assert mock_tasks() == []

            # 端口已释放：旧 PTP 端口拒绝连接
            # 注意：Windows 回环对已关闭端口约 2 秒后才返回 ConnectionRefusedError（SYN 重试），
            # 因此探测超时需大于 2 秒；若端口仍在监听则会立即连接成功。
            refused = False
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection("127.0.0.1", ptp_port), timeout=5.0
                )
            except TimeoutError:
                pytest.fail(f"stop() 后连接旧端口 {ptp_port} 超时（端口未按预期拒绝连接）")
            except OSError:
                refused = True
            else:
                writer.close()
                with contextlib.suppress(Exception):
                    await writer.wait_closed()
            assert refused, f"stop() 后旧 PTP 端口 {ptp_port} 仍可连接"

            # 同一 PTP 端口与控制端口可立即重新绑定（动态端口确实已归还 OS）
            rebind = MockCameraServer(
                port=ptp_port, control_port=ctrl_port, history_count=0,
                include_non_images=False, width=SMALL_W, height=SMALL_H,
            )
            await rebind.start()
            assert rebind.port == ptp_port and rebind.control_port == ctrl_port
            await rebind.stop()
            rebind = None

            # stop() 幂等；再次 start() 不重复生成对象，仍可正常服务
            started = time.monotonic()
            await server.stop()
            assert time.monotonic() - started < 1.0
            server.auto_interval = 0.0      # 二次启动不启用自动拍摄，保持对象表稳定
            await server.start()
            assert server.list_objects() == objects_after_stop
            client2 = _make_client(server.port)
            await client2.connect()
            assert await client2.get_storage_ids() == [STORAGE_ID]
            assert await client2.get_object_handles(STORAGE_ID) == [
                o["handle"] for o in objects_after_stop
            ]
            await client2.close()
            client2 = None
        finally:
            await _close_client(client, client2)
            await _stop_server(rebind)
            await _stop_server(server)

    asyncio.run(run())


def test_cli_help_subprocess():
    """CLI：python mock_camera.py --help 退出码 0，帮助文本包含关键参数。"""
    env = os.environ.copy()
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env["PYTHONUTF8"] = "1"
    proc = subprocess.run(
        [sys.executable, str(ROOT / "mock_camera.py"), "--help"],
        cwd=str(ROOT), env=env, capture_output=True, timeout=20,
    )
    assert proc.returncode == 0, proc.stderr.decode("utf-8", errors="replace")
    stdout = proc.stdout.decode("utf-8", errors="replace")
    assert proc.stderr == b""
    for flag in (
        "--host", "--port", "--history", "--interval", "--control-port",
        "--no-control", "--chunk-delay-ms", "--chunk-size", "--width", "--height",
    ):
        assert flag in stdout, f"--help 缺少关键参数 {flag}"
    assert "KeyMission 170" in stdout


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
