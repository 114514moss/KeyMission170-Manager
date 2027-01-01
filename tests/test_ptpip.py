"""ptpip.py（协议层）与 mock_camera.py（模拟相机）的单元/集成测试。

运行（PowerShell，项目根目录）：
    python -m pip install -r requirements.txt pytest httpx
    python -m pytest tests\\test_ptpip.py -q -p no:cacheprovider

说明：环境未安装 pytest-asyncio，所有异步用例都用 ``asyncio.run`` 驱动；
模拟相机一律使用 port=0（OS 自动分配），不依赖 15740 等固定端口。
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import socket
import struct
import sys
from dataclasses import replace
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import ptpip  # noqa: E402
from mock_camera import MockCameraServer  # noqa: E402
from ptpip import (  # noqa: E402
    PTP_RC_OK,
    PtpConnectionError,
    PtpDataError,
    PtpError,
    PtpIpClient,
    PtpIpError,
    PtpTimeoutError,
    ObjectInfo,
    is_image_info,
    normalize_ptp_time,
    unpack_object_info,
)

PTP_EC_OBJECT_ADDED = 0x4002


# ---------------------------------------------------------------------------
# 通用辅助
# ---------------------------------------------------------------------------

async def _start_server(**kwargs) -> MockCameraServer:
    """启动一个进程内模拟相机；默认用较小的图片尺寸以加快测试。"""
    params = dict(port=0, control_port=None, history_count=4, width=640, height=480)
    params.update(kwargs)
    server = MockCameraServer(**params)
    await server.start()
    return server


async def _stop_server(server: MockCameraServer) -> None:
    with contextlib.suppress(Exception):
        await server.stop()


def _make_info(
    filename: str = "DSCN0001.JPG",
    format_code: int = 0x3801,
    **overrides,
) -> ObjectInfo:
    base = ObjectInfo(
        storage_id=0x00010001, format_code=format_code, protection_status=0, size=1000,
        thumb_format=0, thumb_size=0, thumb_width=0, thumb_height=0, width=640, height=480,
        bit_depth=24, parent_object=0, association_type=0, association_desc=0, sequence_number=1,
        filename=filename, capture_date="20260101T120000", modification_date="20260101T120000",
    )
    return replace(base, **overrides) if overrides else base


def _pack_ptp_string(text: str) -> bytes:
    """测试侧独立的 PTP String 打包器（与实现分离，避免循环验证）。"""
    if not text:
        return b"\x00"
    encoded = text.encode("utf-16-le") + b"\x00\x00"
    return bytes([len(encoded) // 2]) + encoded


async def _read_packet(reader: asyncio.StreamReader) -> tuple[int, bytes]:
    """测试脚本化服务端用：读取一个 PTP/IP 包。"""
    header = await reader.readexactly(8)
    length, ptype = struct.unpack("<II", header)
    body = await reader.readexactly(length - 8) if length > 8 else b""
    return ptype, body


async def _send_packet(writer: asyncio.StreamWriter, ptype: int, body: bytes = b"") -> None:
    writer.write(struct.pack("<II", 8 + len(body), ptype) + body)
    await writer.drain()


def _ack_body(conn_no: int, name: str = "Scripted Cam", guid: bytes | None = None) -> bytes:
    """Init_Command_Ack body：connection_number(u32)+GUID[16]+name(UTF-16LE NUL)+version(u32)。"""
    guid = bytes(range(16)) if guid is None else guid
    return struct.pack("<I", conn_no) + guid + name.encode("utf-16-le") + b"\x00\x00" + struct.pack("<I", 0x00010000)


def _response_body(tid: int, code: int = PTP_RC_OK, params: tuple[int, ...] = ()) -> bytes:
    """Command Response body：response_code(u16)+transaction_id(u32)+params(u32*)。"""
    return struct.pack("<HI", code, tid) + b"".join(struct.pack("<I", p) for p in params)


def _scripted_handler(responder):
    """构造一个最小脚本化 PTP/IP 服务端处理函数。

    responder(cmd_index, tid, opcode, params) 返回要依次发送的包列表：
      * ``(ptype:int, body:bytes)``  → 作为正常 PTP/IP 包发送；
      * ``("RAW", raw_bytes)``       → 原样写入原始字节（用于构造畸形包）。
    """
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            ptype, _body = await _read_packet(reader)
            if ptype == 1:  # 命令通道
                await _send_packet(writer, 2, _ack_body(conn_no=3))
                idx = 0
                while True:
                    ptype, body = await _read_packet(reader)
                    if ptype != 6:
                        continue
                    _data_phase, opcode, tid = struct.unpack_from("<IHI", body, 0)
                    params = struct.unpack_from("<5I", body, 10)
                    packets = responder(idx, tid, opcode, params) or []
                    idx += 1
                    for p_type, p_body in packets:
                        if p_type == "RAW":
                            writer.write(p_body)
                            await writer.drain()
                        else:
                            await _send_packet(writer, p_type, p_body)
            elif ptype == 3:  # 事件通道
                await _send_packet(writer, 4)   # Init_Event_Ack
                while await reader.read(1024):
                    pass
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            pass
        finally:
            with contextlib.suppress(Exception):
                writer.close()

    return handle


async def _http(port: int, method: str, path: str, body: bytes = b"") -> tuple[int, dict]:
    """对模拟相机控制面发一个最简 HTTP/1.1 请求，返回 (status, json)。"""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        head = (
            f"{method} {path} HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{port}\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n\r\n"
        )
        writer.write(head.encode("latin-1") + body)
        await writer.drain()
        raw = await asyncio.wait_for(reader.read(), timeout=5.0)
    finally:
        with contextlib.suppress(Exception):
            writer.close()
    head_bytes, _, payload = raw.partition(b"\r\n\r\n")
    status = int(head_bytes.split(b"\r\n", 1)[0].split()[1])
    return status, json.loads(payload.decode("utf-8"))


# ---------------------------------------------------------------------------
# 1. 纯函数单元测试
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "raw, expected",
    [
        ("20260101T123456", "2026-01-01T12:34:56"),
        ("20260101T123456.0", "2026-01-01T12:34:56"),
        ("2026:01:01 12:34:56", "2026-01-01T12:34:56"),
        ("2026-01-01T12:34:56", "2026-01-01T12:34:56"),
        ("2026-01-01 12:34:56", "2026-01-01T12:34:56"),
        ("  20251231T235959  ", "2025-12-31T23:59:59"),
        ("", None),
        (None, None),
        ("garbage", None),
        ("20261301T123456", None),          # 月份 13 非法
        ("2026-02-30T00:00:00", None),      # 2 月 30 日非法
        ("00000000T000000", None),
    ],
)
def test_normalize_ptp_time(raw, expected):
    assert normalize_ptp_time(raw) == expected


def test_unpack_object_info_handcrafted():
    fixed = struct.pack(
        "<IHHIHIIIIIIIHII",
        0x00010001,   # StorageID
        0x3801,       # ObjectFormat = EXIF/JPEG
        0,            # ProtectionStatus
        12345,        # ObjectCompressedSize
        0x3801,       # ThumbFormat
        160,          # ThumbCompressedSize
        160, 120,     # ThumbPixWidth/Height
        4000, 3000,   # ImagePixWidth/Height
        24,           # ImageBitDepth
        0,            # ParentObject
        0,            # AssociationType
        0,            # AssociationDesc
        7,            # SequenceNumber
    )
    assert len(fixed) == 52
    data = (
        fixed
        + _pack_ptp_string("DSCN0007.JPG")
        + _pack_ptp_string("20260101T123456")
        + _pack_ptp_string("2026:01:01 12:34:56")
        + _pack_ptp_string("")                    # Keywords: N=0 空串
    )
    info = unpack_object_info(data)
    assert info.storage_id == 0x00010001
    assert info.format_code == 0x3801
    assert info.protection_status == 0
    assert info.size == 12345
    assert info.thumb_format == 0x3801
    assert info.thumb_size == 160
    assert (info.thumb_width, info.thumb_height) == (160, 120)
    assert (info.width, info.height) == (4000, 3000)
    assert info.bit_depth == 24
    assert info.parent_object == 0
    assert info.association_type == 0 and info.association_desc == 0
    assert info.sequence_number == 7
    assert info.filename == "DSCN0007.JPG"
    assert info.capture_date == "20260101T123456"
    assert info.modification_date == "2026:01:01 12:34:56"

    # 固定部分不足 52 字节 → 数据集错误（不应被当作连接断开）
    with pytest.raises(PtpDataError) as ei:
        unpack_object_info(b"\x00" * 51)
    assert "过短" in str(ei.value)
    assert not isinstance(ei.value, PtpConnectionError)

    # 字符串全为 N=0（空串）也能正常解析
    info2 = unpack_object_info(fixed + b"\x00\x00\x00\x00")
    assert info2.filename == "" and info2.capture_date == "" and info2.modification_date == ""

    # 声明的字符串长度超出数据边界：截断为可用内容而不崩溃
    truncated = fixed + _pack_ptp_string("A.JPG") + bytes([10]) + "XY".encode("utf-16-le")
    info3 = unpack_object_info(truncated)
    assert info3.filename == "A.JPG"
    assert info3.capture_date == "XY"


def test_is_image_info_rules():
    # 图片格式码 + 正常图片扩展名 → True
    assert is_image_info(_make_info("DSCN0001.JPG")) is True
    assert is_image_info(_make_info("DSCN0001.jpg")) is True
    assert is_image_info(_make_info("photo.PNG", 0x380B)) is True
    assert is_image_info(_make_info("scan.TIF", 0x380D)) is True
    assert is_image_info(_make_info("pic.BMP", 0x3804)) is True
    assert is_image_info(_make_info("anim.GIF", 0x3807)) is True
    assert is_image_info(_make_info("page.JP2", 0x380F)) is True
    # 格式码命中但扩展名是附属文件/视频 → False（.thm 数据本身就是 JPEG）
    assert is_image_info(_make_info("DSCN0101.THM")) is False
    assert is_image_info(_make_info("DSCN0101.thm")) is False
    assert is_image_info(_make_info("DSCN0101.LRV")) is False
    assert is_image_info(_make_info("DSCN0101.MP4")) is False
    assert is_image_info(_make_info("DSCN0101.MOV")) is False
    assert is_image_info(_make_info("DSCN0101.AVI")) is False
    # 格式码本身不是图片 → False
    assert is_image_info(_make_info("DSCN0101.MP4", 0x300D)) is False
    assert is_image_info(_make_info("CLIP.AVI", 0x300A)) is False
    assert is_image_info(_make_info("SOUND.WAV", 0x3008)) is False
    assert is_image_info(_make_info("", 0x3801)) is False


# ---------------------------------------------------------------------------
# 2. 握手与命令（对照 MockCameraServer）
# ---------------------------------------------------------------------------

def test_handshake_fields():
    async def run():
        server = await _start_server(history_count=1)
        try:
            guid = bytes(range(0x40, 0x50))
            client = PtpIpClient("127.0.0.1", server.port, friendly_name="测试客户端", client_guid=guid)
            try:
                assert client.is_connected is False
                await client.connect()
                assert client.is_connected is True
                assert client.connection_number == 1
                assert client.camera_name == "Nikon KeyMission 170"
                assert client.protocol_version == (1, 0)
                assert isinstance(client.camera_guid, bytes) and len(client.camera_guid) == 16
                assert client.camera_guid == bytes(range(0x10, 0x20))
                # OpenSession 已成功：未 OpenSession 时模拟器会对 GetStorageIDs 回 SessionNotOpen
                assert await client.get_storage_ids() == [0x00010001]
                # 会话保持期间连接状态稳定
                assert client.is_connected is True
            finally:
                await client.close()
        finally:
            await _stop_server(server)

    asyncio.run(run())


def test_client_wire_format_matches_contract():
    """用脚本化服务端逐字节核对客户端发出的握手包与 Command 包布局。"""
    async def run():
        captured: dict = {}
        conn_no = 7

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                ptype, body = await _read_packet(reader)
                if ptype == 1:  # 命令通道
                    captured["init_cmd"] = body
                    await _send_packet(writer, 2, _ack_body(conn_no=conn_no, name="Scripted Cam"))
                    while True:
                        ptype, body = await _read_packet(reader)
                        if ptype != 6:
                            continue
                        captured.setdefault("commands", []).append(body)
                        _dp, opcode, tid = struct.unpack_from("<IHI", body, 0)
                        code = PTP_RC_OK if opcode == 0x1002 else 0x2005
                        await _send_packet(writer, 7, _response_body(tid, code))
                elif ptype == 3:  # 事件通道
                    captured["init_event"] = body
                    await _send_packet(writer, 4)
                    while await reader.read(1024):
                        pass
            except (asyncio.IncompleteReadError, ConnectionError, OSError):
                pass
            finally:
                with contextlib.suppress(Exception):
                    writer.close()

        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        client_guid = bytes(range(0xA0, 0xB0))
        friendly = "测试客户端 KM170"
        client = PtpIpClient(
            "127.0.0.1", port, friendly_name=friendly, client_guid=client_guid,
            session_id=5, connect_timeout=2.0, io_timeout=2.0,
        )
        try:
            await client.connect()
            assert client.connection_number == conn_no
            assert client.camera_name == "Scripted Cam"
            assert client.protocol_version == (1, 0)
            assert client.camera_guid == bytes(range(16))

            # --- Init_Command_Request：GUID[16] + FriendlyName(UTF-16LE NUL，无长度前缀) + version(u32)
            init_body = captured["init_cmd"]
            name_bytes = friendly.encode("utf-16-le") + b"\x00\x00"
            assert init_body[0:16] == client_guid
            assert init_body[16:16 + len(name_bytes)] == name_bytes
            assert init_body[16 + len(name_bytes):] == struct.pack("<I", 0x00010000)
            assert len(init_body) == 16 + len(name_bytes) + 4

            # --- Init_Event_Request：body 仅 connection_number(u32)，整包 12 字节
            assert captured["init_event"] == struct.pack("<I", conn_no)

            # --- OpenSession Command Request：固定 30 字节 body（整包 38 字节）
            cmd_body = captured["commands"][0]
            assert len(cmd_body) == 30
            data_phase, opcode, tid = struct.unpack_from("<IHI", cmd_body, 0)
            assert data_phase == 1
            assert opcode == 0x1002
            assert tid == 0  # ISO 15740：OpenSession 的 transaction_id 为 0
            assert struct.unpack_from("<5I", cmd_body, 10) == (5, 0, 0, 0, 0)

            # 未支持的 opcode → PtpError(0x2005 OperationNotSupported)，且事务可继续
            with pytest.raises(PtpError) as ei:
                await client._transact(0x9999, ())
            assert ei.value.code == 0x2005 and ei.value.name == "OperationNotSupported"
            assert client.is_connected is True
        finally:
            await client.close()
            server.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(server.wait_closed(), 2.0)

    asyncio.run(run())


def test_storage_ids_handles_and_format_filter():
    async def run():
        server = await _start_server(history_count=4)
        try:
            assert server.port not in (None, 0)
            client = PtpIpClient("127.0.0.1", server.port)
            try:
                await client.connect()
                storage_ids = await client.get_storage_ids()
                assert storage_ids == [0x00010001]

                # format=0、parent=0：全部对象（4 张图片 + 1 个 MP4 + 1 个 THM），句柄升序=从旧到新
                handles = await client.get_object_handles(storage_ids[0], 0, 0)
                assert handles == [1, 2, 3, 4, 5, 6]
                assert handles == sorted(handles)

                # format 过滤：0x3801 命中 4 张 JPEG + .THM（.THM 的数据就是 JPEG 格式码）
                jpeg_handles = await client.get_object_handles(storage_ids[0], 0x3801, 0)
                assert jpeg_handles == [1, 2, 3, 4, 6]
                # 0x300D 只命中 MP4
                assert await client.get_object_handles(storage_ids[0], 0x300D, 0) == [5]
                # 未知格式 → 空列表
                assert await client.get_object_handles(storage_ids[0], 0x3999, 0) == []
            finally:
                await client.close()
        finally:
            await _stop_server(server)

    asyncio.run(run())


def test_object_info_and_image_filtering():
    async def run():
        server = await _start_server(history_count=4)
        try:
            client = PtpIpClient("127.0.0.1", server.port)
            try:
                await client.connect()
                storage_id = (await client.get_storage_ids())[0]
                handles = await client.get_object_handles(storage_id)
                infos = [await client.get_object_info(h) for h in handles]
                by_name = {info.filename: info for info in infos}

                # 4 张 JPEG 的元数据完整、时间可解析，且 is_image_info 为 True
                image_infos = [i for i in infos if is_image_info(i)]
                assert [i.filename for i in image_infos] == [f"DSCN{k:04d}.JPG" for k in range(1, 5)]
                for k, info in enumerate(image_infos, start=1):
                    assert info.storage_id == 0x00010001
                    assert info.format_code == 0x3801
                    assert (info.width, info.height) == (640, 480)
                    assert info.bit_depth == 24
                    assert info.size == len(server.snapshot_object_bytes(handles[k - 1]))
                    assert normalize_ptp_time(info.capture_date) is not None
                    assert normalize_ptp_time(info.modification_date) is not None

                # 句柄升序=从旧到新：拍摄时间严格递增
                times = [normalize_ptp_time(i.capture_date) for i in image_infos]
                assert times == sorted(times) and len(set(times)) == len(times)

                # 干扰项 1：假视频 .MP4（format 0x300D）→ 不是图片
                mp4 = by_name["DSCN0101.MP4"]
                assert mp4.format_code == 0x300D
                assert is_image_info(mp4) is False
                assert mp4.size == len(server.snapshot_object_bytes(mp4_handle := next(
                    h for h, i in zip(handles, infos) if i.filename == "DSCN0101.MP4"
                )))
                assert (mp4.width, mp4.height) == (1920, 1080)

                # 干扰项 2：.THM（format 0x3801，JPEG 数据）→ 必须靠扩展名规则过滤
                thm = by_name["DSCN0101.THM"]
                assert thm.format_code == 0x3801
                assert is_image_info(thm) is False
                thm_handle = next(h for h, i in zip(handles, infos) if i.filename == "DSCN0101.THM")
                thm_bytes = await client.get_object_bytes(thm_handle)
                assert thm_bytes[:2] == b"\xff\xd8"      # JPEG SOI 魔数
                assert len(thm_bytes) == thm.size

                # 非图片干扰项同样可以通过 GetObject 完整拉取（由客户端负责过滤）
                mp4_bytes = await client.get_object_bytes(mp4_handle)
                assert len(mp4_bytes) == mp4.size
                assert mp4_bytes[4:8] == b"ftyp"
                assert mp4_bytes == server.snapshot_object_bytes(mp4_handle)
            finally:
                await client.close()
        finally:
            await _stop_server(server)

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 3. 下载：整包与多块流式
# ---------------------------------------------------------------------------

def test_get_object_bytes_matches_snapshot():
    async def run():
        server = await _start_server(history_count=3)
        try:
            client = PtpIpClient("127.0.0.1", server.port)
            try:
                await client.connect()
                handles = await client.get_object_handles(0x00010001)
                for handle in handles[:3]:
                    data = await client.get_object_bytes(handle)
                    assert data == server.snapshot_object_bytes(handle)
                    assert data[:2] == b"\xff\xd8" and data[-2:] == b"\xff\xd9"   # 完整 JPEG
            finally:
                await client.close()
        finally:
            await _stop_server(server)

    asyncio.run(run())


def test_multichunk_download_identical_with_delay(tmp_path):
    """chunk_size 很小 + chunk_delay：逐块流式写盘，字节完全一致，进度回调正确。"""
    async def run():
        server = await _start_server(
            history_count=2, width=800, height=600, chunk_size=2048, chunk_delay=0.002
        )
        try:
            client = PtpIpClient("127.0.0.1", server.port, io_timeout=10.0)
            try:
                await client.connect()
                handles = await client.get_object_handles(0x00010001)
                handle = handles[0]
                reference = server.snapshot_object_bytes(handle)
                assert len(reference) > 2048 * 8, "测试图片应足够大以触发多块发送"

                dest = tmp_path / "nested" / "DSCN0001.JPG"
                progress: list[tuple[int, int | None]] = []
                progress_events: list[int] = []

                async def on_progress(written: int, total: int | None) -> None:
                    # async 回调也应被 await 支持；每块都让出一次事件循环
                    await asyncio.sleep(0)
                    progress.append((written, total))
                    progress_events.append(written)
                    await asyncio.sleep(0)

                written = await client.get_object_to_file(handle, dest, progress_callback=on_progress)

                assert written == len(reference)
                assert dest.read_bytes() == reference
                assert dest.stat().st_size == len(reference)
                # 多块（Data* + End Data）→ 进度回调多次、严格递增、最后一次等于总长
                assert len(progress) >= 8
                assert progress_events == sorted(progress_events)
                assert all(t == len(reference) for _w, t in progress)
                assert progress[-1] == (len(reference), len(reference))

                # 同步回调同样可用
                sync_progress: list[tuple[int, int | None]] = []
                dest2 = tmp_path / "sync_copy.jpg"
                written2 = await client.get_object_to_file(
                    handle, str(dest2), progress_callback=lambda w, t: sync_progress.append((w, t))
                )
                assert written2 == len(reference)
                assert dest2.read_bytes() == reference
                assert sync_progress[-1] == (len(reference), len(reference))
            finally:
                await client.close()
        finally:
            await _stop_server(server)

    asyncio.run(run())


def test_streaming_sink_not_buffered_in_memory(tmp_path):
    """get_object_to_file 走 sink 流式路径：每块直接被写入目标文件，下载途中文件已逐步增长
    （增量落盘，而不是整文件缓存在内存后一次性写出）。"""
    async def run():
        server = await _start_server(history_count=1, width=800, height=600, chunk_size=4096)
        try:
            client = PtpIpClient("127.0.0.1", server.port)
            try:
                await client.connect()
                handle = (await client.get_object_handles(0x00010001))[0]
                reference = server.snapshot_object_bytes(handle)
                assert len(reference) > 4096 * 6
                dest = tmp_path / "streamed.jpg"

                # (progress 回调收到的已写字节数, 此刻磁盘上的文件大小)
                samples: list[tuple[int, int]] = []

                def on_progress(written: int, total: int | None) -> None:
                    size_on_disk = dest.stat().st_size if dest.exists() else 0
                    samples.append((written, size_on_disk))

                n = await client.get_object_to_file(handle, dest, progress_callback=on_progress)
                assert n == len(reference)
                assert dest.read_bytes() == reference
                # 同步写盘先于 progress 回调：磁盘大小不会超过已写字节数，
                # 最多只落后 Python 文件对象的默认写缓冲（8KiB）——而非整个文件。
                assert len(samples) >= 6
                for written, size_on_disk in samples:
                    assert 0 <= written - size_on_disk <= 8192, (written, size_on_disk)
                # 关键：下载尚未结束时文件已在磁盘上增长
                assert any(0 < size_on_disk < len(reference) for _w, size_on_disk in samples), samples
                assert samples[-1][0] == len(reference)
            finally:
                await client.close()
        finally:
            await _stop_server(server)

    asyncio.run(run())


def test_progress_callback_exception_does_not_abort_download(tmp_path):
    """progress 回调仅作进度通知：即使抛错也只记日志，不得中断下载或破坏连接。"""
    async def run():
        server = await _start_server(history_count=1, width=800, height=600, chunk_size=4096)
        try:
            client = PtpIpClient("127.0.0.1", server.port)
            try:
                await client.connect()
                handle = (await client.get_object_handles(0x00010001))[0]
                reference = server.snapshot_object_bytes(handle)
                dest = tmp_path / "progress_raises.jpg"
                calls: list[int] = []

                def bad_progress(written: int, total: int | None) -> None:
                    calls.append(written)
                    raise RuntimeError("进度回调故意抛错")

                n = await client.get_object_to_file(handle, dest, progress_callback=bad_progress)
                assert n == len(reference)
                assert dest.read_bytes() == reference
                assert len(calls) >= 3                     # 回调持续被调用，异常被忽略
                assert calls == sorted(calls) and calls[-1] == len(reference)
                # 连接与命令事务保持健康
                assert client.is_connected is True
                info = await client.get_object_info(handle)
                assert info.filename == "DSCN0001.JPG"
                assert await client.get_storage_ids() == [0x00010001]
            finally:
                await client.close()
        finally:
            await _stop_server(server)

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 4. 事件通道
# ---------------------------------------------------------------------------

def test_object_added_event_realtime():
    async def run():
        server = await _start_server(history_count=2)
        events: list[tuple[int, list[int]]] = []
        got = asyncio.Event()

        def on_event(code: int, params: list[int]) -> None:
            events.append((code, params))
            got.set()

        client = PtpIpClient("127.0.0.1", server.port, event_callback=on_event)
        try:
            await client.connect()
            assert client.is_connected
            # 连接建立时还没有任何 ObjectAdded
            assert events == []

            first = await server.capture()
            await asyncio.wait_for(got.wait(), timeout=3.0)
            assert events == [(PTP_EC_OBJECT_ADDED, [first["handle"]])]
            assert first["filename"] == "DSCN0003.JPG"
            assert first["size"] == len(server.snapshot_object_bytes(first["handle"]))
            assert server.status()["events_sent"] == 1

            # 第二张新拍：句柄递增、事件继续送达
            got.clear()
            second = await server.capture()
            await asyncio.wait_for(got.wait(), timeout=3.0)
            assert second["handle"] == first["handle"] + 1
            assert events[-1] == (PTP_EC_OBJECT_ADDED, [second["handle"]])
            assert server.status()["events_sent"] == 2

            # 事件通知的新句柄可直接 GetObjectInfo 并拉取
            info = await client.get_object_info(second["handle"])
            assert info.filename == second["filename"]
            data = await client.get_object_bytes(second["handle"])
            assert data == server.snapshot_object_bytes(second["handle"])
        finally:
            await client.close()
            await _stop_server(server)

    asyncio.run(run())


def test_async_event_callback_is_awaited():
    async def run():
        server = await _start_server(history_count=1)
        events: list[tuple[int, list[int]]] = []
        got = asyncio.Event()

        async def on_event(code: int, params: list[int]) -> None:
            await asyncio.sleep(0)
            events.append((code, list(params)))
            got.set()

        client = PtpIpClient("127.0.0.1", server.port, event_callback=on_event)
        try:
            await client.connect()
            cap = await server.capture()
            await asyncio.wait_for(got.wait(), timeout=3.0)
            assert events == [(PTP_EC_OBJECT_ADDED, [cap["handle"]])]
            # async 回调里的可变 list 被复制保存，不受后续复用影响
            assert events[0][1] == [cap["handle"]]
        finally:
            await client.close()
            await _stop_server(server)

    asyncio.run(run())


def test_event_callback_exception_does_not_break_stream():
    async def run():
        server = await _start_server(history_count=1)
        calls: list[tuple[int, list[int]]] = []
        got_second = asyncio.Event()

        def on_event(code: int, params: list[int]) -> None:
            calls.append((code, list(params)))
            if len(calls) == 1:
                raise RuntimeError("回调故意抛错，事件读取任务不应因此终止")
            got_second.set()

        client = PtpIpClient("127.0.0.1", server.port, event_callback=on_event)
        try:
            await client.connect()
            cap1 = await server.capture()
            # 等待第一次（抛错的）回调被处理
            for _ in range(60):
                if len(calls) >= 1:
                    break
                await asyncio.sleep(0.05)
            assert calls == [(PTP_EC_OBJECT_ADDED, [cap1["handle"]])]

            cap2 = await server.capture()
            await asyncio.wait_for(got_second.wait(), timeout=3.0)
            assert calls[-1] == (PTP_EC_OBJECT_ADDED, [cap2["handle"]])
            assert client.is_connected is True
        finally:
            await client.close()
            await _stop_server(server)

    asyncio.run(run())


def test_ping_pong_on_event_channel():
    """模拟器在事件通道建立后发送 PING(13)，客户端必须自动回 PONG(14)。"""
    async def run():
        server = await _start_server(history_count=1)
        client = PtpIpClient("127.0.0.1", server.port)
        try:
            await client.connect()
            for _ in range(100):
                if server.pongs_received >= 1:
                    break
                await asyncio.sleep(0.02)
            assert server.pings_sent == 1
            assert server.pongs_received == 1
            # PONG 之后连接仍然健康
            assert client.is_connected
            assert await client.get_storage_ids() == [0x00010001]
        finally:
            await client.close()
            await _stop_server(server)

    asyncio.run(run())


def test_event_channel_idle_beyond_io_timeout_keeps_connection():
    """回归测试：事件通道空闲超过 io_timeout 不得被误判为超时断线；
    长时间空闲后仍能收到 ObjectAdded，命令通道也仍可用。"""
    async def run():
        server = await _start_server(history_count=2)
        events: list[tuple[int, list[int]]] = []
        got = asyncio.Event()
        disconnects: list[str] = []

        def on_event(code: int, params: list[int]) -> None:
            events.append((code, list(params)))
            got.set()

        def on_disconnect(reason: str) -> None:
            disconnects.append(reason)

        # io_timeout 仅 0.35s：空闲时间取 3 倍以上
        client = PtpIpClient(
            "127.0.0.1", server.port, io_timeout=0.35, connect_timeout=2.0,
            event_callback=on_event, disconnect_callback=on_disconnect,
        )
        try:
            await client.connect()
            await asyncio.sleep(1.1)            # ≈ 3.1 × io_timeout 的事件通道空闲
            assert disconnects == [], f"空闲期间被误判断线: {disconnects}"
            assert client.is_connected is True
            assert events == []

            # 空闲之后：新拍事件仍能实时送达
            first = await server.capture()
            await asyncio.wait_for(got.wait(), timeout=2.0)
            assert events == [(PTP_EC_OBJECT_ADDED, [first["handle"]])]
            assert client.is_connected is True

            # 再空闲一段（超过 io_timeout），第二次新拍仍可达；命令通道也照常工作
            got.clear()
            await asyncio.sleep(0.9)
            second = await server.capture()
            await asyncio.wait_for(got.wait(), timeout=2.0)
            assert events[-1] == (PTP_EC_OBJECT_ADDED, [second["handle"]])
            info = await client.get_object_info(second["handle"])
            assert info.filename == second["filename"]
            assert disconnects == []
            assert client.is_connected is True
        finally:
            await client.close()
            await _stop_server(server)

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 5. 断线、重连与错误分类
# ---------------------------------------------------------------------------

def test_drop_connections_triggers_disconnect_callback_and_reconnect():
    async def run():
        server = await _start_server(history_count=2)
        disconnects: list[str] = []
        got_disconnect = asyncio.Event()

        def on_disconnect(reason: str) -> None:
            disconnects.append(reason)
            got_disconnect.set()

        events: list[tuple[int, list[int]]] = []
        got_event = asyncio.Event()

        client = PtpIpClient("127.0.0.1", server.port, disconnect_callback=on_disconnect)
        try:
            await client.connect()
            assert server.status()["connections"] == 2     # 命令通道 + 事件通道
            assert client.is_connected is True

            dropped = await server.drop_connections()
            assert dropped == 2
            await asyncio.wait_for(got_disconnect.wait(), timeout=3.0)
            assert len(disconnects) == 1
            assert isinstance(disconnects[0], str) and disconnects[0]     # 非空中文原因
            assert "事件通道" in disconnects[0]
            assert client.is_connected is False

            # 断线后 close() 幂等且不会再次触发 disconnect_callback
            await client.close()
            await client.close()
            await asyncio.sleep(0.25)
            assert len(disconnects) == 1
            assert server.status()["connections"] == 0
        finally:
            await client.close()

        # 重新连接（新客户端实例）：握手、枚举、事件全部恢复
        client2 = PtpIpClient("127.0.0.1", server.port, event_callback=lambda c, p: (events.append((c, p)), got_event.set()))
        try:
            await client2.connect()
            assert client2.is_connected is True
            assert client2.connection_number == 2          # 模拟器为每次握手分配新连接号
            assert await client2.get_storage_ids() == [0x00010001]
            handles = await client2.get_object_handles(0x00010001)
            assert handles == [1, 2, 3, 4]
            # 重连后仍能收到新拍事件
            cap = await server.capture()
            await asyncio.wait_for(got_event.wait(), timeout=3.0)
            assert events[-1] == (PTP_EC_OBJECT_ADDED, [cap["handle"]])
        finally:
            await client2.close()
            await _stop_server(server)

    asyncio.run(run())


def test_drop_mid_download_then_resume(tmp_path):
    """下载进行中断线：抛出连接层异常、触发断线回调、已写部分文件保留给调用方清理；
    重连后重新下载同一句柄可得到完全一致的字节。"""
    async def run():
        server = await _start_server(
            history_count=2, width=800, height=600, chunk_size=2048, chunk_delay=0.01
        )
        disconnects: list[str] = []
        got_disconnect = asyncio.Event()
        client = PtpIpClient(
            "127.0.0.1", server.port, io_timeout=5.0,
            disconnect_callback=lambda r: (disconnects.append(r), got_disconnect.set()),
        )
        try:
            await client.connect()
            handle = (await client.get_object_handles(0x00010001))[0]
            reference = server.snapshot_object_bytes(handle)
            part = tmp_path / "DSCN0001.JPG.part"
            first_chunk = asyncio.Event()

            def on_progress(written: int, total: int | None) -> None:
                if written > 0:
                    first_chunk.set()

            task = asyncio.create_task(client.get_object_to_file(handle, part, progress_callback=on_progress))
            await asyncio.wait_for(first_chunk.wait(), timeout=5.0)
            dropped = await server.drop_connections()
            assert dropped >= 1
            with pytest.raises(PtpConnectionError):
                await asyncio.wait_for(task, timeout=5.0)

            await asyncio.wait_for(got_disconnect.wait(), timeout=3.0)
            assert len(disconnects) == 1
            assert client.is_connected is False
            # 部分文件存在但不完整（由调用方决定清理；协议层不删文件）
            assert part.exists() and 0 < part.stat().st_size < len(reference)
        finally:
            await client.close()

        # 重连并重新完整下载
        client2 = PtpIpClient("127.0.0.1", server.port, io_timeout=5.0)
        try:
            await client2.connect()
            full = tmp_path / "DSCN0001.JPG"
            written = await client2.get_object_to_file(handle, full)
            assert written == len(reference)
            assert full.read_bytes() == reference
        finally:
            await client2.close()
            await _stop_server(server)

    asyncio.run(run())


def test_invalid_object_handle_ptp_error(tmp_path):
    async def run():
        server = await _start_server(history_count=2)
        try:
            client = PtpIpClient("127.0.0.1", server.port)
            try:
                await client.connect()

                with pytest.raises(PtpError) as ei:
                    await client.get_object_info(0xDEADBEEF)
                err = ei.value
                assert isinstance(err, PtpIpError)
                assert err.code == 0x2009
                assert err.name == "InvalidObjectHandle"
                assert str(err) == "PTP 错误 InvalidObjectHandle (0x2009)"
                assert "0x2009" in str(err)

                # GetObject 对不存在的句柄同样返回 PTP 错误码
                with pytest.raises(PtpError) as ei2:
                    await client.get_object_bytes(0xDEADBEEF)
                assert ei2.value.code == 0x2009

                dest = tmp_path / "invalid_handle.bin"
                with pytest.raises(PtpError) as ei3:
                    await client.get_object_to_file(0xDEADBEEF, dest)
                assert ei3.value.code == 0x2009
                # 出错时不会写入任何数据（空文件由调用方按 .part 约定清理）
                assert not dest.exists() or dest.stat().st_size == 0

                # PTP 业务错误不会破坏连接：后续命令照常执行
                assert client.is_connected is True
                info = await client.get_object_info(1)
                assert info.filename == "DSCN0001.JPG"
                assert await client.get_storage_ids() == [0x00010001]
            finally:
                await client.close()
        finally:
            await _stop_server(server)

    asyncio.run(run())


def test_get_commands_require_open_session_but_device_info_does_not():
    """协议层细节：模拟器对未 OpenSession 的会话相关命令回 0x2003；GetDeviceInfo 不需会话。"""
    async def run():
        server = await _start_server(history_count=1)
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
            try:
                # 手工完成命令通道握手（不调用 OpenSession）
                init_body = (
                    bytes(16)
                    + "raw-client".encode("utf-16-le") + b"\x00\x00"
                    + struct.pack("<I", 0x00010000)
                )
                await _send_packet(writer, 1, init_body)
                ptype, ack = await _read_packet(reader)
                assert ptype == 2
                (conn_no,) = struct.unpack_from("<I", ack, 0)
                assert ack[4:20] == bytes(range(0x10, 0x20))
                assert b"N\x00i\x00k\x00o\x00n\x00" in ack
                assert struct.unpack_from("<I", ack, len(ack) - 4)[0] == 0x00010000

                async def command(opcode: int, tid: int, params: tuple[int, ...] = ()) -> tuple[int, list[int], bytes]:
                    packed = list(params) + [0] * (5 - len(params))
                    body = struct.pack("<IHI5I", 1, opcode, tid, *packed)
                    assert len(body) == 30
                    await _send_packet(writer, 6, body)
                    payload = b""
                    while True:
                        ptype, pbody = await _read_packet(reader)
                        if ptype in (10, 12):
                            payload += pbody[4:]
                        elif ptype == 7:
                            code, r_tid = struct.unpack_from("<HI", pbody, 0)
                            assert r_tid == tid
                            return code, [], payload

                # 未 OpenSession：GetStorageIDs → 0x2003 SessionNotOpen
                code, _, _ = await command(0x1004, 1)
                assert code == 0x2003
                # GetDeviceInfo 不需要会话
                code, _, data = await command(0x1001, 2)
                assert code == PTP_RC_OK and len(data) > 50
                assert "KeyMission 170".encode("utf-16-le") in data
                assert server.get_device_info_count == 1
                # OpenSession 后再试 GetStorageIDs → OK
                code, _, _ = await command(0x1002, 3, (1,))
                assert code == PTP_RC_OK
                code, _, data = await command(0x1004, 4)
                assert code == PTP_RC_OK
                count, sid = struct.unpack("<II", data)
                assert (count, sid) == (1, 0x00010001)
                # 未知 opcode → 0x2005
                code, _, _ = await command(0x9999, 5)
                assert code == 0x2005
                assert conn_no >= 1
            finally:
                writer.close()
        finally:
            await _stop_server(server)

    asyncio.run(run())


def test_heartbeat_get_device_info():
    async def run():
        server = await _start_server(history_count=1)
        try:
            assert server.status()["get_device_info_count"] == 0
            client = PtpIpClient("127.0.0.1", server.port)
            try:
                await client.connect()
                # 连接握手本身不调用 GetDeviceInfo（仅心跳协程会调用）
                assert server.status()["get_device_info_count"] == 0
                for expected in (1, 2, 3):
                    data = await client.get_device_info()
                    assert isinstance(data, bytes) and len(data) > 50
                    assert server.status()["get_device_info_count"] == expected
                    assert server.get_device_info_count == expected
                # 返回的是结构合理的设备信息：包含 UTF-16LE 型号名与 Nikon 厂商名
                assert "KeyMission 170".encode("utf-16-le") in data
                assert "Nikon".encode("utf-16-le") in data
                assert client.is_connected is True
            finally:
                await client.close()
        finally:
            await _stop_server(server)

    asyncio.run(run())


def test_close_is_idempotent_and_silent():
    async def run():
        server = await _start_server(history_count=1)
        disconnects: list[str] = []
        client = PtpIpClient("127.0.0.1", server.port, disconnect_callback=disconnects.append)
        try:
            await client.connect()
            assert client.is_connected
            await client.close()
            assert client.is_connected is False
            await client.close()          # 幂等
            await client.close()
            await asyncio.sleep(0.3)
            assert disconnects == []      # 主动关闭不触发 disconnect_callback
            # 服务端最终观察到两条连接都已关闭
            for _ in range(40):
                if server.status()["connections"] == 0:
                    break
                await asyncio.sleep(0.05)
            assert server.status()["connections"] == 0
            # 关闭后再发命令 → 连接层异常（而非挂死）
            with pytest.raises(PtpConnectionError):
                await client.get_device_info()
        finally:
            await _stop_server(server)

    asyncio.run(run())


def test_connect_refused_raises_connection_error():
    async def run():
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
        probe.close()

        # 注意：Windows 对被拒连接约 2 秒后才返回 ConnectionRefusedError（SYN 重试），
        # 因此 connect_timeout 必须明显大于 2 秒，才能走到“连接被拒”而非“连接超时”分支。
        client = PtpIpClient("127.0.0.1", port, connect_timeout=8.0)
        with pytest.raises(PtpConnectionError) as ei:
            await client.connect()
        assert not isinstance(ei.value, PtpTimeoutError)
        assert isinstance(ei.value, PtpIpError)
        assert "无法连接相机" in str(ei.value)
        assert isinstance(ei.value.__cause__, ConnectionRefusedError)
        assert client.is_connected is False
        await client.close()              # 未连接时 close 也幂等安全

    asyncio.run(run())


def test_connect_timeout_raises_ptp_timeout_error():
    async def run():
        held: list[asyncio.StreamWriter] = []

        async def silent(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            held.append(writer)
            with contextlib.suppress(Exception):
                await reader.read()       # 接受连接但永不回复

        server = await asyncio.start_server(silent, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=0.3)
        try:
            with pytest.raises(PtpTimeoutError) as ei:
                await client.connect()
            assert isinstance(ei.value, PtpConnectionError)      # 继承关系
            assert "超时" in str(ei.value)
            assert client.is_connected is False
        finally:
            await client.close()
            for writer in held:
                with contextlib.suppress(Exception):
                    writer.close()
            server.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(server.wait_closed(), 2.0)

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 6. 畸形包 / 容错路径（脚本化服务端）
# ---------------------------------------------------------------------------

def test_malformed_packet_length_rejected():
    async def run():
        def responder(idx, tid, opcode, params):
            # 包头声明 length = 64MiB + 1（超过上限）→ 客户端必须立即拒绝
            return [("RAW", struct.pack("<II", ptpip.PTPIP_MAX_PACKET + 1, 7))]

        server = await asyncio.start_server(_scripted_handler(responder), "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
        try:
            with pytest.raises(PtpConnectionError) as ei:
                await client.connect()
            assert not isinstance(ei.value, PtpTimeoutError)
            assert "包长度非法" in str(ei.value)
            assert client.is_connected is False
        finally:
            await client.close()
            server.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(server.wait_closed(), 2.0)

    asyncio.run(run())


def test_malformed_packet_type_rejected():
    async def run():
        def responder(idx, tid, opcode, params):
            # length 合法但 type=99 不在 1..14 → 拒绝
            return [("RAW", struct.pack("<II", 8, 99))]

        server = await asyncio.start_server(_scripted_handler(responder), "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
        try:
            with pytest.raises(PtpConnectionError) as ei:
                await client.connect()
            assert "包类型非法" in str(ei.value)
            assert client.is_connected is False
        finally:
            await client.close()
            server.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(server.wait_closed(), 2.0)

    asyncio.run(run())


def test_response_transaction_id_mismatch_is_protocol_error():
    async def run():
        def responder(idx, tid, opcode, params):
            if idx == 0:   # OpenSession 正常
                return [(7, _response_body(tid, PTP_RC_OK))]
            return [(7, _response_body(tid + 100, PTP_RC_OK))]   # 故意回错 tid

        server = await asyncio.start_server(_scripted_handler(responder), "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
        try:
            await client.connect()
            with pytest.raises(PtpConnectionError) as ei:
                await client.get_device_info()
            assert "transaction_id 不匹配" in str(ei.value)
            assert client.is_connected is False
        finally:
            await client.close()
            server.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(server.wait_closed(), 2.0)

    asyncio.run(run())


def test_unknown_total_and_legacy_start_and_no_start_are_tolerated(tmp_path):
    """容错解析：① 无 Start 直接 Data/End；② Start 仅 4 字节旧式长度；③ Start 总长未知(全 F)。"""
    async def run():
        payload_info = b"HELLO-DATA-IN"

        def responder(idx, tid, opcode, params):
            if idx == 0:   # OpenSession → OK
                return [(7, _response_body(tid, PTP_RC_OK))]
            if idx == 1:   # 无 Start：直接 End Data 携带数据 → Response
                return [
                    (12, struct.pack("<I", tid) + b"NO-START"),
                    (7, _response_body(tid, PTP_RC_OK)),
                ]
            if idx == 2:   # 旧式 Start：仅 4 字节长度（tid + u32 total）
                part1, part2 = payload_info[:5], payload_info[5:]
                return [
                    (9, struct.pack("<II", tid, len(payload_info))),
                    (10, struct.pack("<I", tid) + part1),
                    (12, struct.pack("<I", tid) + part2),
                    (7, _response_body(tid, PTP_RC_OK)),
                ]
            # 总长未知：Start 带 u64 = 0xFFFFFFFFFFFFFFFF，然后 Data + End + Response
            part1, part2 = b"UNKNOWN", b"-LENGTH"
            return [
                (9, struct.pack("<IQ", tid, 0xFFFFFFFFFFFFFFFF)),
                (10, struct.pack("<I", tid) + part1),
                (12, struct.pack("<I", tid) + part2),
                (7, _response_body(tid, PTP_RC_OK)),
            ]

        server = await asyncio.start_server(_scripted_handler(responder), "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
        try:
            await client.connect()
            assert await client.get_device_info() == b"NO-START"
            assert await client.get_device_info() == payload_info
            total_seen: list[int | None] = []
            dest = tmp_path / "km170_unknown_total.bin"
            written = await client.get_object_to_file(
                1, dest, progress_callback=lambda w, t: total_seen.append(t)
            )
            assert written == len(b"UNKNOWN-LENGTH")
            assert dest.read_bytes() == b"UNKNOWN-LENGTH"
            # 总长未知时 progress 的 total 应为 None
            assert total_seen and all(t is None for t in total_seen)
            assert client.is_connected is True
        finally:
            await client.close()
            server.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(server.wait_closed(), 2.0)

    asyncio.run(run())


def test_declared_length_mismatch_is_rejected():
    async def run():
        def responder(idx, tid, opcode, params):
            if idx == 0:
                return [(7, _response_body(tid, PTP_RC_OK))]
            # Start 声明 100 字节，实际只发 10 字节，Response 仍为 OK → 客户端必须校验出不一致
            return [
                (9, struct.pack("<IQ", tid, 100)),
                (12, struct.pack("<I", tid) + b"0123456789"),
                (7, _response_body(tid, PTP_RC_OK)),
            ]

        server = await asyncio.start_server(_scripted_handler(responder), "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
        try:
            await client.connect()
            with pytest.raises(PtpConnectionError) as ei:
                await client.get_device_info()
            assert not isinstance(ei.value, PtpTimeoutError)
            assert "数据长度不一致" in str(ei.value)
            assert "100" in str(ei.value) and "10" in str(ei.value)
            assert client.is_connected is False
        finally:
            await client.close()
            server.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(server.wait_closed(), 2.0)

    asyncio.run(run())


def test_malformed_raw_client_does_not_break_server():
    """畸形/截断的原始 TCP 客户端只影响它自己，模拟相机继续正常服务后续客户端。"""
    async def run():
        server = await _start_server(history_count=2)
        try:
            # ① 非法长度包头（length=4 < 8）
            reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
            writer.write(struct.pack("<II", 4, 1))
            await writer.drain()
            eof = await asyncio.wait_for(reader.read(), timeout=2.0)
            writer.close()
            assert eof == b"" and reader.at_eof()   # 服务端应主动关闭连接

            # ② 合法包头但包体截断（声明 200 字节仅发 10 字节后断开）
            reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
            writer.write(struct.pack("<II", 200, 1) + b"\x00" * 10)
            await writer.drain()
            writer.close()
            await asyncio.sleep(0.05)

            # ③ 未知首包类型
            reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
            writer.write(struct.pack("<II", 8, 42))
            await writer.drain()
            eof = await asyncio.wait_for(reader.read(), timeout=2.0)
            writer.close()
            assert eof == b"" and reader.at_eof()

            # 模拟相机必须仍然健康：正常客户端可握手、枚举、收事件
            events: list[tuple[int, list[int]]] = []
            got = asyncio.Event()
            client = PtpIpClient(
                "127.0.0.1", server.port,
                event_callback=lambda c, p: (events.append((c, list(p))), got.set()),
            )
            try:
                await client.connect()
                assert await client.get_storage_ids() == [0x00010001]
                assert await client.get_object_handles(0x00010001) == [1, 2, 3, 4]
                cap = await server.capture()
                await asyncio.wait_for(got.wait(), timeout=3.0)
                assert events[-1] == (PTP_EC_OBJECT_ADDED, [cap["handle"]])
            finally:
                await client.close()
        finally:
            await _stop_server(server)

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 7. 模拟相机控制面与自动拍摄
# ---------------------------------------------------------------------------

def test_mock_control_http_endpoints():
    async def run():
        server = await _start_server(history_count=2, control_port=0)
        assert server.control_port not in (None, 0) and server.control_port != server.port
        events: list[tuple[int, list[int]]] = []
        got = asyncio.Event()
        disconnects: list[str] = []
        client = PtpIpClient(
            "127.0.0.1", server.port,
            event_callback=lambda c, p: (events.append((c, list(p))), got.set()),
            disconnect_callback=disconnects.append,
        )
        try:
            await client.connect()

            # GET /status
            status, data = await _http(server.control_port, "GET", "/status")
            assert status == 200
            assert data["connections"] == 2
            assert data["events_sent"] == 0
            assert data["get_device_info_count"] == 0
            objects = data["objects"]
            assert [o["filename"] for o in objects] == [
                "DSCN0001.JPG", "DSCN0002.JPG", "DSCN0101.MP4", "DSCN0101.THM",
            ]
            assert [o["is_image"] for o in objects] == [True, True, False, False]
            assert [o["handle"] for o in objects] == [1, 2, 3, 4]
            for obj in objects:
                assert set(obj) == {"handle", "filename", "format_code", "is_image", "capture_date", "size"}
                assert obj["size"] == len(server.snapshot_object_bytes(obj["handle"]))

            # POST /capture（空 body）→ 返回摘要并广播 ObjectAdded
            status, cap = await _http(server.control_port, "POST", "/capture")
            assert status == 200
            assert set(cap) == {"handle", "filename", "capture_date", "size"}
            assert cap["handle"] == 5 and cap["filename"] == "DSCN0003.JPG"
            assert cap["size"] > 1000 and len(cap["capture_date"]) == 15   # YYYYMMDDTHHMMSS
            await asyncio.wait_for(got.wait(), timeout=3.0)
            assert events == [(PTP_EC_OBJECT_ADDED, [5])]

            # POST /capture 带任意 JSON body 也应被容忍（读掉并忽略）
            status, cap2 = await _http(server.control_port, "POST", "/capture", body=b'{"ignored": true}')
            assert status == 200 and cap2["handle"] == 6 and cap2["filename"] == "DSCN0004.JPG"
            await asyncio.sleep(0.1)
            assert events[-1] == (PTP_EC_OBJECT_ADDED, [6])

            # 未定义路径 → 404 JSON
            status, err = await _http(server.control_port, "GET", "/nope")
            assert status == 404 and "error" in err

            # 超大请求体（仅声明 Content-Length，不发送体）→ 413，且不会阻塞其它请求
            reader, writer = await asyncio.open_connection("127.0.0.1", server.control_port)
            writer.write(b"POST /capture HTTP/1.1\r\nHost: x\r\nContent-Length: 999999\r\n\r\n")
            await writer.drain()
            raw = await asyncio.wait_for(reader.read(), timeout=3.0)
            writer.close()
            assert b" 413 " in raw.split(b"\r\n", 1)[0]

            # POST /disconnect → 强制断开全部 PTP/IP 连接并触发客户端断线回调
            status, dropped = await _http(server.control_port, "POST", "/disconnect")
            assert status == 200 and dropped == {"dropped": 2}
            for _ in range(60):
                if disconnects:
                    break
                await asyncio.sleep(0.05)
            assert len(disconnects) == 1
            assert client.is_connected is False
            status, data = await _http(server.control_port, "GET", "/status")
            assert status == 200 and data["connections"] == 0
            assert data["events_sent"] == 2
            # 无连接时 capture 仍可新增对象（断线期间新拍，重连后靠枚举补拉）
            status, cap3 = await _http(server.control_port, "POST", "/capture")
            assert status == 200 and cap3["handle"] == 7
            status, data = await _http(server.control_port, "GET", "/status")
            assert data["events_sent"] == 2                    # 没有可广播的会话 → 不增加
            assert len(data["objects"]) == 7
        finally:
            await client.close()
            await _stop_server(server)

    asyncio.run(run())


def test_mock_auto_interval_captures():
    async def run():
        server = await _start_server(history_count=1, auto_interval=0.15)
        try:
            images_before = sum(1 for o in server.list_objects() if o["is_image"])
            assert images_before == 1
            for _ in range(60):
                if sum(1 for o in server.list_objects() if o["is_image"]) >= 3:
                    break
                await asyncio.sleep(0.05)
            images_after = sum(1 for o in server.list_objects() if o["is_image"])
            assert images_after >= 3, "auto_interval 定时新拍未生效"
            # 图片文件名连续递增、句柄递增（MP4/THM 干扰项夹在历史与自动新拍之间，按 is_image 过滤）
            image_objects = [o for o in server.list_objects() if o["is_image"]]
            assert [o["filename"] for o in image_objects[:3]] == [
                "DSCN0001.JPG", "DSCN0002.JPG", "DSCN0003.JPG",
            ]
            assert [o["handle"] for o in image_objects] == sorted(o["handle"] for o in image_objects)
            auto_handles = [o["handle"] for o in image_objects[1:]]
            assert all(h > image_objects[0]["handle"] for h in auto_handles)
            assert len(set(o["capture_date"] for o in image_objects)) == len(image_objects)
        finally:
            await _stop_server(server)

    asyncio.run(run())


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
