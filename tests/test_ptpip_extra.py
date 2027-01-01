"""ptpip.py 额外鲁棒性测试：最小假 PTP/IP 服务端 + 协议层变体。

只新增测试，不修改任何核心文件。所有异步用例用 ``asyncio.run`` 驱动
（环境未装 pytest-asyncio）；假服务端一律用 ``asyncio.start_server`` 监听
127.0.0.1:0（OS 动态分配端口），不依赖 15740 固定端口、不访问外网。

运行（PowerShell，项目根目录）：
    python -m pip install -r requirements.txt pytest httpx
    python -m pytest tests\\test_ptpip_extra.py -q -p no:cacheprovider

覆盖范围（协议要点见 README §6）：
  1. normalize_ptp_time 多种 Nikon/EXIF/ISO 格式与非法输入；
  2. unpack_object_info 截断、字符串越界、孤立代理项、巨大字段/巨大码元数；
  3. 握手变体：空名 Ack、缺省协议版本、Init_Fail（命令通道/事件通道）；
  4. data-in 变体：无 Start、Start 总长未知(全 0xFF)、End 空 payload、
     多包粘在一次 TCP write、单包被拆成多次 write；
  5. 响应：非 0x2001（0x2009/厂商码）→ PtpError 且连接仍可用；transaction_id
     不匹配按协议错误处理；错 tid 的 Start/Data/End 与命令通道 Event 被忽略；
  6. 畸形帧：未知包类型、包长超上限/小于头、截断 EOF、半包停滞 → 明确异常且不挂死；
  7. 巨大 count 的 StorageIDs/Handles 数据被钳制，不崩溃；
  8. 事件通道：空 body Init_Event_Ack、PING→PONG、小 io_timeout 下空闲不超时、
     畸形帧/EOF 只通知一次 disconnect_callback；
  9. 事件通道在 OpenSession 等待期间断开的竞态（回归用例）；
 10. 事件回调改为不阻塞读取循环的顺序分发（慢 async 回调期间 PONG 仍即时）、命令通道致命
     错误后的收尾（事件任务退出 + 通知一次断线）、命令通道 PING→PONG、事件通道先断后
     close() 仍发 CloseSession、无 NUL 且 version 1.1 的畸形 Ack。

协议未明确保证容错的地方，断言一律取“不崩溃 / 不死锁 / 明确异常（PtpIpError 子类）”。
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
import struct
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import ptpip  # noqa: E402
from ptpip import (  # noqa: E402
    PTP_RC_OK,
    PtpConnectionError,
    PtpDataError,
    PtpError,
    PtpIpClient,
    PtpIpError,
    PtpTimeoutError,
    normalize_ptp_time,
    unpack_object_info,
)

# 避免测试运行时大量 warning 日志刷屏（不影响断言）
logging.getLogger("km170.ptpip").setLevel(logging.ERROR)

PTP_EC_OBJECT_ADDED = 0x4002
PTP_OC_OPEN_SESSION = 0x1002
PTP_OC_GET_DEVICE_INFO = 0x1001
PTP_OC_GET_STORAGE_IDS = 0x1004
PTP_OC_GET_OBJECT_HANDLES = 0x1007
PTP_OC_GET_OBJECT_INFO = 0x1008
PTP_OC_GET_OBJECT = 0x1009


# ---------------------------------------------------------------------------
# 线格式打包辅助（测试侧独立实现，全部小端序 <）
# ---------------------------------------------------------------------------

def _pack_packet(ptype: int, body: bytes = b"") -> bytes:
    """打包一个 PTP/IP 包：length(u32, 含 8 字节头) + type(u32) + body。"""
    return struct.pack("<II", 8 + len(body), ptype) + body


async def _read_packet(reader: asyncio.StreamReader) -> tuple[int, bytes]:
    """服务端脚本读取客户端发来的一个 PTP/IP 包，返回 (type, body)。"""
    header = await reader.readexactly(8)
    length, ptype = struct.unpack("<II", header)
    body = await reader.readexactly(length - 8) if length > 8 else b""
    return ptype, body


async def _send_packet(writer: asyncio.StreamWriter, ptype: int, body: bytes = b"") -> None:
    """发送一个正常 PTP/IP 包。"""
    writer.write(_pack_packet(ptype, body))
    await writer.drain()


def _ack_body(
    conn_no: int = 3,
    name: str = "Scripted Cam",
    guid: bytes | None = None,
    version: int | None = 0x00010000,
) -> bytes:
    """Init_Command_Ack body：conn(u32)+GUID[16]+FriendlyName(UTF-16LE NUL)+version(u32，可缺省)。"""
    guid = bytes(range(16)) if guid is None else bytes(guid)
    body = struct.pack("<I", conn_no) + guid + name.encode("utf-16-le") + b"\x00\x00"
    if version is not None:
        body += struct.pack("<I", version)       # u32 小端：高 16 位 major、低 16 位 minor
    return body


def _response_body(tid: int, code: int = PTP_RC_OK, params: tuple[int, ...] = ()) -> bytes:
    """Command Response body：response_code(u16)+transaction_id(u32)+params(u32*)。"""
    return struct.pack("<HI", code, tid) + b"".join(struct.pack("<I", p) for p in params)


def _event_body(event_code: int, params: tuple[int, ...] = (), tid: int = 0) -> bytes:
    """Event body：event_code(u16)+transaction_id(u32)+params(u32*)。"""
    return struct.pack("<HI", event_code, tid) + b"".join(struct.pack("<I", p) for p in params)


def _data_body(tid: int, payload: bytes = b"") -> bytes:
    """Data(type 10) / End Data(type 12) body：transaction_id(u32) + payload。"""
    return struct.pack("<I", tid) + payload


def _start_body(tid: int, total: int) -> bytes:
    """Start Data(type 9) body（12 字节）：transaction_id(u32) + total_length(u64)。"""
    return struct.pack("<IQ", tid, total)


def _object_info_bytes(
    filename: str = "DSCN0001.JPG",
    capture: str = "20260101T123456",
    modification: str = "20260101T123456",
    keywords: str = "",
    *,
    fmt: int = 0x3801,
    size: int = 1234,
    width: int = 640,
    height: int = 480,
) -> bytes:
    """测试侧独立打包 ObjectInfo 数据集（52 字节固定部分 + 4 个 PTP String）。"""
    fixed = struct.pack(
        "<IHHIHIIIIIIIHII",
        0x00010001, fmt, 0, size, 0x3801, 160, 160, 120, width, height, 24, 0, 0, 0, 7,
    )

    def ptp_string(text: str) -> bytes:
        if not text:
            return b"\x00"
        encoded = text.encode("utf-16-le") + b"\x00\x00"
        return bytes([len(encoded) // 2]) + encoded

    return fixed + ptp_string(filename) + ptp_string(capture) + ptp_string(modification) + ptp_string(keywords)


def _command_body(opcode: int, tid: int, params: tuple[int, ...] = (), data_phase: int = 1) -> bytes:
    """Command Request body（30 字节）：data_phase(u32)+opcode(u16)+tid(u32)+params[5](5×u32)。"""
    packed = list(params) + [0] * (5 - len(params))
    return struct.pack("<IHI5I", data_phase, opcode, tid, *packed)


# ---------------------------------------------------------------------------
# 最小脚本化假服务端
# ---------------------------------------------------------------------------

def _scripted_handler(responder, *, ack: bytes | None = None, event_handler=None,
                      event_writers: list | None = None, event_init_bodies: list | None = None,
                      errors: list | None = None):
    """构造最小脚本化 PTP/IP 假服务端的连接处理函数（命令通道 + 事件通道）。

    ``responder(idx, tid, opcode, params)`` 对第 idx 个 Command 事务（idx 从 0 起）
    返回动作列表，按顺序执行：
      * ``(ptype:int, body:bytes)`` → 发送一个正常 PTP/IP 包；
      * ``("RAW", data)``           → 一次 write 原样写入（可把多个包粘在一次 TCP 写里）；
      * ``("FRAG", (data, n))``     → 把 data 按 n 字节拆成多次 write（模拟分片到达）；
      * ``("HOLD", None)``          → 保持连接不再发送，一直读到客户端关闭；
      * ``("CLOSE", None)``         → 关闭当前连接并结束该连接的处理（用于截断 EOF）；
      * ``("SLEEP", seconds)``      → 等待指定秒数（用于制造时序）。
    事件通道的 Init_Event_Request 已由本函数读取（原始包记入 ``event_init_bodies``），
    随后调用 ``event_handler(reader, writer)`` 完成握手与后续脚本；缺省回空 body 的
    Init_Event_Ack（整包 8 字节）并一直读到连接关闭。
    """
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            ptype, _body = await _read_packet(reader)
            if ptype == ptpip.PTPIP_INIT_COMMAND_REQUEST:
                await _send_packet(
                    writer,
                    ptpip.PTPIP_INIT_COMMAND_ACK,
                    _ack_body() if ack is None else ack,
                )
                idx = 0
                while True:
                    ptype, body = await _read_packet(reader)
                    if ptype != ptpip.PTPIP_CMD_REQUEST:
                        continue
                    _dp, opcode, tid = struct.unpack_from("<IHI", body, 0)
                    params = struct.unpack_from("<5I", body, 10)
                    actions = responder(idx, tid, opcode, params) or []
                    idx += 1
                    for action in actions:
                        kind = action[0]
                        if kind == "RAW":
                            writer.write(action[1])
                            await writer.drain()
                        elif kind == "HOLD":
                            while await reader.read(1024):
                                pass
                            return
                        elif kind == "CLOSE":
                            with contextlib.suppress(Exception):
                                await writer.drain()
                            writer.close()
                            return
                        elif kind == "SLEEP":
                            await asyncio.sleep(action[1])
                        elif kind == "FRAG":
                            frag, chunk_size = action[1]
                            for off in range(0, len(frag), chunk_size):
                                writer.write(frag[off:off + chunk_size])
                                await writer.drain()
                                await asyncio.sleep(0)
                        else:                        # (ptype:int, body:bytes)
                            await _send_packet(writer, kind, action[1])
            elif ptype == ptpip.PTPIP_INIT_EVENT_REQUEST:
                if event_writers is not None:
                    event_writers.append(writer)
                if event_init_bodies is not None:
                    event_init_bodies.append((ptype, _body))
                if event_handler is not None:
                    await event_handler(reader, writer)
                else:
                    await _send_packet(writer, ptpip.PTPIP_INIT_EVENT_ACK, b"")
                    while await reader.read(1024):
                        pass
        except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.CancelledError):
            pass
        except Exception as exc:                     # 记录脚本服务端自身异常供断言
            if errors is not None:
                errors.append(exc)
            logging.getLogger("km170.test_ptpip_extra").warning("脚本服务端异常：%r", exc)
        finally:
            with contextlib.suppress(Exception):
                writer.close()

    return handle


@contextlib.asynccontextmanager
async def _serve(handler):
    """启动动态端口的 asyncio 假服务端；退出时关闭（最多等 2 秒）。"""
    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        yield port
    finally:
        server.close()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(server.wait_closed(), 2.0)


async def _wait_for_error(coro, exc_type, *, timeout: float = 3.0):
    """在限定时间内等待协程抛指定异常；超时（疑似挂死）直接让测试失败，返回异常实例。"""
    with pytest.raises(exc_type) as ei:
        await asyncio.wait_for(coro, timeout=timeout)
    return ei.value


async def _poll_until(predicate, *, timeout: float = 3.0, interval: float = 0.02) -> bool:
    """轮询等待条件成立（用于等待服务端/客户端异步状态）。"""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(interval)
    return bool(predicate())


# ---------------------------------------------------------------------------
# 1. normalize_ptp_time：Nikon / EXIF / ISO 多种格式
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "raw, expected",
    [
        ("20260101T123456", "2026-01-01T12:34:56"),       # PTP 紧凑格式
        ("20260101T123456.0", "2026-01-01T12:34:56"),     # 带 .0 十分之一秒
        ("20260101T123456.00", "2026-01-01T12:34:56"),
        ("20260101 123456", "2026-01-01T12:34:56"),       # 空格分隔的紧凑格式
        ("2026-01-01 12:34:56", "2026-01-01T12:34:56"),   # ISO 风格（空格）
        ("2026-01-01T12:34:56", "2026-01-01T12:34:56"),   # ISO 风格（T）
        ("2026-01-01T12:34:56.0", "2026-01-01T12:34:56"),
        ("2026-01-01T12:34:56Z", "2026-01-01T12:34:56"),
        ("2026:01:01 12:34:56", "2026-01-01T12:34:56"),   # EXIF 冒号风格
        ("2026:01:01 12:34:56.0", "2026-01-01T12:34:56"),
        ("  20251231T235959  ", "2025-12-31T23:59:59"),   # 前后空白
        ("2024-02-29 00:00:00", "2024-02-29T00:00:00"),   # 闰年合法
    ],
)
def test_normalize_ptp_time_nikon_variants(raw, expected):
    assert normalize_ptp_time(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "", "   ", None, "garbage",
        "2026-13-01 12:34:56",       # 月份非法
        "2026-02-29 00:00:00",       # 非闰年 2 月 29 日
        "20260101T253456",           # 小时非法
        "20260101T123460",           # 秒非法
        "00000000T000000",
        "2026-01-01",                # 只有日期不够
    ],
)
def test_normalize_ptp_time_invalid_returns_none(raw):
    assert normalize_ptp_time(raw) is None


def test_normalize_ptp_time_non_string_input_does_not_crash():
    """契约类型为 str|None；其它输入只要求不崩溃、返回 None。"""
    for bad in (0, 123, 3.14, b"20260101T123456", [], {}, ["20260101T123456"]):
        assert normalize_ptp_time(bad) is None     # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# 2. unpack_object_info：截断 / 字符串越界 / 巨大字段与巨大码元数
# ---------------------------------------------------------------------------

def _fixed_prefix(*, storage: int = 0x00010001, fmt: int = 0x3801, size: int = 1234,
                  width: int = 640, height: int = 480) -> bytes:
    """52 字节固定部分（与实现解耦的测试侧打包）。"""
    return struct.pack(
        "<IHHIHIIIIIIIHII",
        storage, fmt, 0, size, 0x3801, 160, 160, 120, width, height, 24, 0, 0, 0, 7,
    )


@pytest.mark.parametrize("length", [0, 1, 7, 20, 51])
def test_unpack_object_info_truncated_fixed_part_raises_explicit_error(length):
    """固定部分不足 52 字节：明确抛 PtpDataError（不崩溃、不返回半成品，也不当作连接断开）。"""
    with pytest.raises(PtpDataError) as ei:
        unpack_object_info(b"\x00" * length)
    assert "过短" in str(ei.value)
    assert not isinstance(ei.value, PtpConnectionError)


def test_unpack_object_info_exactly_52_bytes_has_empty_strings():
    fixed = _fixed_prefix()
    assert len(fixed) == 52
    info = unpack_object_info(fixed)
    assert info.storage_id == 0x00010001 and info.format_code == 0x3801
    assert info.size == 1234 and (info.width, info.height) == (640, 480)
    assert info.sequence_number == 7
    assert info.filename == "" and info.capture_date == "" and info.modification_date == ""


def test_unpack_object_info_string_overrun_is_truncated_not_crash():
    fixed = _fixed_prefix()
    # 文件名声明 N=10（20 字节）但只给 4 字节（"XY"）；后续字符串已无数据可读
    info = unpack_object_info(fixed + bytes([10]) + "XY".encode("utf-16-le"))
    assert info.filename == "XY"
    assert info.capture_date == "" and info.modification_date == ""
    # N=255（u8 最大码元数）却只有 3 字节剩余，且剩余字节数为奇数
    info2 = unpack_object_info(fixed + bytes([255]) + b"ABC")
    assert isinstance(info2.filename, str) and info2.filename
    assert info2.capture_date == "" and info2.modification_date == ""
    # 字符串声明长度刚好落在数据末尾，带 NUL 终止符
    info3 = unpack_object_info(fixed + bytes([3]) + "AB".encode("utf-16-le") + b"\x00\x00")
    assert info3.filename == "AB"


def test_unpack_object_info_lone_surrogate_and_odd_tail_do_not_crash():
    """孤立高代理项（0xD800）与奇数长度尾巴只做替换字符处理，不抛 Unicode 异常。"""
    fixed = _fixed_prefix()
    data = fixed + bytes([2]) + b"\x00\xd8" + bytes([3]) + b"A" + b"\x00" * 64
    info = unpack_object_info(data)
    assert isinstance(info.filename, str) and "\ufffd" in info.filename
    assert isinstance(info.capture_date, str)


def test_unpack_object_info_huge_field_values_roundtrip():
    """所有整数字段取最大值（u32/u16 全 1）时按无符号小端原样解析，不溢出。"""
    raw_fixed = struct.pack(
        "<IHHIHIIIIIIIHII",
        0xFFFFFFFF, 0xFFFF, 0xFFFF, 0xFFFFFFFF, 0xFFFF,
        0xFFFFFFFF, 0xFFFFFFFF, 0xFFFFFFFF, 0xFFFFFFFF, 0xFFFFFFFF,
        0xFFFFFFFF, 0xFFFFFFFF, 0xFFFF, 0xFFFFFFFF, 0xFFFFFFFF,
    )
    info = unpack_object_info(raw_fixed + b"\x00" * 4)
    assert info.storage_id == 0xFFFFFFFF and info.format_code == 0xFFFF
    assert info.protection_status == 0xFFFF and info.size == 0xFFFFFFFF
    assert info.thumb_format == 0xFFFF and info.thumb_size == 0xFFFFFFFF
    assert (info.thumb_width, info.thumb_height) == (0xFFFFFFFF, 0xFFFFFFFF)
    assert (info.width, info.height, info.bit_depth) == (0xFFFFFFFF, 0xFFFFFFFF, 0xFFFFFFFF)
    assert (info.parent_object, info.association_type, info.association_desc, info.sequence_number) == (
        0xFFFFFFFF, 0xFFFF, 0xFFFFFFFF, 0xFFFFFFFF,
    )
    assert info.filename == ""


def test_unpack_object_info_huge_string_count_and_huge_payload_no_crash():
    """PTP String 首字节 N=255（巨大码元数）叠加 1 MiB 多余数据：不预分配巨额内存、不崩溃。"""
    fixed = _fixed_prefix()
    body = fixed + bytes([255]) + b"A\x00" * 10 + b"\x00\x00" + b"\x00" * (1024 * 1024)
    info = unpack_object_info(body)
    assert info.filename == "A" * 10
    assert info.capture_date == "" and info.modification_date == ""
    # 连续 4 个字符串都声明 N=255，实际只剩几个字节（连续越界）
    tiny = fixed + bytes([255]) + b"Z" + bytes([255, 255, 255])
    info2 = unpack_object_info(tiny)
    assert isinstance(info2.filename, str)
    assert info2.capture_date == "" and info2.modification_date == ""


def test_unpack_object_info_trailing_garbage_is_ignored():
    """4 个字符串之后的 Keywords 与多余字节不影响前 3 个字段解析。"""
    data = _object_info_bytes("DSCN0042.JPG", "20260101T123456", "2026:01:01 12:34:56", "KW") + b"\xde\xad\xbe\xef"
    info = unpack_object_info(data)
    assert info.filename == "DSCN0042.JPG"
    assert info.capture_date == "20260101T123456"
    assert info.modification_date == "2026:01:01 12:34:56"


# ---------------------------------------------------------------------------
# 3. 握手：Init_Fail 与 Init_Command_Ack 变体
# ---------------------------------------------------------------------------

async def _wait_eof(reader: asyncio.StreamReader, timeout: float = 3.0) -> bool:
    """等待对端关闭连接：读到 EOF 返回 True；超时或异常返回 False。"""
    try:
        return (await asyncio.wait_for(reader.read(1), timeout=timeout)) == b""
    except (asyncio.TimeoutError, ConnectionError, OSError):
        return False


@pytest.mark.parametrize(
    "fail_body, expect_text",
    [
        (struct.pack("<I", 0x12345678), "0x12345678"),   # 正常 12 字节 Init_Fail
        (b"", "0x00000000"),                             # 畸形空 body：原因码按 0 处理，仍明确报错
    ],
)
def test_init_fail_on_command_channel_raises_reasonable_error(fail_body, expect_text):
    """Init_Fail 拒绝初始化：抛 PtpConnectionError（非超时），且清理掉已建立的 TCP 连接。"""
    async def run():
        closed = asyncio.Event()
        saw_eof = {"value": False}

        async def handle(reader, writer):
            try:
                ptype, _ = await _read_packet(reader)
                if ptype != ptpip.PTPIP_INIT_COMMAND_REQUEST:
                    return
                await _send_packet(writer, ptpip.PTPIP_INIT_FAIL, fail_body)
                saw_eof["value"] = await _wait_eof(reader, 3.0)
                closed.set()
            except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.CancelledError):
                pass
            finally:
                with contextlib.suppress(Exception):
                    writer.close()

        async with _serve(handle) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                exc = await _wait_for_error(client.connect(), PtpConnectionError, timeout=3.5)
                assert not isinstance(exc, PtpTimeoutError)
                assert "Init_Fail" in str(exc) and "初始化" in str(exc)
                assert expect_text in str(exc)
                assert client.is_connected is False
                await asyncio.wait_for(closed.wait(), timeout=3.5)
                assert saw_eof["value"] is True, "connect() 失败后未关闭命令通道 TCP 连接"
            finally:
                await client.close()

    asyncio.run(run())


def test_init_fail_on_event_channel_raises_and_closes_both_channels():
    """命令通道握手成功、事件通道收到 Init_Fail：抛 PtpConnectionError，两条 TCP 都清理。"""
    async def run():
        guid = bytes(range(16))
        init_event_bodies = []
        closed = {"cmd": False, "evt": False}
        both_done = asyncio.Event()

        async def handle(reader, writer):
            try:
                ptype, body = await _read_packet(reader)
                if ptype == ptpip.PTPIP_INIT_COMMAND_REQUEST:
                    await _send_packet(writer, ptpip.PTPIP_INIT_COMMAND_ACK,
                                       _ack_body(conn_no=9, guid=guid))
                    closed["cmd"] = await _wait_eof(reader, 3.5)
                    if closed["cmd"] and closed["evt"]:
                        both_done.set()
                elif ptype == ptpip.PTPIP_INIT_EVENT_REQUEST:
                    init_event_bodies.append(body)
                    await _send_packet(writer, ptpip.PTPIP_INIT_FAIL, struct.pack("<I", 2))
                    closed["evt"] = await _wait_eof(reader, 3.5)
                    if closed["cmd"] and closed["evt"]:
                        both_done.set()
            except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.CancelledError):
                pass
            finally:
                with contextlib.suppress(Exception):
                    writer.close()

        async with _serve(handle) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                exc = await _wait_for_error(client.connect(), PtpConnectionError, timeout=4.0)
                assert not isinstance(exc, PtpTimeoutError)
                assert "Init_Fail" in str(exc) and "0x00000002" in str(exc)
                assert "事件通道" in str(exc)
                assert client.is_connected is False
                # Init_Event_Request 携带了 Ack 中的 connection_number(9)
                assert init_event_bodies == [struct.pack("<I", 9)]
                await asyncio.wait_for(both_done.wait(), timeout=4.0)
                assert closed == {"cmd": True, "evt": True}
            finally:
                await client.close()

    asyncio.run(run())


@pytest.mark.parametrize(
    "ack_name, ack_version, expect_name, expect_version",
    [
        ("Scripted Cam", 0x00010000, "Scripted Cam", (1, 0)),
        ("Scripted Cam", None, "Scripted Cam", (1, 0)),          # 缺省 version → 默认 (1, 0)
        ("Scripted Cam", 0x00020003, "Scripted Cam", (2, 3)),    # 高 16 位 major、低 16 位 minor
        ("", 0x00010000, "", (1, 0)),                            # 空名 Ack（仅 NUL 终止符）
        ("", None, "", (1, 0)),                                  # 空名 Ack + 缺省 version
    ],
)
def test_init_command_ack_variants_and_event_channel(ack_name, ack_version, expect_name, expect_version):
    """Init_Command_Ack 变体（含空名、缺省版本）均可握手，且事件通道照常投递事件。"""
    async def run():
        ack = _ack_body(conn_no=7, name=ack_name, version=ack_version)
        commands = []
        events = []
        got_event = asyncio.Event()
        init_event_bodies = []
        event_writers = []
        errors = []

        def responder(idx, tid, opcode, params):
            commands.append((opcode, tid, params))
            return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]

        async def event_handler(reader, writer):
            try:
                writer.write(_pack_packet(ptpip.PTPIP_INIT_EVENT_ACK))   # 空 body，整包 8 字节
                await writer.drain()
                while await reader.read(1024):
                    pass
            except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.CancelledError):
                pass

        def on_event(code, params):
            events.append((code, list(params)))
            got_event.set()

        handler = _scripted_handler(
            responder, ack=ack, event_handler=event_handler,
            event_writers=event_writers, event_init_bodies=init_event_bodies, errors=errors,
        )
        async with _serve(handler) as port:
            client = PtpIpClient(
                "127.0.0.1", port, client_guid=bytes(range(0xA0, 0xB0)), session_id=1,
                connect_timeout=2.0, io_timeout=2.0, event_callback=on_event,
            )
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert client.is_connected is True
                assert client.connection_number == 7
                assert client.camera_name == expect_name
                assert client.camera_guid == bytes(range(16))
                assert client.protocol_version == expect_version
                # OpenSession 已发出：opcode 0x1002、transaction_id 0（ISO 15740）、param1 = session_id
                assert commands and commands[0][0] == PTP_OC_OPEN_SESSION
                assert commands[0][1] == 0 and commands[0][2][0] == 1
                # 事件通道：Init_Event_Request 带 connection_number，Ack 为空 body 的 8 字节包
                assert init_event_bodies == [(ptpip.PTPIP_INIT_EVENT_REQUEST, struct.pack("<I", 7))]
                assert len(event_writers) == 1
                # 空名 Ack 不影响事件投递
                writer = event_writers[0]
                writer.write(_pack_packet(ptpip.PTPIP_EVENT, _event_body(PTP_EC_OBJECT_ADDED, (99,))))
                await writer.drain()
                await asyncio.wait_for(got_event.wait(), timeout=3.0)
                assert events == [(PTP_EC_OBJECT_ADDED, [99])]
                assert client.is_connected is True
                assert errors == []
            finally:
                await client.close()

    asyncio.run(run())


def test_init_command_ack_without_name_or_version_uses_defaults():
    """Ack 仅 20 字节（conn+GUID，无名称、无版本）：camera_name=""、版本默认 (1, 0)。"""
    async def run():
        ack = struct.pack("<I", 11) + bytes(range(0x30, 0x40))
        assert len(ack) == 20
        handler = _scripted_handler(
            lambda idx, tid, opcode, params: [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))],
            ack=ack,
        )
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert client.is_connected is True
                assert client.connection_number == 11
                assert client.camera_name == ""
                assert client.camera_guid == bytes(range(0x30, 0x40))
                assert client.protocol_version == (1, 0)
            finally:
                await client.close()

    asyncio.run(run())


def test_init_command_ack_too_short_raises_connection_error():
    """Ack body 不足 20 字节：明确抛 PtpConnectionError，不崩溃。"""
    async def run():
        ack = struct.pack("<I", 11) + bytes(6)      # 只有 10 字节
        handler = _scripted_handler(
            lambda idx, tid, opcode, params: [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))],
            ack=ack,
        )
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                exc = await _wait_for_error(client.connect(), PtpConnectionError, timeout=3.0)
                assert not isinstance(exc, PtpTimeoutError)
                assert "过短" in str(exc)
                assert client.is_connected is False
            finally:
                await client.close()

    asyncio.run(run())


def test_init_command_ack_name_without_nul_terminator_does_not_hang():
    """名称未按契约写 NUL 终止符：契约不保证容错，只要求不挂死（成功或明确异常）。"""
    async def run():
        ack = (
            struct.pack("<I", 5) + bytes(range(16))
            + "NoNulCam".encode("utf-16-le") + struct.pack("<I", 0x00010000)
        )
        handler = _scripted_handler(
            lambda idx, tid, opcode, params: [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))],
            ack=ack,
        )
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                try:
                    await asyncio.wait_for(client.connect(), timeout=3.5)
                except PtpIpError as exc:
                    assert not isinstance(exc, PtpTimeoutError)
                    assert client.is_connected is False
                else:
                    assert isinstance(client.camera_name, str)
                    assert client.is_connected is True
            finally:
                await client.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 4. data-in 变体：无 Start / 总长未知 / End 空 payload / 粘包 / 分片
# ---------------------------------------------------------------------------

def test_data_in_without_start_data_then_end_then_response(tmp_path):
    """data-in 允许没有 Start：直接 Data/End，最终以 Response 0x2001 为准。"""
    async def run():
        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            if idx == 1:      # 多个 Data + 带 payload 的 End，无 Start
                return [
                    (ptpip.PTPIP_DATA_PACKET, _data_body(tid, b"hello ")),
                    (ptpip.PTPIP_DATA_PACKET, _data_body(tid, b"world")),
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, b"!")),
                    (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ]
            if idx == 2:      # 只有 End 携带全部 payload，无 Start/Data
                return [
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, b"only-end")),
                    (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ]
            if idx == 3:      # Data + 空 End（无 Start），走流式写盘
                return [
                    (ptpip.PTPIP_DATA_PACKET, _data_body(tid, b"file-")),
                    (ptpip.PTPIP_DATA_PACKET, _data_body(tid, b"body")),
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid)),
                    (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ]
            return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]

        errors = []
        handler = _scripted_handler(responder, errors=errors)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert await client.get_device_info() == b"hello world!"
                assert await client.get_device_info() == b"only-end"
                dest = tmp_path / "no_start.bin"
                totals: list[int | None] = []
                n = await client.get_object_to_file(
                    1, dest, progress_callback=lambda w, t: totals.append(t)
                )
                assert n == len(b"file-body") and dest.read_bytes() == b"file-body"
                assert totals and all(t is None for t in totals)   # 无 Start → 总长未知
                assert client.is_connected is True
                assert errors == []
            finally:
                await client.close()

    asyncio.run(run())


def test_start_with_unknown_total_all_ff(tmp_path):
    """Start 总长全 0xFF（0xFFFFFFFFFFFFFFFF 未知）：不校验总长，progress 的 total 为 None。"""
    async def run():
        payload = b"UNKNOWN-TOTAL-PAYLOAD" * 8

        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            if idx == 1:      # Start 12 字节：tid + u64 全 0xFF
                return [
                    (ptpip.PTPIP_START_DATA_PACKET, _start_body(tid, 0xFFFFFFFFFFFFFFFF)),
                    (ptpip.PTPIP_DATA_PACKET, _data_body(tid, payload[:50])),
                    (ptpip.PTPIP_DATA_PACKET, _data_body(tid, payload[50:150])),
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, payload[150:])),
                    (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ]
            if idx == 2:      # Start 只有 4 字节 tid（无 total 字段）→ 同样按未知总长处理
                return [
                    (ptpip.PTPIP_START_DATA_PACKET, struct.pack("<I", tid)),
                    (ptpip.PTPIP_DATA_PACKET, _data_body(tid, b"LEGACY-START")),
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid)),
                    (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ]
            return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert await client.get_device_info() == payload
                dest = tmp_path / "unknown_total.bin"
                samples: list[tuple[int, int | None]] = []
                written = await client.get_object_to_file(
                    1, dest, progress_callback=lambda w, t: samples.append((w, t))
                )
                assert written == len(b"LEGACY-START")
                assert dest.read_bytes() == b"LEGACY-START"
                assert samples and all(total is None for _w, total in samples)
                assert samples[-1][0] == len(b"LEGACY-START")
                assert client.is_connected is True
            finally:
                await client.close()

    asyncio.run(run())


def test_end_data_packet_with_empty_payload_variants():
    """End Data 空 payload（body 仅 4 字节 tid）在有无 Start 时都能正确结束事务。"""
    async def run():
        payload = b"PAYLOAD-FOR-EMPTY-END"

        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            if idx == 1:      # Start(已知总长) → Data(全部) → End(空) → Response
                return [
                    (ptpip.PTPIP_START_DATA_PACKET, _start_body(tid, len(payload))),
                    (ptpip.PTPIP_DATA_PACKET, _data_body(tid, payload)),
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid)),
                    (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ]
            if idx == 2:      # 无 Start：Data(全部) → End(空) → Response
                return [
                    (ptpip.PTPIP_DATA_PACKET, _data_body(tid, payload)),
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid)),
                    (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ]
            if idx == 3:      # Start 声明 0 字节 → End(空) → Response
                return [
                    (ptpip.PTPIP_START_DATA_PACKET, _start_body(tid, 0)),
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid)),
                    (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ]
            # 只有 End(空) 的零数据响应
            return [
                (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid)),
                (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
            ]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert await client.get_device_info() == payload
                assert await client.get_device_info() == payload
                assert await client.get_device_info() == b""
                assert await client.get_device_info() == b""
                assert client.is_connected is True
            finally:
                await client.close()

    asyncio.run(run())


def test_glued_packets_in_single_tcp_write():
    """多个包粘在一次 TCP write 中到达（Start+Data+End+Response）：按帧重装、不乱序。"""
    async def run():
        payload = b"GLUED-" + bytes(range(256)) * 3

        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            if idx == 1:
                glued = b"".join([
                    _pack_packet(ptpip.PTPIP_START_DATA_PACKET, _start_body(tid, len(payload))),
                    _pack_packet(ptpip.PTPIP_DATA_PACKET, _data_body(tid, payload[:100])),
                    _pack_packet(ptpip.PTPIP_DATA_PACKET, _data_body(tid, payload[100:400])),
                    _pack_packet(ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, payload[400:])),
                    _pack_packet(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ])
                return [("RAW", glued)]
            if idx == 2:      # 无 Start：End(payload) + Response 同样粘在一次写里
                glued = (
                    _pack_packet(ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, b"SECOND"))
                    + _pack_packet(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))
                )
                return [("RAW", glued)]
            return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert await client.get_object_bytes(1) == payload
                assert await client.get_device_info() == b"SECOND"
                assert client.is_connected is True
            finally:
                await client.close()

    asyncio.run(run())


def test_packet_fragmented_across_many_small_writes():
    """与粘包相反：整段 Start+Data+End+Response 按 3 字节分片多次 write 到达，仍正确重装。"""
    async def run():
        payload = bytes(range(200))

        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            if idx == 1:
                blob = b"".join([
                    _pack_packet(ptpip.PTPIP_START_DATA_PACKET, _start_body(tid, len(payload))),
                    _pack_packet(ptpip.PTPIP_DATA_PACKET, _data_body(tid, payload[:70])),
                    _pack_packet(ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, payload[70:])),
                    _pack_packet(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ])
                return [("FRAG", (blob, 3))]
            return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert await client.get_object_bytes(1) == payload
                assert client.is_connected is True
            finally:
                await client.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 5. 响应处理：错误码 PtpError、transaction_id 校验、容错忽略
# ---------------------------------------------------------------------------

def test_error_response_code_0x2009_raises_ptperror_and_connection_stays_usable(tmp_path):
    """相机回 0x2009：抛 PtpError（code/name/str 正确）；连接仍可用，后续事务数据不串。"""
    async def run():
        info_blob = _object_info_bytes("DSCN0007.JPG", "20260101T123456", "20260101T123456")
        storage_blob = struct.pack("<II", 1, 0x00010001)

        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            if opcode == PTP_OC_GET_DEVICE_INFO:      # 出错后的下一条命令：数据必须干净，不得混入上一事务
                return [
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, b"AFTER-ERROR")),
                    (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ]
            if opcode == PTP_OC_GET_OBJECT_INFO:      # GetObjectInfo 正常
                return [
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, info_blob)),
                    (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ]
            if opcode == PTP_OC_GET_STORAGE_IDS:
                return [
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, storage_blob)),
                    (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ]
            # GetObject：第一次先发数据再回 0x2009；第二次（流式写盘）直接回 0x2009
            if idx == 1:
                return [
                    (ptpip.PTPIP_START_DATA_PACKET, _start_body(tid, 10)),
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, b"0123456789")),
                    (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, 0x2009, (params[0],))),
                ]
            return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, 0x2009))]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)

                exc = await _wait_for_error(client.get_object_bytes(0xDEADBEEF), PtpError)
                assert isinstance(exc, PtpIpError)
                assert exc.code == 0x2009 and exc.name == "InvalidObjectHandle"
                assert str(exc) == "PTP 错误 InvalidObjectHandle (0x2009)"
                assert "0x2009" in str(exc) and "InvalidObjectHandle" in str(exc)
                assert client.is_connected is True

                # 后续事务：响应/数据均正常，说明命令流未因错误响应失步
                assert await client.get_device_info() == b"AFTER-ERROR"
                info = await client.get_object_info(7)
                assert info.filename == "DSCN0007.JPG"
                assert await client.get_storage_ids() == [0x00010001]
                assert client.is_connected is True

                # 流式写盘路径同样是 PtpError；不写入任何数据
                dest = tmp_path / "invalid_handle.part"
                with pytest.raises(PtpError) as ei2:
                    await asyncio.wait_for(client.get_object_to_file(0xDEADBEEF, dest), timeout=3.0)
                assert ei2.value.code == 0x2009
                assert not dest.exists() or dest.stat().st_size == 0
                assert client.is_connected is True
            finally:
                await client.close()

    asyncio.run(run())


@pytest.mark.parametrize(
    "code, expected_name",
    [
        (0xA008, "VendorError"),      # 0xA000~0xFFFF 厂商自定义错误
        (0x2050, "UnknownError"),     # 未登记的标准码
    ],
)
def test_vendor_and_unregistered_error_codes_raise_ptperror(code, expected_name):
    """厂商码/未登记码同样抛 PtpError，str 含十六进制码，连接保持可用。"""
    async def run():
        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            if idx == 1:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, code))]
            return [
                (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, b"STILL-ALIVE")),
                (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
            ]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                exc = await _wait_for_error(client.get_device_info(), PtpError)
                assert exc.code == code and exc.name == expected_name
                assert f"0x{code:04X}" in str(exc) and expected_name in str(exc)
                assert client.is_connected is True
                assert await client.get_device_info() == b"STILL-ALIVE"
                assert client.is_connected is True
            finally:
                await client.close()

    asyncio.run(run())


def test_response_transaction_id_mismatch_is_protocol_error_without_hang():
    """Response 的 transaction_id 不匹配：按协议约定作为协议错误明确抛出（不静默、不挂死）。

    协议约定：Response 的 transaction_id 必须匹配当前事务，否则按协议错误处理；帧/协议错误
    统一归为 PtpConnectionError；tests/test_ptpip.py 亦按此断言。连接标记为未连接后由调用方重连。
    """
    async def run():
        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            return [
                (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, b"DATA-WITH-WRONG-RESPONSE-TID")),
                (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid + 7, PTP_RC_OK)),
            ]

        errors = []
        handler = _scripted_handler(responder, errors=errors)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                exc = await _wait_for_error(client.get_device_info(), PtpIpError, timeout=3.0)
                assert isinstance(exc, PtpConnectionError)
                assert not isinstance(exc, PtpTimeoutError)
                assert "transaction_id" in str(exc)
                assert client.is_connected is False     # 命令流已失步，按协议错误处理
                assert errors == []
            finally:
                await client.close()

    asyncio.run(run())


def test_mismatched_tid_data_packets_and_cmd_channel_event_are_ignored():
    """事务进行中：错 tid 的 Start/Data/End 与命令通道上的 Event 被忽略，不污染结果。"""
    async def run():
        payload = b"RIGHT-TRANSACTION"

        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            if idx == 1:
                wrong = tid + 1000
                return [
                    # 错 tid 的 Start 声明总长 999：若被误采信，正确数据到达后会报“长度不一致”
                    (ptpip.PTPIP_START_DATA_PACKET, _start_body(wrong, 999)),
                    (ptpip.PTPIP_DATA_PACKET, _data_body(wrong, b"WRONG")),
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(wrong, b"XXX")),
                    # 命令通道上混入 Event(type 8)：忽略
                    (ptpip.PTPIP_EVENT, _event_body(PTP_EC_OBJECT_ADDED, (123,), tid)),
                    # 随后才是正确 tid 的事务
                    (ptpip.PTPIP_START_DATA_PACKET, _start_body(tid, len(payload))),
                    (ptpip.PTPIP_DATA_PACKET, _data_body(tid, payload[:6])),
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, payload[6:])),
                    (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ]
            return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]

        errors = []
        handler = _scripted_handler(responder, errors=errors)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert await client.get_device_info() == payload
                assert client.is_connected is True
                assert errors == []
            finally:
                await client.close()

    asyncio.run(run())


def test_response_params_zero_to_five_parsed():
    """Command Response 的 params 个数按包长兼容 0~5 个。"""
    async def run():
        expected = [
            (0, []), (1, [0x11]), (2, [0x11, 0x22]), (3, [1, 2, 3]),
            (4, [1, 2, 3, 4]), (5, [1, 2, 3, 4, 5]),
        ]

        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            _n, values = expected[idx - 1]
            return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK, tuple(values)))]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                for _n, values in expected:
                    result = await asyncio.wait_for(client._transact(0x9999, ()), timeout=3.0)
                    assert result.code == PTP_RC_OK
                    assert result.params == values
                    assert result.data == b""
                assert client.is_connected is True
            finally:
                await client.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 6. 畸形帧：未知包类型 / 非法包长 / 截断 EOF / 半包停滞
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("bad_type", [0, 15, 99, 0xFFFFFFFF])
def test_unknown_packet_type_mid_transaction_raises_connection_error_without_hang(bad_type):
    """事务进行中收到未知包类型（长度合法、type 非法）：立即 PtpConnectionError，不等超时。"""
    async def run():
        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            return [("RAW", struct.pack("<II", 8, bad_type)), ("HOLD", None)]

        errors = []
        handler = _scripted_handler(responder, errors=errors)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=5.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                exc = await _wait_for_error(client.get_device_info(), PtpConnectionError, timeout=2.5)
                assert not isinstance(exc, PtpTimeoutError), "未知包类型不应拖到 io_timeout 才报超时"
                assert "包类型非法" in str(exc)
                assert client.is_connected is False
                assert errors == []
            finally:
                await client.close()

    asyncio.run(run())


@pytest.mark.parametrize("bad_length", [0, 1, 4, 7, ptpip.PTPIP_MAX_PACKET + 1, 0xFFFFFFFF])
def test_bad_packet_length_header_only_raises_immediately_without_hang(bad_length):
    """包头声明非法长度（<8 或 >64MiB）：只发 8 字节头、不发包体，客户端必须立即拒绝（不读 4GB、不等超时）。"""
    async def run():
        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            return [("RAW", struct.pack("<II", bad_length, 7)), ("HOLD", None)]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=5.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                exc = await _wait_for_error(client.get_device_info(), PtpConnectionError, timeout=2.5)
                assert not isinstance(exc, PtpTimeoutError)
                assert "包长度非法" in str(exc)
                assert client.is_connected is False
            finally:
                await client.close()

    asyncio.run(run())


def test_response_with_empty_body_raises_connection_error():
    """type 7 Response 但 body 为空（整包 8 字节，不足 6 字节响应头）：明确 PtpConnectionError。"""
    async def run():
        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            return [(ptpip.PTPIP_CMD_RESPONSE, b"")]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                exc = await _wait_for_error(client.get_device_info(), PtpConnectionError, timeout=2.5)
                assert not isinstance(exc, PtpTimeoutError)
                assert "过短" in str(exc)
                assert client.is_connected is False
            finally:
                await client.close()

    asyncio.run(run())


@pytest.mark.parametrize("mode", ["accept_then_close", "handshake_close", "mid_header", "mid_body"])
def test_truncated_eof_raises_connection_error_without_hang(mode):
    """截断 EOF（握手前/握手中/包体中途/包头中途）：PtpConnectionError 而非超时，不挂死。"""
    async def run():
        if mode == "accept_then_close":
            async def handle(reader, writer):
                with contextlib.suppress(Exception):
                    writer.close()

            async with _serve(handle) as port:
                client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=5.0)
                try:
                    exc = await _wait_for_error(client.connect(), PtpConnectionError, timeout=2.5)
                    assert not isinstance(exc, PtpTimeoutError)
                    assert client.is_connected is False
                finally:
                    await client.close()
            return

        if mode == "handshake_close":
            async def handle(reader, writer):
                try:
                    await _read_packet(reader)      # 读完 Init_Command_Request 后不回 Ack 直接关闭
                except (asyncio.IncompleteReadError, ConnectionError, OSError):
                    pass
                finally:
                    with contextlib.suppress(Exception):
                        writer.close()

            async with _serve(handle) as port:
                client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=5.0)
                try:
                    exc = await _wait_for_error(client.connect(), PtpConnectionError, timeout=2.5)
                    assert not isinstance(exc, PtpTimeoutError)
                    assert client.is_connected is False
                finally:
                    await client.close()
            return

        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            if mode == "mid_header":
                # 包头只到达 5/8 字节就 EOF
                return [("RAW", b"\x01\x02\x03\x04\x05"), ("CLOSE", None)]
            # 声明 100 字节包体，仅发 10 字节就 EOF
            return [("RAW", struct.pack("<II", 100, 10) + b"\x00" * 10), ("CLOSE", None)]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=5.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                exc = await _wait_for_error(client.get_device_info(), PtpConnectionError, timeout=2.5)
                assert not isinstance(exc, PtpTimeoutError)
                assert "已关闭" in str(exc)
                assert client.is_connected is False
            finally:
                await client.close()

    asyncio.run(run())


@pytest.mark.parametrize("stall_kind", ["partial_body", "missing_response"])
def test_stalled_half_packet_times_out_without_hanging(stall_kind):
    """包头/包体发到一半后服务端停滞但不关连接：按 io_timeout 抛 PtpTimeoutError，不永久挂死。"""
    async def run():
        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            if stall_kind == "partial_body":
                # 声明 100 字节包体，只发 10 字节后停滞
                return [("RAW", struct.pack("<II", 100, 10) + b"\x00" * 10), ("HOLD", None)]
            # 完整 Data 包已发，但永远等不到 End/Response
            return [
                (ptpip.PTPIP_DATA_PACKET, _data_body(tid, b"PARTIAL")),
                ("HOLD", None),
            ]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=0.4)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                exc = await _wait_for_error(client.get_device_info(), PtpTimeoutError, timeout=3.0)
                assert isinstance(exc, PtpConnectionError)
                assert "超时" in str(exc)
                assert client.is_connected is False
            finally:
                await client.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 7. 客户端解析鲁棒性：巨大 count / 过短 ObjectInfo 数据集
# ---------------------------------------------------------------------------

def test_huge_count_in_storage_and_handle_lists_is_clamped():
    """GetStorageIDs/GetObjectHandles 声明巨大 count（0xFFFFFFFF）但仅少量条目：按可用数据钳制，不崩溃。"""
    async def run():
        one_id = struct.pack("<I", 0x00010001)
        two_handles = struct.pack("<II", 11, 22)

        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            if idx == 1:      # GetStorageIDs：count=0xFFFFFFFF，实际只有 1 个 ID
                data = struct.pack("<I", 0xFFFFFFFF) + one_id
            elif idx == 2:    # GetObjectHandles：count=0xFFFFFFFF，实际只有 2 个句柄
                data = struct.pack("<I", 0xFFFFFFFF) + two_handles
            elif idx == 3:    # GetStorageIDs：只有 count，没有任何条目 → 空列表
                data = struct.pack("<I", 0xFFFFFFFF)
            elif idx == 4:    # GetObjectHandles：count=0xFFFFFFFF，实际 1 个句柄
                data = struct.pack("<I", 0xFFFFFFFF) + struct.pack("<I", 5)
            else:             # count=0 → 空列表
                data = struct.pack("<I", 0)
            return [
                (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, data)),
                (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
            ]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert await client.get_storage_ids() == [0x00010001]
                assert await client.get_object_handles(0x00010001) == [11, 22]
                assert await client.get_storage_ids() == []
                assert await client.get_object_handles(0x00010001) == [5]
                assert await client.get_object_handles(0x00010001) == []
                assert client.is_connected is True
            finally:
                await client.close()

    asyncio.run(run())


def test_get_object_info_short_dataset_raises_explicit_error_and_keeps_connection():
    """Response OK 但 ObjectInfo 数据集不足 52 字节（10/51 字节）：明确 PtpDataError（非连接断开），不崩溃。"""
    async def run():
        info_blob = _object_info_bytes("DSCN0009.JPG", "20260101T123456", "20260101T123456")

        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            if idx == 1:
                data = info_blob[:10]
            elif idx == 2:
                data = info_blob[:51]
            else:
                data = info_blob
            return [
                (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, data)),
                (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
            ]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                for _ in range(2):
                    exc = await _wait_for_error(client.get_object_info(1), PtpDataError, timeout=2.5)
                    assert not isinstance(exc, PtpConnectionError)
                    assert "过短" in str(exc)
                # 属于数据集解析错误而非帧错误：连接状态保持一致，后续正常数据集可解析
                assert client.is_connected is True
                info = await client.get_object_info(1)
                assert info.filename == "DSCN0009.JPG"
                assert client.is_connected is True
            finally:
                await client.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 8. 事件通道：空 body Ack / PING→PONG / 空闲不超时 / 畸形帧与 EOF
# ---------------------------------------------------------------------------

def test_event_channel_empty_ack_ping_pong_and_short_event_tolerated():
    """事件通道：空 body 的 Init_Event_Ack 可握手；PING(13) 回精确 PONG(14)；过短 Event 被忽略不中断。"""
    async def run():
        events = []
        got_events = asyncio.Event()
        received_pongs = []
        pong_event = asyncio.Event()
        second_pong = asyncio.Event()
        init_bodies = []
        errors = []

        def on_event(code, params):
            events.append((code, list(params)))
            if len(events) >= 2:
                got_events.set()

        async def event_handler(reader, writer):
            try:
                writer.write(struct.pack("<II", 8, ptpip.PTPIP_INIT_EVENT_ACK))   # 整包 8 字节、空 body
                await writer.drain()
                # ① PING：整包 8 字节 0x0D，客户端应回 PONG(14, 空 body)
                writer.write(struct.pack("<II", 8, ptpip.PTPIP_PING))
                await writer.drain()
                ptype, body = await asyncio.wait_for(_read_packet(reader), timeout=3.0)
                received_pongs.append((ptype, body))
                pong_event.set()
                # ② 过短 Event（body 仅 2 字节）应被忽略且不终止事件读取；随后是正常事件
                writer.write(_pack_packet(ptpip.PTPIP_EVENT, b"\x02\x40"))
                writer.write(_pack_packet(ptpip.PTPIP_EVENT, _event_body(PTP_EC_OBJECT_ADDED, (42,))))
                writer.write(_pack_packet(ptpip.PTPIP_EVENT, _event_body(0x4006, (1, 2, 3))))
                writer.write(struct.pack("<II", 8, ptpip.PTPIP_PING))
                await writer.drain()
                # ③ 第二次 PING 同样回 PONG
                ptype, body = await asyncio.wait_for(_read_packet(reader), timeout=3.0)
                received_pongs.append((ptype, body))
                second_pong.set()
                while await reader.read(1024):
                    pass
            except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.CancelledError):
                pass
            except Exception as exc:            # 记录脚本异常供断言
                errors.append(exc)

        handler = _scripted_handler(
            lambda idx, tid, opcode, params: [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))],
            event_handler=event_handler, event_init_bodies=init_bodies, errors=errors,
        )
        async with _serve(handler) as port:
            client = PtpIpClient(
                "127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0, event_callback=on_event,
            )
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                await asyncio.wait_for(pong_event.wait(), timeout=3.0)
                assert received_pongs[0] == (ptpip.PTPIP_PONG, b"")
                await asyncio.wait_for(got_events.wait(), timeout=3.0)
                assert events == [(PTP_EC_OBJECT_ADDED, [42]), (0x4006, [1, 2, 3])]
                await asyncio.wait_for(second_pong.wait(), timeout=3.0)
                assert received_pongs[1] == (ptpip.PTPIP_PONG, b"")
                assert init_bodies == [(ptpip.PTPIP_INIT_EVENT_REQUEST, struct.pack("<I", 3))]
                assert client.is_connected is True
                assert errors == []
            finally:
                await client.close()

    asyncio.run(run())


def test_event_channel_idle_longer_than_small_io_timeout_keeps_connection():
    """把 io_timeout 调小（0.25s）：事件通道空闲 4 倍 io_timeout 不得误判断线；之后事件/PING 仍正常。"""
    async def run():
        events = []
        got_events = asyncio.Event()
        pongs = []
        got_pong = asyncio.Event()
        disconnects = []
        errors = []

        def on_event(code, params):
            events.append((code, list(params)))
            if len(events) >= 2:
                got_events.set()

        async def event_handler(reader, writer):
            try:
                writer.write(_pack_packet(ptpip.PTPIP_INIT_EVENT_ACK))
                await writer.drain()
                # ① 空闲 1.0 秒（≈4 × io_timeout），期间不发送任何字节
                await asyncio.sleep(1.0)
                writer.write(_pack_packet(ptpip.PTPIP_EVENT, _event_body(PTP_EC_OBJECT_ADDED, (77,))))
                writer.write(struct.pack("<II", 8, ptpip.PTPIP_PING))
                await writer.drain()
                # ② 读取客户端 PONG
                ptype, body = await asyncio.wait_for(_read_packet(reader), timeout=3.0)
                pongs.append((ptype, body))
                got_pong.set()
                # ③ 再空闲 0.6 秒后继续投递事件，确认 PING 之后也不会超时
                await asyncio.sleep(0.6)
                writer.write(_pack_packet(ptpip.PTPIP_EVENT, _event_body(0x4006, (5,))))
                await writer.drain()
                while await reader.read(1024):
                    pass
            except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.CancelledError):
                pass
            except Exception as exc:
                errors.append(exc)

        handler = _scripted_handler(
            lambda idx, tid, opcode, params: [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))],
            event_handler=event_handler, errors=errors,
        )
        async with _serve(handler) as port:
            client = PtpIpClient(
                "127.0.0.1", port, connect_timeout=2.0, io_timeout=0.25,
                event_callback=on_event, disconnect_callback=disconnects.append,
            )
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert client.is_connected is True
                await asyncio.wait_for(got_events.wait(), timeout=4.0)
                assert events == [(PTP_EC_OBJECT_ADDED, [77]), (0x4006, [5])]
                await asyncio.wait_for(got_pong.wait(), timeout=3.0)
                assert pongs == [(ptpip.PTPIP_PONG, b"")]
                assert disconnects == [], f"事件通道空闲被误判断线: {disconnects}"
                assert client.is_connected is True
                # 命令通道在极小 io_timeout 下照常工作（服务端即时回 Response OK，无数据）
                assert await client.get_device_info() == b""
                assert client.is_connected is True
                assert errors == []
            finally:
                await client.close()

    asyncio.run(run())


@pytest.mark.parametrize(
    "mode", ["eof", "unknown_type", "length_under", "length_over", "truncated_body"]
)
def test_event_channel_eof_or_malformed_frame_notifies_disconnect_once(mode):
    """事件通道 EOF / 未知类型 / 非法包长 / 截断包体：未连接 + 只回调一次 disconnect_callback。"""
    async def run():
        disconnects = []
        got_disconnect = asyncio.Event()
        trigger = asyncio.Event()          # 由测试在 connect() 返回后才触发，避免与握手竞态混淆

        def on_disconnect(reason):
            disconnects.append(reason)
            got_disconnect.set()

        async def event_handler(reader, writer):
            try:
                writer.write(_pack_packet(ptpip.PTPIP_INIT_EVENT_ACK))
                await writer.drain()
                await asyncio.wait_for(trigger.wait(), timeout=3.0)
                if mode == "eof":
                    writer.close()
                    return
                if mode == "unknown_type":
                    raw = struct.pack("<II", 8, 42)            # 未知包类型 42
                elif mode == "length_under":
                    raw = struct.pack("<II", 4, 8)             # 包长 4 < 8
                elif mode == "length_over":
                    raw = struct.pack("<II", ptpip.PTPIP_MAX_PACKET + 1, 8)   # 包长超 64MiB 上限
                else:
                    raw = struct.pack("<II", 100, 8) + b"\x00" * 5            # 声明 100 字节仅发 5 字节
                writer.write(raw)
                await writer.drain()
                writer.close()
            except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.CancelledError):
                pass

        handler = _scripted_handler(
            lambda idx, tid, opcode, params: [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))],
            event_handler=event_handler,
        )
        async with _serve(handler) as port:
            client = PtpIpClient(
                "127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0,
                disconnect_callback=on_disconnect,
            )
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert client.is_connected is True
                trigger.set()
                await asyncio.wait_for(got_disconnect.wait(), timeout=3.0)
                await asyncio.sleep(0.1)           # 留时间观察是否重复回调
                assert len(disconnects) == 1
                assert isinstance(disconnects[0], str) and disconnects[0]
                assert "事件通道" in disconnects[0]
                assert client.is_connected is False
                await client.close()
                await client.close()               # 幂等，且不产生第二次回调
                await asyncio.sleep(0.15)
                assert len(disconnects) == 1
            finally:
                await client.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 9. 握手期间事件通道断开（回归测试）
# ---------------------------------------------------------------------------

def test_event_channel_eof_during_opensession_does_not_yield_dead_connected_client():
    """事件通道在 OpenSession 等待响应期间断开：connect() 不得返回“已连接”的僵尸状态。

    约定：is_connected 表示“握手完成且事件通道存活”；connect() 成功后事件读取任务应在运行；
    事件通道断开应触发一次 disconnect_callback。若握手期间事件通道已断开，connect() 必须
    抛 PtpIpError 并清理，不得以 is_connected=True 返回而事件任务已结束。
    """
    async def run():
        disconnects = []

        def on_disconnect(reason):
            disconnects.append(reason)

        async def event_handler(reader, writer):
            try:
                writer.write(_pack_packet(ptpip.PTPIP_INIT_EVENT_ACK))
                await writer.drain()
                writer.close()                          # 事件通道在 OpenSession 响应到达前断开
            except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.CancelledError):
                pass

        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                # 延迟 OpenSession 响应 0.35s，让事件通道 EOF 先被 _event_loop 处理
                return [("SLEEP", 0.35), (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]

        handler = _scripted_handler(responder, event_handler=event_handler)
        async with _serve(handler) as port:
            client = PtpIpClient(
                "127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0,
                disconnect_callback=on_disconnect,
            )
            try:
                connect_exc = None
                try:
                    await asyncio.wait_for(client.connect(), timeout=5.0)
                except PtpIpError as exc:
                    connect_exc = exc
                await asyncio.sleep(0.05)

                if connect_exc is not None:
                    # 可接受的正确行为之一：握手阶段发现事件通道已死 → 明确异常并清理
                    assert not isinstance(connect_exc, PtpTimeoutError)
                    assert client.is_connected is False
                    return

                # connect() 返回成功：事件通道必须仍存活，且握手期间不得已回调断线
                event_task = client._event_task
                assert disconnects == [], (
                    "事件通道在 OpenSession 期间已断开并触发 disconnect_callback "
                    f"{disconnects!r}，但 connect() 仍成功返回且 is_connected={client.is_connected} "
                    "（根因：ptpip.py:787 覆盖了 _event_loop 在 ptpip.py:697 设置的 _connected=False）"
                )
                assert client.is_connected is True, (
                    "connect() 成功但事件通道任务已结束（ptpip.py:787）"
                )
                assert event_task is not None and not event_task.done(), (
                    "connect() 成功后事件读取任务未在运行（ptpip.py:787）"
                )
            finally:
                await client.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 会话生命周期（ISO 15740）：OpenSession tid=0、CloseSession、0x201E 恢复、取消语义
# ---------------------------------------------------------------------------


def test_opensession_tid_zero_and_close_sends_closesession():
    """OpenSession 用 transaction_id=0，后续命令递增；close() 主动发送 CloseSession(0x1003)。"""
    async def run():
        commands = []

        def responder(idx, tid, opcode, params):
            commands.append((opcode, tid))
            return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            await asyncio.wait_for(client.connect(), timeout=3.0)
            await asyncio.wait_for(client.get_device_info(), timeout=3.0)
            await asyncio.wait_for(client.close(), timeout=3.0)
        assert commands == [
            (PTP_OC_OPEN_SESSION, 0),
            (PTP_OC_GET_DEVICE_INFO, 1),
            (ptpip.PTP_OC_CLOSE_SESSION, 2),
        ]

    asyncio.run(run())


def test_session_already_opened_closes_stale_session_and_retries():
    """OpenSession 返回 0x201E 时：best-effort CloseSession 清理残留会话，并以 tid=0 重试成功。"""
    async def run():
        commands = []
        opens = 0

        def responder(idx, tid, opcode, params):
            nonlocal opens
            commands.append((opcode, tid))
            if opcode == PTP_OC_OPEN_SESSION:
                opens += 1
                code = 0x201E if opens == 1 else PTP_RC_OK
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, code))]
            return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]

        errors = []
        handler = _scripted_handler(responder, errors=errors)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert client.is_connected is True
                assert [c[0] for c in commands[:3]] == [
                    PTP_OC_OPEN_SESSION, ptpip.PTP_OC_CLOSE_SESSION, PTP_OC_OPEN_SESSION
                ]
                assert commands[0][1] == 0 and commands[2][1] == 0
                await asyncio.wait_for(client.close(), timeout=3.0)
                assert commands[3] == (ptpip.PTP_OC_CLOSE_SESSION, 1)
            finally:
                await client.close()
        assert errors == []

    asyncio.run(run())


def test_cancel_during_transaction_marks_disconnected_and_rejects_reuse():
    """事务中途被取消：is_connected 立即为 False，后续命令明确报连接已失效而不是读旧响应。"""
    async def run():
        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            return [
                (ptpip.PTPIP_START_DATA_PACKET, _start_body(tid, 100000)),
                (ptpip.PTPIP_DATA_PACKET, _data_body(tid, b"x" * 64)),
                ("HOLD", None),
            ]

        errors = []
        handler = _scripted_handler(responder, errors=errors)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=5.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                task = asyncio.create_task(client.get_object_bytes(1))
                await asyncio.sleep(0.15)
                assert client.is_connected is True
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.wait_for(task, timeout=2.0)
                assert task.cancelled()
                assert client.is_connected is False
                with pytest.raises(PtpConnectionError) as ei:
                    await client.get_device_info()
                assert "已失效" in str(ei.value)
                await asyncio.wait_for(client.close(), timeout=3.0)
            finally:
                await client.close()
        assert errors == []

    asyncio.run(run())


def test_legacy_u32_start_ffffffff_is_unknown_total():
    """旧式 8 字节 Start（tid + u32）中 0xFFFFFFFF 表示未知总长，不应误报长度不一致。"""
    async def run():
        payload = b"LEGACY-UNKNOWN-TOTAL"

        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            return [
                (ptpip.PTPIP_START_DATA_PACKET, struct.pack("<II", tid, 0xFFFFFFFF)),
                (ptpip.PTPIP_DATA_PACKET, _data_body(tid, payload[:7])),
                (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, payload[7:])),
                (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
            ]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert await asyncio.wait_for(client.get_device_info(), timeout=3.0) == payload
                assert client.is_connected is True
            finally:
                await client.close()

    asyncio.run(run())


def test_memory_data_cap_aborts_malicious_camera(monkeypatch):
    """非流式事务累积数据超过上限（未知总长、逐块发送）时立即中止并标记未连接。"""
    monkeypatch.setattr(ptpip, "PTPIP_MAX_MEMORY_DATA", 16)

    async def run():
        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            return [
                (ptpip.PTPIP_START_DATA_PACKET, _start_body(tid, 0xFFFFFFFFFFFFFFFF)),
                (ptpip.PTPIP_DATA_PACKET, _data_body(tid, b"A" * 10)),
                (ptpip.PTPIP_DATA_PACKET, _data_body(tid, b"B" * 10)),
                (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
            ]

        errors = []
        handler = _scripted_handler(responder, errors=errors)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                with pytest.raises(PtpConnectionError) as ei:
                    await asyncio.wait_for(client.get_device_info(), timeout=3.0)
                assert "上限" in str(ei.value)
                assert client.is_connected is False
                # 连接已标记失效，后续命令被明确拒绝（不会在失步的流上继续读写）
                with pytest.raises(PtpConnectionError) as ei2:
                    await client.get_device_info()
                assert "已失效" in str(ei2.value)
            finally:
                await client.close()

    asyncio.run(run())


def test_object_size_cap_rejects_oversized_or_unknown_stream(tmp_path, monkeypatch):
    """恶意相机声明超大对象或未知总长下持续发送超限数据：下载中止、连接失效。"""
    monkeypatch.setattr(ptpip, "PTPIP_MAX_OBJECT_BYTES", 16)

    async def run():
        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            if idx == 1:  # Start 声明已知总长 32 > 上限 16 → 立即拒绝
                return [
                    (ptpip.PTPIP_START_DATA_PACKET, _start_body(tid, 32)),
                    (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, b"x" * 32)),
                    (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
                ]
            return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]

        errors = []
        handler = _scripted_handler(responder, errors=errors)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                dest = tmp_path / "too_big.bin"
                with pytest.raises(PtpConnectionError) as ei:
                    await asyncio.wait_for(client.get_object_to_file(1, dest), timeout=3.0)
                assert "上限" in str(ei.value)
                assert client.is_connected is False
                assert not dest.exists() or dest.stat().st_size == 0
            finally:
                await client.close()

    asyncio.run(run())


def test_object_size_cap_unknown_total_stream(tmp_path, monkeypatch):
    """Start 未知总长时，逐块累计超过单文件上限也会中止（防止无限数据流写满磁盘）。"""
    monkeypatch.setattr(ptpip, "PTPIP_MAX_OBJECT_BYTES", 16)

    async def run():
        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            return [
                (ptpip.PTPIP_START_DATA_PACKET, _start_body(tid, 0xFFFFFFFFFFFFFFFF)),
                (ptpip.PTPIP_DATA_PACKET, _data_body(tid, b"x" * 10)),
                (ptpip.PTPIP_DATA_PACKET, _data_body(tid, b"y" * 10)),
                (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid)),
                (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
            ]

        errors = []
        handler = _scripted_handler(responder, errors=errors)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                dest = tmp_path / "unknown_too_big.bin"
                with pytest.raises(PtpConnectionError) as ei:
                    await asyncio.wait_for(client.get_object_to_file(1, dest), timeout=3.0)
                assert "上限" in str(ei.value)
                assert client.is_connected is False
                # 第一块 10 字节已写出；触发上限的第二块不会被写入
                assert not dest.exists() or dest.stat().st_size <= 10
            finally:
                await client.close()

    asyncio.run(run())


def test_close_during_streaming_transaction_raises_ptp_error(tmp_path):
    """下载事务进行中并发 close()：下载任务得到 PtpConnectionError（而不是对 None 读的 AttributeError）。"""
    async def run():
        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            return [
                (ptpip.PTPIP_START_DATA_PACKET, _start_body(tid, 0xFFFFFFFFFFFFFFFF)),
                (ptpip.PTPIP_DATA_PACKET, _data_body(tid, b"chunk-1")),
                ("SLEEP", 5.0),
                (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid)),
                (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
            ]

        handler = _scripted_handler(responder)
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                dest = tmp_path / "stream.bin"
                download = asyncio.create_task(client.get_object_to_file(1, dest))
                await asyncio.sleep(0.2)  # 等待下载事务持锁并读到第一块数据
                started = asyncio.get_running_loop().time()
                await asyncio.wait_for(client.close(), timeout=4.0)
                elapsed = asyncio.get_running_loop().time() - started
                with pytest.raises(PtpConnectionError) as ei:
                    await asyncio.wait_for(download, timeout=3.0)
                assert "NoneType" not in repr(ei.value)
                assert elapsed < 3.5
                assert client.is_connected is False
            finally:
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(client.close(), timeout=3.0)

    asyncio.run(run())


def test_slow_close_session_rebuilds_channels_on_201e_recovery():
    """0x201E 恢复时 CloseSession 超时（残留 Cancel ack 的旧 tid）：重建两条 TCP 通道后重试成功。"""
    async def run():
        state = {"connections": 0, "commands": []}

        async def handle(reader, writer):
            try:
                ptype, _body = await _read_packet(reader)
                if ptype == ptpip.PTPIP_INIT_EVENT_REQUEST:
                    await _send_packet(writer, ptpip.PTPIP_INIT_EVENT_ACK, b"")
                    while await reader.read(1024):
                        pass
                    return
                if ptype != ptpip.PTPIP_INIT_COMMAND_REQUEST:
                    return
                state["connections"] += 1
                conn_no = state["connections"]
                await _send_packet(writer, ptpip.PTPIP_INIT_COMMAND_ACK, _ack_body())
                while True:
                    ptype, body = await _read_packet(reader)
                    if ptype == ptpip.PTPIP_CANCEL_TRANSACTION:
                        (c_tid,) = struct.unpack_from("<I", body, 0)
                        # 协议规定 Cancel 会收到 Command Response ack（带被取消事务的旧 tid）
                        await _send_packet(
                            writer, ptpip.PTPIP_CMD_RESPONSE, _response_body(c_tid, PTP_RC_OK)
                        )
                        continue
                    if ptype != ptpip.PTPIP_CMD_REQUEST:
                        continue
                    _dp, opcode, tid = struct.unpack_from("<IHI", body, 0)
                    state["commands"].append((conn_no, opcode, tid))
                    if opcode == PTP_OC_OPEN_SESSION:
                        code = 0x201E if conn_no == 1 else PTP_RC_OK
                        await _send_packet(writer, ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, code))
                    elif opcode == ptpip.PTP_OC_CLOSE_SESSION and conn_no == 1:
                        pass  # 故意不响应：客户端 1.5s 超时 → 取消 → 发 Cancel → 本连接回旧 tid ack
                    else:
                        await _send_packet(writer, ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))
            except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.CancelledError):
                pass
            except Exception as exc:
                state["error"] = repr(exc)
            finally:
                with contextlib.suppress(Exception):
                    writer.close()

        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
        try:
            await asyncio.wait_for(client.connect(), timeout=8.0)
            assert client.is_connected is True
            assert state["connections"] == 2, state
            # 第一次连接：OpenSession(tid=0) → 0x201E → CloseSession(tid=1) 超时
            assert state["commands"][:2] == [
                (1, PTP_OC_OPEN_SESSION, 0),
                (1, ptpip.PTP_OC_CLOSE_SESSION, 1),
            ], state["commands"]
            # 重建后的新通道：OpenSession 仍用 tid=0 并成功
            assert state["commands"][-1] == (2, PTP_OC_OPEN_SESSION, 0), state["commands"]
            assert "error" not in state
        finally:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(client.close(), timeout=4.0)
            server.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(server.wait_closed(), 2.0)

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 10. 协议审查剩余低优先项：F9 Ack 名称/版本、F2b CloseSession、F4 回调调度、F10 命令通道收尾
# ---------------------------------------------------------------------------


def test_init_command_ack_without_nul_and_version_1_1_parses_clean_name_and_version():
    """畸形 Ack：名称缺 NUL 终止符且紧跟 version 1.1（01 00 01 00）时，控制字符被截断、版本正确解析。"""
    async def run():
        ack = (
            struct.pack("<I", 9) + bytes(range(16))
            + "Cam".encode("utf-16-le") + struct.pack("<I", 0x00010001)   # 无 NUL + version 1.1
        )
        handler = _scripted_handler(
            lambda idx, tid, opcode, params: [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))],
            ack=ack,
        )
        async with _serve(handler) as port:
            client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert client.is_connected is True
                assert client.connection_number == 9
                assert client.camera_name == "Cam"
                assert client.protocol_version == (1, 1)
            finally:
                await client.close()

    asyncio.run(run())


def test_close_sends_closesession_after_event_channel_disconnect():
    """仅事件通道先断（_connected=False、命令通道仍可用）后 close()：仍 best-effort 发送 CloseSession。"""
    async def run():
        commands = []
        disconnects = []
        got_disconnect = asyncio.Event()
        trigger_event_close = asyncio.Event()
        errors = []

        def responder(idx, tid, opcode, params):
            commands.append((opcode, tid))
            return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]

        async def event_handler(reader, writer):
            try:
                writer.write(_pack_packet(ptpip.PTPIP_INIT_EVENT_ACK))
                await writer.drain()
                await asyncio.wait_for(trigger_event_close.wait(), timeout=3.0)
                writer.close()
            except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.CancelledError):
                pass

        handler = _scripted_handler(responder, event_handler=event_handler, errors=errors)
        async with _serve(handler) as port:
            client = PtpIpClient(
                "127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0,
                disconnect_callback=lambda reason: (disconnects.append(reason), got_disconnect.set()),
            )
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert client.is_connected is True
                trigger_event_close.set()
                await asyncio.wait_for(got_disconnect.wait(), timeout=3.0)
                assert client.is_connected is False
                assert commands == [(PTP_OC_OPEN_SESSION, 0)]

                await asyncio.wait_for(client.close(), timeout=4.0)
                # 事件通道先断不应阻止 close() 在仍可用的命令通道上释放相机会话
                assert commands == [(PTP_OC_OPEN_SESSION, 0), (ptpip.PTP_OC_CLOSE_SESSION, 1)]
                assert len(disconnects) == 1
                assert errors == []
            finally:
                await client.close()

    asyncio.run(run())


def test_slow_async_event_callback_does_not_block_pong_or_later_events():
    """事件回调在独立分发任务中按顺序执行：慢 async 回调期间 PONG 仍即时回应，后续事件保序不丢。"""
    async def run():
        loop = asyncio.get_running_loop()
        events = []
        first_callback_started = asyncio.Event()
        all_events_done = asyncio.Event()
        trigger_events = asyncio.Event()
        pong_info = {}
        errors = []

        async def on_event(code, params):
            events.append((code, list(params)))
            if len(events) == 1:
                first_callback_started.set()
                await asyncio.sleep(0.5)     # 模拟慢 async 回调
            else:
                all_events_done.set()

        async def event_handler(reader, writer):
            try:
                writer.write(_pack_packet(ptpip.PTPIP_INIT_EVENT_ACK))
                await writer.drain()
                await asyncio.wait_for(trigger_events.wait(), timeout=3.0)
                # 事件 A（回调 sleep 0.5s）与事件 B 连续到达
                writer.write(_pack_packet(ptpip.PTPIP_EVENT, _event_body(PTP_EC_OBJECT_ADDED, (101,))))
                writer.write(_pack_packet(ptpip.PTPIP_EVENT, _event_body(0x4006, (202,))))
                await writer.drain()
                await asyncio.wait_for(first_callback_started.wait(), timeout=3.0)
                await asyncio.sleep(0.05)    # 确认此刻回调 A 仍在 sleep 中
                t0 = loop.time()
                writer.write(struct.pack("<II", 8, ptpip.PTPIP_PING))
                await writer.drain()
                ptype, body = await asyncio.wait_for(_read_packet(reader), timeout=2.0)
                pong_info["elapsed"] = loop.time() - t0
                pong_info["packet"] = (ptype, body)
                while await reader.read(1024):
                    pass
            except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.CancelledError):
                pass
            except Exception as exc:
                errors.append(exc)

        handler = _scripted_handler(
            lambda idx, tid, opcode, params: [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))],
            event_handler=event_handler, errors=errors,
        )
        async with _serve(handler) as port:
            client = PtpIpClient(
                "127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0, event_callback=on_event,
            )
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                trigger_events.set()
                # 回调 A 仍在 sleep（0.5s）时 PONG 已回送
                await _poll_until(lambda: "packet" in pong_info, timeout=3.0)
                assert pong_info.get("packet") == (ptpip.PTPIP_PONG, b""), pong_info
                assert pong_info["elapsed"] < 0.35, pong_info["elapsed"]
                # 两个事件按到达顺序执行，慢回调不丢后续事件
                await asyncio.wait_for(all_events_done.wait(), timeout=3.0)
                assert events == [(PTP_EC_OBJECT_ADDED, [101]), (0x4006, [202])]
                assert client.is_connected is True
                assert errors == []
            finally:
                await client.close()

    asyncio.run(run())


@pytest.mark.parametrize("error_kind", ["frame_error", "length_mismatch"])
def test_command_channel_fatal_error_stops_event_task_and_notifies_disconnect(error_kind):
    """命令通道致命错误（帧错误/长度不一致）：事件任务退出、事件 TCP 关闭、disconnect_callback 仅一次。"""
    async def run():
        disconnects = []
        got_disconnect = asyncio.Event()
        event_channel_eof = asyncio.Event()
        errors = []

        def on_disconnect(reason):
            disconnects.append(reason)
            got_disconnect.set()

        async def event_handler(reader, writer):
            try:
                writer.write(_pack_packet(ptpip.PTPIP_INIT_EVENT_ACK))
                await writer.drain()
                # 事件通道保持打开，观察客户端是否在命令通道失效后主动关闭它
                while await reader.read(1024):
                    pass
                event_channel_eof.set()
            except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.CancelledError):
                pass

        def responder(idx, tid, opcode, params):
            if opcode == PTP_OC_OPEN_SESSION:
                return [(ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))]
            if error_kind == "frame_error":
                return [("RAW", struct.pack("<II", 8, 99))]   # 非法包类型 → PtpConnectionError
            # Start 声明 100 字节仅发 10 字节但 Response 为 OK → 数据长度不一致
            return [
                (ptpip.PTPIP_START_DATA_PACKET, _start_body(tid, 100)),
                (ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, b"0123456789")),
                (ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK)),
            ]

        handler = _scripted_handler(responder, event_handler=event_handler, errors=errors)
        async with _serve(handler) as port:
            client = PtpIpClient(
                "127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0,
                disconnect_callback=on_disconnect,
            )
            try:
                await asyncio.wait_for(client.connect(), timeout=3.0)
                assert client.is_connected is True
                event_task = client._event_task
                assert event_task is not None and not event_task.done()

                exc = await _wait_for_error(client.get_device_info(), PtpConnectionError, timeout=3.0)
                assert not isinstance(exc, PtpTimeoutError)
                assert client.is_connected is False

                # 命令通道已失效：事件任务退出、事件通道 TCP 被客户端关闭、disconnect_callback 仅一次
                await asyncio.wait_for(got_disconnect.wait(), timeout=3.0)
                assert len(disconnects) == 1, disconnects
                assert "命令通道" in disconnects[0]
                assert event_task.done()
                assert client._event_task is None
                await asyncio.wait_for(event_channel_eof.wait(), timeout=3.0)

                # 后续命令明确拒绝；close() 幂等且不重复回调
                with pytest.raises(PtpConnectionError):
                    await client.get_device_info()
                await asyncio.wait_for(client.close(), timeout=3.0)
                await asyncio.sleep(0.1)
                assert len(disconnects) == 1
                assert errors == []
            finally:
                await client.close()

    asyncio.run(run())


def test_command_channel_ping_is_answered_with_pong():
    """命令通道事务进行中收到 PING(13)：回 PONG(14)，且当前事务继续正常完成。"""
    async def run():
        pongs = []
        errors = []
        state = {"commands": []}

        async def handle(reader, writer):
            try:
                ptype, _body = await _read_packet(reader)
                if ptype == ptpip.PTPIP_INIT_EVENT_REQUEST:
                    await _send_packet(writer, ptpip.PTPIP_INIT_EVENT_ACK, b"")
                    while await reader.read(1024):
                        pass
                    return
                if ptype != ptpip.PTPIP_INIT_COMMAND_REQUEST:
                    return
                await _send_packet(writer, ptpip.PTPIP_INIT_COMMAND_ACK, _ack_body())
                while True:
                    ptype, body = await _read_packet(reader)
                    if ptype != ptpip.PTPIP_CMD_REQUEST:
                        continue
                    _dp, opcode, tid = struct.unpack_from("<IHI", body, 0)
                    state["commands"].append(opcode)
                    if opcode == PTP_OC_GET_DEVICE_INFO:
                        # 命令通道插入 PING：客户端必须回 PONG，然后事务继续
                        await _send_packet(writer, ptpip.PTPIP_PING, b"")
                        ptype, pbody = await asyncio.wait_for(_read_packet(reader), timeout=3.0)
                        pongs.append((ptype, pbody))
                        await _send_packet(
                            writer, ptpip.PTPIP_END_DATA_PACKET, _data_body(tid, b"AFTER-PING")
                        )
                    await _send_packet(writer, ptpip.PTPIP_CMD_RESPONSE, _response_body(tid, PTP_RC_OK))
            except (asyncio.IncompleteReadError, ConnectionError, OSError, asyncio.CancelledError):
                pass
            except Exception as exc:
                errors.append(exc)
            finally:
                with contextlib.suppress(Exception):
                    writer.close()

        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        client = PtpIpClient("127.0.0.1", port, connect_timeout=2.0, io_timeout=2.0)
        try:
            await asyncio.wait_for(client.connect(), timeout=3.0)
            assert await asyncio.wait_for(client.get_device_info(), timeout=3.0) == b"AFTER-PING"
            assert pongs == [(ptpip.PTPIP_PONG, b"")]
            assert state["commands"][:2] == [PTP_OC_OPEN_SESSION, PTP_OC_GET_DEVICE_INFO]
            assert client.is_connected is True
            assert errors == []
        finally:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(client.close(), timeout=4.0)
            server.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(server.wait_closed(), 2.0)

    asyncio.run(run())
