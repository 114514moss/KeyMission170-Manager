"""本地模拟尼康 KeyMission 170 相机（PTP/IP over TCP + HTTP 控制面）。

用途：在没有真机时对本地网页管理器做全链路测试。
  * 在内存中生成真实 JPEG 历史照片（Pillow 绘制带编号/时间的渐变图案），
    另加 1 个假视频 ``.MP4`` 与 1 个 ``.THM`` 干扰项，用于验证客户端图片过滤。
  * 句柄升序 = 从旧到新；``--interval`` 定时或控制面 ``POST /capture`` 触发新拍，
    并通过事件通道向已绑定且已 OpenSession 的连接广播 ObjectAdded(0x4002, [handle])。
  * 完整实现 PTP/IP 服务端：握手（Init_Command / Init_Event）、OpenSession、
    GetDeviceInfo（计数）、GetStorageIDs、GetObjectHandles、GetObjectInfo、
    GetObject（Start→Data*→End→Response，可分块延迟）、Event 通道与 PING/PONG。
  * 控制面 HTTP（纯 asyncio 实现，不阻塞事件循环）：
      GET  /status      相机状态快照
      POST /capture     立刻“新拍”一张并广播 ObjectAdded
      POST /disconnect  强制关闭所有 PTP/IP 连接（模拟相机断电/断 Wi-Fi）

命令行示例：
    python mock_camera.py --host 127.0.0.1 --port 15740 --history 8 --interval 15 --control-port 15741

进程内测试示例：
    server = MockCameraServer(port=0, control_port=None, history_count=4)
    await server.start()
    ...  # server.port 为实际监听端口
    await server.stop()
"""

from __future__ import annotations

import argparse
import asyncio
import colorsys
import contextlib
import io
import json
import logging
import random
import struct
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from PIL import Image, ImageDraw, ImageFont

# 允许作为脚本直接运行（脚本目录进入 sys.path[0]）以及被测试以模块方式导入
_THIS_DIR = str(Path(__file__).resolve().parent)
if _THIS_DIR not in sys.path:
    sys.path.insert(0, _THIS_DIR)

from ptpip import (  # noqa: E402
    PTP_EC_OBJECT_ADDED,
    PTP_OC_CLOSE_SESSION,
    PTP_OC_GET_DEVICE_INFO,
    PTP_OC_GET_OBJECT,
    PTP_OC_GET_OBJECT_HANDLES,
    PTP_OC_GET_OBJECT_INFO,
    PTP_OC_GET_STORAGE_IDS,
    PTP_OC_OPEN_SESSION,
    PTP_RC_OK,
    PTPIP_CMD_REQUEST,
    PTPIP_CMD_RESPONSE,
    PTPIP_DATA_PACKET,
    PTPIP_END_DATA_PACKET,
    PTPIP_EVENT,
    PTPIP_INIT_COMMAND_ACK,
    PTPIP_INIT_COMMAND_REQUEST,
    PTPIP_INIT_EVENT_ACK,
    PTPIP_INIT_EVENT_REQUEST,
    PTPIP_MAX_PACKET,
    PTPIP_PING,
    PTPIP_PONG,
    PTPIP_START_DATA_PACKET,
)

logger = logging.getLogger("km170.mock_camera")

# ---------------------------------------------------------------------------
# 模拟相机常量
# ---------------------------------------------------------------------------

CAMERA_NAME = "Nikon KeyMission 170"
CAMERA_GUID = bytes(range(0x10, 0x20))          # 固定的相机 GUID（16 字节）
PTPIP_PROTOCOL_VERSION = 0x00010000             # 1.0
STORAGE_ID = 0x00010001                         # 唯一的 SD 卡存储 ID

PTP_OFC_EXIF_JPEG = 0x3801
PTP_OFC_QT = 0x300D                             # 视频（QuickTime/MP4）

PTP_RC_SESSION_NOT_OPEN = 0x2003
PTP_RC_OPERATION_NOT_SUPPORTED = 0x2005
PTP_RC_INVALID_OBJECT_HANDLE = 0x2009

# 控制面 HTTP 读请求体上限与单行/头部数量上限
_HTTP_MAX_BODY = 64 * 1024
_HTTP_MAX_HEADERS = 100
_HTTP_READ_TIMEOUT = 10.0

_VIDEO_FILENAME = "DSCN0101.MP4"
_THM_FILENAME = "DSCN0101.THM"


class _MockProtocolError(Exception):
    """模拟相机收到的 PTP/IP 帧不合法。"""


# ---------------------------------------------------------------------------
# 数据模型
# ---------------------------------------------------------------------------

@dataclass
class _MockObject:
    """模拟相机内的一个对象（照片/视频/缩略图）。"""

    handle: int
    filename: str
    format_code: int
    data: bytes
    capture_date: str      # PTP 原始格式 YYYYMMDDTHHMMSS
    width: int
    height: int
    is_image: bool         # 是否应被客户端当作可备份照片（MP4/THM 为 False）
    sequence: int


class _CmdConnection:
    """一条命令通道 TCP 连接的状态。"""

    __slots__ = ("reader", "writer", "connection_number", "session_open")

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, connection_number: int) -> None:
        self.reader = reader
        self.writer = writer
        self.connection_number = connection_number
        self.session_open = False


class _EventConnection:
    """一条已绑定到连接号的事件通道 TCP 连接。"""

    __slots__ = ("reader", "writer", "connection_number")

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, connection_number: int) -> None:
        self.reader = reader
        self.writer = writer
        self.connection_number = connection_number


# ---------------------------------------------------------------------------
# PTP 数据集打包辅助（全部小端序）
# ---------------------------------------------------------------------------

def _utf16z(text: str) -> bytes:
    """UTF-16LE 编码并以 0x0000 结尾（无长度前缀，用于 Init Guid 名称）。"""
    return text.encode("utf-16-le") + b"\x00\x00"


def _ptp_string(text: str) -> bytes:
    """PTP String：首字节 N（UTF-16LE 码元数，含结尾 NUL）+ N×2 字节 UTF-16LE。"""
    if not text:
        return b"\x00"
    encoded = text.encode("utf-16-le") + b"\x00\x00"
    n = len(encoded) // 2
    if n > 255:
        encoded = encoded[: 254 * 2] + b"\x00\x00"   # 截断到 254 码元 + NUL
        n = 255
    return bytes([n]) + encoded


def _ptp_u16_array(values: list[int]) -> bytes:
    """PTP UINT16 数组：count(u32) + 每项 u16（小端）。"""
    return struct.pack("<I", len(values)) + b"".join(struct.pack("<H", int(v) & 0xFFFF) for v in values)


def _ptp_u32_array(values: list[int]) -> bytes:
    """PTP UINT32 数组：count(u32) + 每项 u32（小端）。"""
    return struct.pack("<I", len(values)) + b"".join(struct.pack("<I", int(v) & 0xFFFFFFFF) for v in values)


def _build_device_info() -> bytes:
    """构造结构合理的 GetDeviceInfo 数据集（小端）。"""
    operations = [
        PTP_OC_GET_DEVICE_INFO, PTP_OC_OPEN_SESSION, PTP_OC_CLOSE_SESSION, PTP_OC_GET_STORAGE_IDS,
        PTP_OC_GET_OBJECT_HANDLES, PTP_OC_GET_OBJECT_INFO, PTP_OC_GET_OBJECT,
    ]
    events = [PTP_EC_OBJECT_ADDED]
    image_formats = [PTP_OFC_EXIF_JPEG]
    parts = [
        struct.pack("<H", 100),                    # StandardVersion（1.00）
        struct.pack("<I", 0x00000006),             # VendorExtensionID
        struct.pack("<H", 100),                    # VendorExtensionVersion
        _ptp_string(""),                           # VendorExtensionDesc
        struct.pack("<H", 0),                      # FunctionalMode
        _ptp_u16_array(operations),                # OperationsSupported
        _ptp_u16_array(events),                    # EventsSupported
        _ptp_u16_array([]),                        # DevicePropertiesSupported
        _ptp_u16_array(image_formats),             # CaptureFormats
        _ptp_u16_array(image_formats),             # ImageFormats
        _ptp_string("Nikon Corporation"),          # Manufacturer
        _ptp_string(CAMERA_NAME),                  # Model
        _ptp_string("1.0-mock"),                   # DeviceVersion
        _ptp_string("0000000MOCK0001"),            # SerialNumber
    ]
    return b"".join(parts)


_DEVICE_INFO_BYTES = _build_device_info()


def _build_object_info(obj: _MockObject) -> bytes:
    """构造 ObjectInfo 数据集（52 字节固定字段 + 4 个 PTP String），全部小端。"""
    # 固定 52 字节：
    #   偏移  0 StorageID(u32) | 4 ObjectFormat(u16) | 6 ProtectionStatus(u16) | 8 Size(u32)
    #   偏移 12 ThumbFormat(u16) | 14 ThumbSize(u32) | 18 ThumbW(u32) | 22 ThumbH(u32)
    #   偏移 26 ImageW(u32) | 30 ImageH(u32) | 34 BitDepth(u32) | 38 Parent(u32)
    #   偏移 42 AssocType(u16) | 44 AssocDesc(u32) | 48 Sequence(u32)
    fixed = struct.pack(
        "<IHHIHIIIIIIIHII",
        STORAGE_ID,                               # StorageID
        obj.format_code,                          # ObjectFormat
        0,                                        # ProtectionStatus
        len(obj.data),                            # ObjectCompressedSize
        0,                                        # ThumbFormat
        0,                                        # ThumbCompressedSize
        0,                                        # ThumbPixWidth
        0,                                        # ThumbPixHeight
        obj.width,                                # ImagePixWidth
        obj.height,                               # ImagePixHeight
        24 if obj.is_image else 0,                # ImageBitDepth
        0,                                        # ParentObject
        0,                                        # AssociationType
        0,                                        # AssociationDesc
        obj.sequence,                             # SequenceNumber
    )
    # 依次：Filename / CaptureDate / ModificationDate / Keywords
    strings = (
        _ptp_string(obj.filename)
        + _ptp_string(obj.capture_date)
        + _ptp_string(obj.capture_date)
        + _ptp_string("")
    )
    return fixed + strings


# ---------------------------------------------------------------------------
# 图像生成（Pillow，纯内存）
# ---------------------------------------------------------------------------

def _load_font(size: int) -> ImageFont.ImageFont:
    """优先加载可缩放默认字体（Pillow ≥ 10.1 支持 size 参数），失败则退回位图字体。"""
    try:
        return ImageFont.load_default(size=max(8, int(size)))
    except Exception:
        return ImageFont.load_default()


def _render_photo_jpeg(index: int, capture_dt: datetime, width: int, height: int) -> bytes:
    """生成一张带编号与时间的“真实”JPEG：渐变底色 + 噪声纹理 + 色条 + 圆环 + 信息板。"""
    rng = random.Random(0x5EED0000 + index * 7919)

    # 1) 低分辨率HSV 对角渐变，再双三次放大到目标尺寸（色相随编号变化，肉眼可区分）
    gw, gh = 32, 24
    pixels: list[tuple[int, int, int]] = []
    hue_base = (index * 53) % 360
    for y in range(gh):
        for x in range(gw):
            hue = ((hue_base + x * 5 + y * 3) % 360) / 360.0
            sat = 0.55 + 0.35 * (y / max(1, gh - 1))
            val = 0.30 + 0.60 * (x / max(1, gw - 1))
            r, g, b = colorsys.hsv_to_rgb(hue, sat, val)
            pixels.append((int(r * 255), int(g * 255), int(b * 255)))
    base = Image.new("RGB", (gw, gh))
    base.putdata(pixels)
    img = base.resize((width, height), Image.Resampling.BICUBIC)

    # 2) 半分辨率随机噪声（双线性放大）按 12% 混合：制造真实照片级的细节熵，
    #    使 JPEG 体积接近真实照片，也让每张图字节内容唯一、便于测试区分。
    nw, nh = max(1, width // 2), max(1, height // 2)
    noise = Image.frombytes("RGB", (nw, nh), rng.randbytes(nw * nh * 3)).resize(
        (width, height), Image.Resampling.BILINEAR
    )
    img = Image.blend(img, noise, 0.12)

    draw = ImageDraw.Draw(img)
    scale = max(0.1, width / 1600.0)

    # 3) 顶部色条：数量与宽度随编号变化
    bar_colors = [(245, 180, 0), (232, 82, 60), (64, 160, 200), (240, 240, 236), (40, 44, 52), (120, 200, 120)]
    bar_h = max(4, int(height * 0.06))
    x = 0
    for i in range((index % 5) + 2):
        w = int(width * (0.04 + 0.03 * ((index + i) % 4)))
        draw.rectangle([x, 0, min(width, x + w), bar_h], fill=bar_colors[(index + i) % len(bar_colors)])
        x += w
        if x >= width:
            break

    # 4) 醒目圆环：位置与半径由编号决定（区分度最高）
    cx = int(width * (0.18 + 0.64 * (((index * 37) % 11) / 10.0)))
    cy = int(height * (0.24 + 0.42 * (((index * 53) % 7) / 6.0)))
    radius = int(height * (0.10 + 0.05 * (index % 3)))
    ring_w = max(3, int(18 * scale))
    draw.ellipse([cx - radius, cy - radius, cx + radius, cy + radius], outline=(255, 214, 10), width=ring_w)
    inner = radius // 2
    draw.ellipse([cx - inner, cy - inner, cx + inner, cy + inner], fill=(20, 22, 26))

    # 5) 底部信息板：大号文件名 + 拍摄时间 + 编号
    font_big = _load_font(int(120 * scale))
    font_mid = _load_font(int(50 * scale))
    slate_h = max(24, int(height * 0.26))
    top = height - slate_h
    draw.rectangle([0, top, width, height], fill=(16, 18, 22))
    draw.rectangle([0, top, width, top + max(2, int(6 * scale))], fill=(245, 180, 0))
    pad = max(4, int(width * 0.04))
    draw.text((pad, top + int(slate_h * 0.12)), f"DSCN{index:04d}.JPG", font=font_big, fill=(245, 180, 0))
    stamp = capture_dt.strftime("%Y-%m-%d %H:%M:%S")
    draw.text(
        (pad, top + int(slate_h * 0.64)),
        f"{stamp}  ·  MOCK SAMPLE #{index:04d}",
        font=font_mid,
        fill=(236, 236, 230),
    )

    buf = io.BytesIO()
    img.save(buf, format="JPEG", quality=86)
    return buf.getvalue()


def _fake_mp4_bytes(index: int) -> bytes:
    """伪 MP4 数据：以 ftyp box 开头 + 确定性随机字节（仅用于验证客户端跳过视频）。"""
    header = struct.pack(">I4s", 24, b"ftyp") + b"mp42" + struct.pack(">I", 0) + b"mp42isom"
    rng = random.Random(0x4D503400 + index)
    return header + rng.randbytes(64 * 1024)


# ---------------------------------------------------------------------------
# 模拟相机服务
# ---------------------------------------------------------------------------

class MockCameraServer:
    """进程内可用的模拟 KeyMission 170（PTP/IP + 可选 HTTP 控制面）。"""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 15740,
        *,
        history_count: int = 8,
        auto_interval: float = 0.0,
        control_port: int | None = None,
        chunk_size: int = 512 * 1024,
        chunk_delay: float = 0.0,
        width: int = 1600,
        height: int = 1200,
        include_non_images: bool = True,
    ) -> None:
        self.host = host
        self._requested_port = int(port)
        self.port: int | None = None                 # start() 后为实际监听端口
        self._requested_control_port = control_port
        self.control_port: int | None = None         # start() 后为实际控制端口；None 表示禁用
        self.history_count = max(0, int(history_count))
        self.auto_interval = float(auto_interval)
        self.chunk_size = max(1, int(chunk_size))
        self.chunk_delay = max(0.0, float(chunk_delay))
        self.width = int(width)
        self.height = int(height)
        self.include_non_images = bool(include_non_images)

        # 统计量（供 /status 与测试断言）
        self.get_device_info_count = 0
        self.events_sent = 0
        self.pings_sent = 0
        self.pongs_received = 0

        self._objects: dict[int, _MockObject] = {}
        self._next_handle = 1
        self._next_connection_number = 0
        self._photo_counter = 0
        self._last_capture_dt: datetime | None = None

        self._cmds: dict[int, _CmdConnection] = {}
        self._events: dict[int, _EventConnection] = {}
        self._ptp_server: asyncio.AbstractServer | None = None
        self._control_server: asyncio.AbstractServer | None = None
        self._auto_task: asyncio.Task[None] | None = None
        self._capture_lock = asyncio.Lock()
        self._started = False

    # ---- 生命周期 -------------------------------------------------------

    async def start(self) -> None:
        """生成初始对象并开始监听 PTP/IP（及控制面）端口。"""
        if self._started:
            return
        # 1) 先在内存中生成历史对象（放到线程里做 CPU 密集的 JPEG 编码，避免阻塞事件循环）；
        #    stop() 后再次 start() 不重复生成，保持对象表不变
        if not self._objects:
            await asyncio.to_thread(self._generate_initial_objects)
        # 2) PTP/IP 服务（命令通道与事件通道共用同一端口，由首包类型区分）
        self._ptp_server = await asyncio.start_server(self._handle_ptp_client, self.host, self._requested_port)
        self.port = int(self._ptp_server.sockets[0].getsockname()[1])
        # 3) HTTP 控制面（仅绑定 127.0.0.1）
        if self._requested_control_port is not None:
            self._control_server = await asyncio.start_server(
                self._handle_control_client, "127.0.0.1", int(self._requested_control_port)
            )
            self.control_port = int(self._control_server.sockets[0].getsockname()[1])
        # 4) 定时自动拍摄
        if self.auto_interval > 0:
            self._auto_task = asyncio.create_task(self._auto_capture_loop(), name="mock-auto-capture")
        self._started = True
        logger.info(
            "模拟相机已启动：PTP/IP %s:%s，控制面 %s，历史照片 %d 张",
            self.host, self.port,
            f"http://127.0.0.1:{self.control_port}" if self.control_port else "已禁用",
            self.history_count,
        )

    async def stop(self) -> None:
        """停止监听、关闭所有连接与后台任务（幂等）。"""
        self._started = False
        if self._auto_task is not None:
            self._auto_task.cancel()
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await self._auto_task
            self._auto_task = None
        await self.drop_connections()
        for attr in ("_ptp_server", "_control_server"):
            server = getattr(self, attr)
            setattr(self, attr, None)
            if server is not None:
                server.close()
                # Python 3.12 的 wait_closed 会等待活动连接结束；这里加超时兜底避免卡死
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    await asyncio.wait_for(server.wait_closed(), timeout=3.0)

    # ---- 对象生成 -------------------------------------------------------

    def _generate_initial_objects(self) -> None:
        """生成 history_count 张 JPEG 历史照片 + 可选 MP4/THM 干扰项（同步执行）。"""
        now = datetime.now().replace(microsecond=0)
        n = self.history_count
        last_dt: datetime | None = None
        for i in range(1, n + 1):
            # 每张间隔 1 分钟，最后一张在 2 分钟前 → 之后的新拍时间一定更新
            dt = now - timedelta(seconds=120 + (n - i) * 60)
            self._create_photo(dt)
            last_dt = dt
        if self.include_non_images:
            extra_dt = now - timedelta(seconds=60)
            self._add_video_and_thm(extra_dt)
            if last_dt is None or extra_dt > last_dt:
                last_dt = extra_dt
        self._last_capture_dt = last_dt

    def _create_photo(self, dt: datetime, data: bytes | None = None) -> _MockObject:
        """新增一张照片对象（句柄递增）。``data`` 为空时同步渲染 JPEG。"""
        self._photo_counter += 1
        index = self._photo_counter
        if data is None:
            data = _render_photo_jpeg(index, dt, self.width, self.height)
        handle = self._next_handle
        self._next_handle += 1
        obj = _MockObject(
            handle=handle,
            filename=f"DSCN{index:04d}.JPG",
            format_code=PTP_OFC_EXIF_JPEG,
            data=data,
            capture_date=dt.strftime("%Y%m%dT%H%M%S"),
            width=self.width,
            height=self.height,
            is_image=True,
            sequence=index,
        )
        self._objects[handle] = obj
        return obj

    def _add_video_and_thm(self, dt: datetime) -> None:
        """加入 1 个假视频（format 0x300D）与 1 个 .THM 干扰项（format 0x3801，JPEG 数据）。

        两者都能被 GetObjectHandles 列出、GetObjectInfo 解析、GetObject 拉取，
        但 is_image 为 False：客户端必须靠格式码/扩展名规则把它们过滤掉。
        """
        stamp = dt.strftime("%Y%m%dT%H%M%S")

        mp4_handle = self._next_handle
        self._next_handle += 1
        self._objects[mp4_handle] = _MockObject(
            handle=mp4_handle,
            filename=_VIDEO_FILENAME,
            format_code=PTP_OFC_QT,
            data=_fake_mp4_bytes(101),
            capture_date=stamp,
            width=1920,
            height=1080,
            is_image=False,
            sequence=101,
        )

        thm_handle = self._next_handle
        self._next_handle += 1
        self._objects[thm_handle] = _MockObject(
            handle=thm_handle,
            filename=_THM_FILENAME,
            format_code=PTP_OFC_EXIF_JPEG,   # .THM 实际是 JPEG 数据 → 必须靠扩展名过滤
            data=_render_photo_jpeg(101, dt, 160, 120),
            capture_date=stamp,
            width=160,
            height=120,
            is_image=False,
            sequence=102,
        )

    # ---- 公开操作 -------------------------------------------------------

    async def capture(self) -> dict:
        """立刻“新拍”一张 JPEG：新增对象并广播 ObjectAdded，返回对象摘要。"""
        async with self._capture_lock:
            now = datetime.now().replace(microsecond=0)
            if self._last_capture_dt is not None and now <= self._last_capture_dt:
                now = self._last_capture_dt + timedelta(seconds=1)
            self._last_capture_dt = now
            index = self._photo_counter + 1
            # JPEG 渲染放到线程，避免阻塞正在进行的 GetObject 分块发送
            data = await asyncio.to_thread(_render_photo_jpeg, index, now, self.width, self.height)
            obj = self._create_photo(now, data=data)
            await self._broadcast_object_added(obj.handle)
        return {
            "handle": obj.handle,
            "filename": obj.filename,
            "capture_date": obj.capture_date,
            "size": len(obj.data),
        }

    async def drop_connections(self) -> int:
        """强制关闭所有 PTP/IP 连接（模拟相机断电/断 Wi-Fi），返回关闭的连接数。"""
        dropped = 0
        events = list(self._events.values())
        cmds = list(self._cmds.values())
        self._events.clear()
        self._cmds.clear()
        for ev in events:
            if self._kill_writer(ev.writer):
                dropped += 1
        for cmd in cmds:
            if self._kill_writer(cmd.writer):
                dropped += 1
        if dropped:
            logger.info("已强制断开 %d 条 PTP/IP 连接", dropped)
        return dropped

    def list_objects(self) -> list[dict]:
        """按句柄升序列出全部对象（含非图片干扰项）。"""
        return [
            {
                "handle": obj.handle,
                "filename": obj.filename,
                "format_code": obj.format_code,
                "is_image": obj.is_image,
                "capture_date": obj.capture_date,
                "size": len(obj.data),
            }
            for obj in sorted(self._objects.values(), key=lambda o: o.handle)
        ]

    def snapshot_object_bytes(self, handle: int) -> bytes | None:
        """返回某句柄对象的完整原始字节（供测试与客户端下载结果逐字节比对）。"""
        obj = self._objects.get(int(handle))
        return obj.data if obj is not None else None

    def status(self) -> dict:
        """相机状态快照：当前连接数、已发事件数、GetDeviceInfo 计数、对象列表。"""
        return {
            "connections": len(self._cmds) + len(self._events),
            "events_sent": self.events_sent,
            "get_device_info_count": self.get_device_info_count,
            "objects": self.list_objects(),
        }

    # ---- 底层 TCP 收发 --------------------------------------------------

    @staticmethod
    def _kill_writer(writer: asyncio.StreamWriter) -> bool:
        """立即中止一条连接（优先 abort 发送 RST，模拟断电）；返回是否确实关闭了一条连接。"""
        transport = getattr(writer, "transport", None)
        try:
            if transport is not None:
                if transport.is_closing():
                    return False
                transport.abort()
                return True
            if writer.is_closing():
                return False
            writer.close()
            return True
        except Exception:
            return False

    @staticmethod
    async def _read_packet(reader: asyncio.StreamReader) -> tuple[int, bytes]:
        """读取客户端发来的一个完整 PTP/IP 包，返回 (type, body)。

        包头（8 字节，小端）：length(u32) + type(u32)；length 含包头，合法范围 [8, 64MiB]。
        """
        header = await reader.readexactly(8)
        length, ptype = struct.unpack("<II", header)
        if length < 8 or length > PTPIP_MAX_PACKET:
            raise _MockProtocolError(f"非法包长度 {length}")
        body = await reader.readexactly(length - 8) if length > 8 else b""
        return ptype, body

    @staticmethod
    async def _send_packet(writer: asyncio.StreamWriter, ptype: int, body: bytes = b"") -> None:
        """发送一个 PTP/IP 包：length(u32) + type(u32) + body（小端）。"""
        writer.write(struct.pack("<II", 8 + len(body), ptype) + body)
        await writer.drain()

    async def _send_response(
        self, writer: asyncio.StreamWriter, tid: int, code: int, params: list[int] | tuple[int, ...] = ()
    ) -> None:
        """发送 Command Response（type 7）。

        body 布局（小端）：偏移 0 response_code(u16) + 偏移 2 transaction_id(u32) + 偏移 6 params[n](u32)。
        """
        body = struct.pack("<HI", code, tid) + b"".join(struct.pack("<I", int(p)) for p in params)
        await self._send_packet(writer, PTPIP_CMD_RESPONSE, body)

    async def _send_data_chunk(self, writer: asyncio.StreamWriter, ptype: int, tid: int, chunk: bytes) -> None:
        """发送 Data(10) 或 End Data(12) 包。body（小端）：偏移 0 transaction_id(u32) + 偏移 4 payload。"""
        await self._send_packet(writer, ptype, struct.pack("<I", tid) + chunk)

    async def _send_data_in(self, writer: asyncio.StreamWriter, tid: int, payload: bytes) -> None:
        """小数据量的 data-in：Start(9) → End(12，携带全部数据) → Response(7, 0x2001)。"""
        # Start Data body（小端）：偏移 0 transaction_id(u32) + 偏移 4 total_length(u64)
        await self._send_packet(writer, PTPIP_START_DATA_PACKET, struct.pack("<IQ", tid, len(payload)))
        await self._send_data_chunk(writer, PTPIP_END_DATA_PACKET, tid, payload)
        await self._send_response(writer, tid, PTP_RC_OK)

    # ---- 事件通道 -------------------------------------------------------

    async def _broadcast_object_added(self, handle: int) -> None:
        """向已绑定且已 OpenSession 的事件连接广播 ObjectAdded(0x4002, [handle])。"""
        # Event（type 8）body 布局（小端）：
        #   偏移 0: event_code(u16) = 0x4002
        #   偏移 2: transaction_id(u32) = 0
        #   偏移 6: params[0](u32) = handle
        body = struct.pack("<HII", PTP_EC_OBJECT_ADDED, 0, handle)
        for cno, ev in list(self._events.items()):
            cmd = self._cmds.get(cno)
            if cmd is None or not cmd.session_open:
                continue
            if ev.writer.is_closing():
                continue
            try:
                await self._send_packet(ev.writer, PTPIP_EVENT, body)
                self.events_sent += 1
            except (ConnectionError, OSError):
                pass

    # ---- PTP/IP 连接处理 ------------------------------------------------

    async def _handle_ptp_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """PTP/IP 端口统一入口：按首包类型分派到命令通道或事件通道。"""
        try:
            ptype, body = await self._read_packet(reader)
            if ptype == PTPIP_INIT_COMMAND_REQUEST:
                await self._serve_command_channel(reader, writer, body)
            elif ptype == PTPIP_INIT_EVENT_REQUEST:
                await self._serve_event_channel(reader, writer, body)
            else:
                logger.warning("PTP/IP 端口收到未知首包类型 %d，关闭连接", ptype)
        except (asyncio.IncompleteReadError, ConnectionError, OSError, _MockProtocolError) as exc:
            logger.debug("PTP/IP 连接结束：%r", exc)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("模拟相机处理 PTP/IP 连接时发生异常")
        finally:
            with contextlib.suppress(Exception):
                writer.close()

    async def _serve_command_channel(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, first_body: bytes
    ) -> None:
        """命令通道：Init_Command 握手后循环处理 Command Request。"""
        # Init_Command_Request body（小端）：
        #   偏移 0 GUID[16] + 偏移 16 FriendlyName(UTF-16LE NUL 结尾，无长度前缀) + version(u32)
        if len(first_body) < 16:
            raise _MockProtocolError("Init_Command_Request 过短")
        client_guid = bytes(first_body[:16])

        self._next_connection_number += 1
        cno = self._next_connection_number
        conn = _CmdConnection(reader, writer, cno)
        self._cmds[cno] = conn

        # Init_Command_Ack body（小端）：
        #   偏移 0 connection_number(u32) + 偏移 4 camera GUID[16]
        #   + 偏移 20 FriendlyName(UTF-16LE NUL 结尾) + version(u32)=0x00010000
        ack_body = (
            struct.pack("<I", cno)
            + CAMERA_GUID
            + _utf16z(CAMERA_NAME)
            + struct.pack("<I", PTPIP_PROTOCOL_VERSION)
        )
        await self._send_packet(writer, PTPIP_INIT_COMMAND_ACK, ack_body)
        logger.info("命令通道握手完成：连接号=%d 客户端 GUID=%s", cno, client_guid.hex())

        try:
            while True:
                ptype, body = await self._read_packet(reader)
                if ptype == PTPIP_CMD_REQUEST:
                    if not await self._handle_command(conn, body):
                        break
                elif ptype == PTPIP_PING:
                    await self._send_packet(writer, PTPIP_PONG)
                elif ptype in (PTPIP_PONG,):
                    pass
                else:
                    logger.warning("命令通道收到未支持的包类型 %d，已忽略", ptype)
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            pass
        finally:
            if self._cmds.get(cno) is conn:
                self._cmds.pop(cno, None)
            logger.info("命令通道连接关闭：连接号=%d", cno)

    async def _handle_command(self, conn: _CmdConnection, body: bytes) -> bool:
        """处理一条 Command Request，返回 False 表示帧错误应断开连接。

        Command Request body（小端）：
          偏移 0(包偏移  8): data_phase(u32)
          偏移 4(包偏移 12): opcode(u16)
          偏移 6(包偏移 14): transaction_id(u32)
          偏移 10(包偏移 18): params[5]（5 × u32，未用补 0；解析时按实际长度兼容）
        """
        if len(body) < 10:
            return False
        data_phase, opcode, tid = struct.unpack_from("<IHI", body, 0)
        n = min(5, (len(body) - 10) // 4)
        params = list(struct.unpack_from(f"<{n}I", body, 10)) if n else []
        writer = conn.writer

        if opcode == PTP_OC_GET_DEVICE_INFO:
            self.get_device_info_count += 1
            await self._send_data_in(writer, tid, _DEVICE_INFO_BYTES)
            return True

        if opcode == PTP_OC_OPEN_SESSION:
            conn.session_open = True
            await self._send_response(writer, tid, PTP_RC_OK)
            return True

        if opcode == PTP_OC_CLOSE_SESSION:
            conn.session_open = False
            await self._send_response(writer, tid, PTP_RC_OK)
            return True

        if not conn.session_open:
            await self._send_response(writer, tid, PTP_RC_SESSION_NOT_OPEN)
            return True

        if opcode == PTP_OC_GET_STORAGE_IDS:
            payload = struct.pack("<II", 1, STORAGE_ID)   # count(u32)=1 + storage_id(u32)
            await self._send_data_in(writer, tid, payload)
            return True

        if opcode == PTP_OC_GET_OBJECT_HANDLES:
            storage_id = params[0] if len(params) > 0 else 0
            format_code = params[1] if len(params) > 1 else 0
            # params[2] 为 parent_handle：模拟器是扁平结构，忽略该过滤条件
            handles: list[int] = []
            if storage_id in (0, 0xFFFFFFFF, STORAGE_ID):
                for h in sorted(self._objects):
                    obj = self._objects[h]
                    if format_code in (0, 0xFFFFFFFF) or obj.format_code == format_code:
                        handles.append(h)
            payload = struct.pack("<I", len(handles)) + b"".join(struct.pack("<I", h) for h in handles)
            await self._send_data_in(writer, tid, payload)
            return True

        if opcode == PTP_OC_GET_OBJECT_INFO:
            handle = params[0] if params else 0
            obj = self._objects.get(handle)
            if obj is None:
                await self._send_response(writer, tid, PTP_RC_INVALID_OBJECT_HANDLE)
                return True
            await self._send_data_in(writer, tid, _build_object_info(obj))
            return True

        if opcode == PTP_OC_GET_OBJECT:
            handle = params[0] if params else 0
            obj = self._objects.get(handle)
            if obj is None:
                await self._send_response(writer, tid, PTP_RC_INVALID_OBJECT_HANDLE)
                return True
            await self._send_object_stream(writer, tid, obj.data)
            return True

        await self._send_response(writer, tid, PTP_RC_OPERATION_NOT_SUPPORTED)
        return True

    async def _send_object_stream(self, writer: asyncio.StreamWriter, tid: int, data: bytes) -> None:
        """GetObject 的 data-in 流程：Start(9) → Data(10)* → End(12，最后一块) → Response(7)。

        每块之间按 chunk_delay 休眠（用于制造“历史下载进行中”的窗口，验证新拍插队/断线重连）。
        """
        total = len(data)
        # Start Data body（小端）：偏移 0 transaction_id(u32) + 偏移 4 total_length(u64，已知)
        await self._send_packet(writer, PTPIP_START_DATA_PACKET, struct.pack("<IQ", tid, total))
        chunk_size = max(1, self.chunk_size)
        offset = 0
        while True:
            chunk = data[offset:offset + chunk_size]
            offset += len(chunk)
            is_last = offset >= total
            if self.chunk_delay > 0:
                await asyncio.sleep(self.chunk_delay)
            await self._send_data_chunk(
                writer, PTPIP_END_DATA_PACKET if is_last else PTPIP_DATA_PACKET, tid, chunk
            )
            if is_last:
                break
        await self._send_response(writer, tid, PTP_RC_OK)

    async def _serve_event_channel(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, first_body: bytes
    ) -> None:
        """事件通道：Init_Event 绑定连接号后，持续读取客户端的 PONG/PING。"""
        # Init_Event_Request body（小端）：偏移 0 connection_number(u32)，整包 12 字节
        if len(first_body) < 4:
            raise _MockProtocolError("Init_Event_Request 过短")
        (cno,) = struct.unpack_from("<I", first_body, 0)

        # Init_Event_Ack（type 4）无 body，整包 8 字节
        await self._send_packet(writer, PTPIP_INIT_EVENT_ACK)

        old = self._events.pop(cno, None)
        if old is not None:
            self._kill_writer(old.writer)
        ev = _EventConnection(reader, writer, cno)
        self._events[cno] = ev
        logger.info("事件通道已绑定：连接号=%d", cno)

        try:
            # 握手后立即发一个 PING(13)，验证客户端会自动回 PONG(14)
            await self._send_packet(writer, PTPIP_PING)
            self.pings_sent += 1
            while True:
                ptype, _body = await self._read_packet(reader)
                if ptype == PTPIP_PONG:
                    self.pongs_received += 1
                elif ptype == PTPIP_PING:
                    await self._send_packet(writer, PTPIP_PONG)
                else:
                    logger.debug("事件通道收到包类型 %d，已忽略", ptype)
        except (asyncio.IncompleteReadError, ConnectionError, OSError, _MockProtocolError):
            pass
        finally:
            if self._events.get(cno) is ev:
                self._events.pop(cno, None)
            logger.info("事件通道连接关闭：连接号=%d", cno)

    # ---- 自动拍摄 -------------------------------------------------------

    async def _auto_capture_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self.auto_interval)
                try:
                    await self.capture()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("自动拍摄失败")
        except asyncio.CancelledError:
            raise

    # ---- HTTP 控制面（纯 asyncio 最小实现） ------------------------------

    async def _handle_control_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request_line = await asyncio.wait_for(reader.readline(), timeout=_HTTP_READ_TIMEOUT)
            if not request_line:
                return
            parts = request_line.decode("latin-1", errors="replace").strip().split()
            if len(parts) < 2:
                await self._send_http(writer, 400, {"error": "bad request"})
                return
            method, target = parts[0].upper(), parts[1]
            path = target.split("?", 1)[0]

            # 读完请求头（只关心 Content-Length，其余丢弃）
            content_length = 0
            header_count = 0
            while True:
                line = await asyncio.wait_for(reader.readline(), timeout=_HTTP_READ_TIMEOUT)
                if not line or line in (b"\r\n", b"\n"):
                    break
                header_count += 1
                if header_count > _HTTP_MAX_HEADERS:
                    await self._send_http(writer, 400, {"error": "too many headers"})
                    return
                name, _, value = line.decode("latin-1", errors="replace").partition(":")
                if name.strip().lower() == "content-length":
                    try:
                        content_length = int(value.strip())
                    except ValueError:
                        content_length = 0

            # 读取请求体（有大小上限；空 body 合法；POST 无 body 也容忍）
            if content_length > 0:
                if content_length > _HTTP_MAX_BODY:
                    await self._send_http(writer, 413, {"error": "request body too large"})
                    return
                try:
                    await asyncio.wait_for(reader.readexactly(content_length), timeout=_HTTP_READ_TIMEOUT)
                except asyncio.IncompleteReadError:
                    pass

            if method == "GET" and path == "/status":
                await self._send_http(writer, 200, self.status())
            elif method == "POST" and path == "/capture":
                result = await self.capture()
                await self._send_http(writer, 200, result)
            elif method == "POST" and path == "/disconnect":
                dropped = await self.drop_connections()
                await self._send_http(writer, 200, {"dropped": dropped})
            else:
                await self._send_http(writer, 404, {"error": "not found"})
        except (asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError, OSError):
            pass
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("控制面处理请求时发生异常")
        finally:
            with contextlib.suppress(Exception):
                writer.close()

    @staticmethod
    async def _send_http(writer: asyncio.StreamWriter, status: int, payload: Any) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        reason = {200: "OK", 400: "Bad Request", 404: "Not Found", 413: "Payload Too Large"}.get(status, "OK")
        head = (
            f"HTTP/1.1 {status} {reason}\r\n"
            "Content-Type: application/json; charset=utf-8\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Cache-Control: no-store\r\n"
            "Connection: close\r\n"
            "\r\n"
        ).encode("latin-1")
        writer.write(head + body)
        await writer.drain()


# ---------------------------------------------------------------------------
# 命令行入口
# ---------------------------------------------------------------------------

def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mock_camera.py",
        description="本地模拟尼康 KeyMission 170 相机（PTP/IP over TCP + HTTP 控制面），用于无真机全链路测试。",
    )
    parser.add_argument("--host", default="127.0.0.1", help="PTP/IP 监听地址（默认 127.0.0.1）")
    parser.add_argument("--port", type=int, default=15740, help="PTP/IP 监听端口（默认 15740）")
    parser.add_argument("--history", type=int, default=8, help="启动时生成的历史照片数量（默认 8，另加 1 个 MP4 与 1 个 THM 干扰项）")
    parser.add_argument("--interval", type=float, default=15.0, help="自动新拍间隔秒数；0 表示关闭（默认 15）")
    parser.add_argument("--control-port", type=int, default=15741, help="HTTP 控制面端口（默认 15741）")
    parser.add_argument("--no-control", action="store_true", help="禁用 HTTP 控制面")
    parser.add_argument("--chunk-delay-ms", type=float, default=0.0, help="GetObject 每块发送后的延迟（毫秒，默认 0）")
    parser.add_argument("--chunk-size", type=int, default=512 * 1024, help="GetObject 分块大小（字节，默认 524288）")
    parser.add_argument("--width", type=int, default=1600, help="生成照片宽度（默认 1600）")
    parser.add_argument("--height", type=int, default=1200, help="生成照片高度（默认 1200）")
    return parser


async def _run_cli(args: argparse.Namespace) -> None:
    server = MockCameraServer(
        host=args.host,
        port=args.port,
        history_count=max(0, args.history),
        auto_interval=max(0.0, args.interval),
        control_port=None if args.no_control else args.control_port,
        chunk_size=max(1, args.chunk_size),
        chunk_delay=max(0.0, args.chunk_delay_ms) / 1000.0,
        width=args.width,
        height=args.height,
    )
    await server.start()
    objects = server.list_objects()
    images = sum(1 for o in objects if o["is_image"])
    control = f"http://127.0.0.1:{server.control_port}" if server.control_port else "已禁用"
    print(
        f"[mock_camera] PTP/IP 监听 {args.host}:{server.port} | 控制面 {control} | "
        f"对象 {len(objects)} 个（图片 {images}，干扰项 {len(objects) - images}）| "
        f"自动新拍间隔 {server.auto_interval:g}s",
        flush=True,
    )
    try:
        await asyncio.Event().wait()   # 永久运行，直到被取消 / Ctrl+C
    except asyncio.CancelledError:
        pass
    finally:
        await server.stop()


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = build_arg_parser().parse_args(argv)
    try:
        asyncio.run(_run_cli(args))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
