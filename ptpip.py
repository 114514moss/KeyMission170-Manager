"""PTP/IP（Picture Transfer Protocol over IP）客户端封装。

用于通过 Wi-Fi 与尼康 KeyMission 170 等相机通信：
  * 双通道握手：Command/Data 通道（Init_Command_Request/Ack）+ Event 通道
    （Init_Event_Request/Ack），随后 OpenSession。
  * 所有多字节整数均为 **小端序（Little-Endian）**，struct 格式串一律以 ``<`` 开头。
  * 基础包 = length(u32) + type(u32) + body，length 含 8 字节包头。

仅依赖标准库（asyncio 裸流），不引入第三方库。
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import re
import struct
import uuid
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterable

logger = logging.getLogger("km170.ptpip")

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------

PTPIP_PORT = 15740
PTP_RC_OK = 0x2001

#: 单个 PTP/IP 包（含 8 字节包头）允许的最大长度：64 MiB
PTPIP_MAX_PACKET = 64 * 1024 * 1024

#: 非流式事务（读设备信息 / 对象列表 / ObjectInfo 等）在内存中累积的数据上限：64 MiB
PTPIP_MAX_MEMORY_DATA = 64 * 1024 * 1024

#: 单个对象（流式下载的原图）大小上限：1 GiB，防止恶意相机用无限数据流写满磁盘
PTPIP_MAX_OBJECT_BYTES = 1024 * 1024 * 1024

#: PTP/IP 协议版本 1.0：u32 值 0x00010000 → (major=1, minor=0)
PTPIP_VERSION = 0x00010000

# 包类型（type 字段，u32）
PTPIP_INIT_COMMAND_REQUEST = 1   # GUID[16] + FriendlyName(UTF-16LE NUL 结尾，无长度前缀) + version(u32)
PTPIP_INIT_COMMAND_ACK = 2       # connection_number(u32) + GUID[16] + FriendlyName + version(u32，可缺省)
PTPIP_INIT_EVENT_REQUEST = 3     # connection_number(u32)，整包 12 字节
PTPIP_INIT_EVENT_ACK = 4         # 无 body，整包 8 字节
PTPIP_INIT_FAIL = 5              # reason(u32)，整包 12 字节
PTPIP_CMD_REQUEST = 6            # 固定 38 字节：data_phase(u32)+opcode(u16)+tid(u32)+params[5](u32)
PTPIP_CMD_RESPONSE = 7           # response_code(u16)+tid(u32)+params[n](u32)
PTPIP_EVENT = 8                  # event_code(u16)+tid(u32)+params[n](u32)
PTPIP_START_DATA_PACKET = 9      # tid(u32)+total_length(u64，可 0xFFFFFFFFFFFFFFFF 表示未知)
PTPIP_DATA_PACKET = 10           # tid(u32)+payload
PTPIP_CANCEL_TRANSACTION = 11    # tid(u32)
PTPIP_END_DATA_PACKET = 12       # tid(u32)+payload（最后一块数据）
PTPIP_PING = 13                  # 空包（整包 8 字节）
PTPIP_PONG = 14                  # 空包（整包 8 字节）

_VALID_PACKET_TYPES = frozenset(range(1, 15))

# 操作码（PTP OpCode）
PTP_OC_GET_DEVICE_INFO = 0x1001
PTP_OC_OPEN_SESSION = 0x1002
PTP_OC_CLOSE_SESSION = 0x1003
PTP_OC_GET_STORAGE_IDS = 0x1004
PTP_OC_GET_OBJECT_HANDLES = 0x1007
PTP_OC_GET_OBJECT_INFO = 0x1008
PTP_OC_GET_OBJECT = 0x1009

# 响应码
PTP_RC_SESSION_ALREADY_OPENED = 0x201E
# CloseSession 为 best-effort：相机无响应时不能拖慢断线/重连
CLOSE_SESSION_TIMEOUT = 1.5

# 事件码（PTP EventCode）
PTP_EC_OBJECT_ADDED = 0x4002

# Command Request 的 data_phase 字段
PTP_DP_NO_DATA_OR_DATA_IN = 1   # 无数据，或数据从相机流向本机（data-in）
PTP_DP_DATA_OUT = 2             # 数据从本机发往相机

#: PTP 响应码名称表（标准 0x2000~0x2023）
PTP_RC_NAMES: dict[int, str] = {
    0x2000: "Undefined",
    0x2001: "OK",
    0x2002: "GeneralError",
    0x2003: "SessionNotOpen",
    0x2004: "InvalidTransactionID",
    0x2005: "OperationNotSupported",
    0x2006: "ParameterNotSupported",
    0x2007: "IncompleteTransfer",
    0x2008: "InvalidStorageId",
    0x2009: "InvalidObjectHandle",
    0x200A: "DevicePropNotSupported",
    0x200B: "InvalidObjectFormatCode",
    0x200C: "StoreFull",
    0x200D: "ObjectWriteProtected",
    0x200E: "StoreReadOnly",
    0x200F: "AccessDenied",
    0x2010: "NoThumbnailPresent",
    0x2011: "SelfTestFailed",
    0x2012: "PartialDeletion",
    0x2013: "StoreNotAvailable",
    0x2014: "SpecificationByFormatUnsupported",
    0x2015: "NoValidObjectInfo",
    0x2016: "InvalidCodeFormat",
    0x2017: "UnknownVendorCode",
    0x2018: "CaptureAlreadyTerminated",
    0x2019: "DeviceBusy",
    0x201A: "InvalidParentObject",
    0x201B: "InvalidDevicePropFormat",
    0x201C: "InvalidDevicePropValue",
    0x201D: "InvalidParameter",
    0x201E: "SessionAlreadyOpened",
    0x201F: "TransactionCanceled",
    0x2020: "SpecificationOfDestinationUnsupported",
    0x2021: "InvalidEnumHandle",
    0x2022: "NoStreamEnabled",
    0x2023: "InvalidDataSet",
}

#: 视为“图片”的 PTP 对象格式码（JPEG/PNG/TIFF/BMP/GIF 等）
IMAGE_FORMAT_CODES: frozenset[int] = frozenset({
    0x3801,  # EXIF/JPEG
    0x3802,  # TIFF-EP
    0x3803,  # FlashPix
    0x3804,  # BMP
    0x3805,  # CIFF
    0x3807,  # GIF
    0x3808,  # JFIF
    0x3809,  # PCD
    0x380A,  # PICT
    0x380B,  # PNG
    0x380D,  # TIFF
    0x380E,  # TIFF-IT
    0x380F,  # JP2
    0x3810,  # JPX
    0x3811,  # DNG
})

#: 允许备份的图片扩展名白名单：只有这些扩展名才视为照片。
#: 采用白名单（而不是只排除视频）可避免相机返回 evil.html / evil.svg 等伪装文件被当成照片保存并以内联方式回放。
IMAGE_EXTENSIONS: frozenset[str] = frozenset({
    "jpg", "jpeg", "jpe", "jfif",   # JPEG（KeyMission 170 实拍照片为 .JPG）
    "png", "gif", "bmp",
    "tif", "tiff",
    "jp2", "jpx", "jpf", "j2k",
    "webp", "dng",
})

#: 视频/附属文件扩展名（保留作参考展示；is_image_info 已改为白名单判断，这些扩展名天然不在白名单内）
NON_IMAGE_EXTENSIONS: frozenset[str] = frozenset({
    "thm", "lrv", "lvf",          # 缩略图/低码率代理/视频附属
    "mp4", "mov", "m4v", "avi",   # 常见视频容器
    "3gp", "3g2", "mkv", "mpg", "mpeg", "wmv", "asf", "mts", "m2ts",
    "xmp", "aae",                 # 元数据附属文件
})


# ---------------------------------------------------------------------------
# 异常体系
# ---------------------------------------------------------------------------

class PtpIpError(Exception):
    """PTP/IP 相关错误的基类。"""


class PtpConnectionError(PtpIpError):
    """连接层错误：TCP 失败 / EOF / 帧格式错误 / 数据长度不一致等。"""


class PtpTimeoutError(PtpConnectionError):
    """连接层超时错误（连接、读取或写入超时）。"""


class PtpDataError(PtpIpError):
    """相机返回的数据集内容非法（如 ObjectInfo 过短）。仅影响当前对象，不表示连接断开。"""


class PtpError(PtpIpError):
    """相机返回了非 0x2001 的 PTP 响应码（协议层业务错误）。"""

    def __init__(self, code: int, name: str | None = None) -> None:
        self.code = int(code) & 0xFFFFFFFF
        if name is None:
            name = PTP_RC_NAMES.get(self.code)
            if name is None:
                # 0xA000~0xFFFF 为厂商自定义错误，其余为未登记的标准码
                name = "VendorError" if self.code >= 0xA000 else "UnknownError"
        self.name = name
        # 形如："PTP 错误 InvalidObjectHandle (0x2009)"
        super().__init__(f"PTP 错误 {self.name} (0x{self.code:04X})")


# ---------------------------------------------------------------------------
# 数据模型与解析辅助函数
# ---------------------------------------------------------------------------

@dataclass
class ObjectInfo:
    """GetObjectInfo(0x1008) 返回的对象信息数据集（全部字段已按小端解析）。"""

    storage_id: int
    format_code: int
    protection_status: int
    size: int
    thumb_format: int
    thumb_size: int
    thumb_width: int
    thumb_height: int
    width: int
    height: int
    bit_depth: int
    parent_object: int
    association_type: int
    association_desc: int
    sequence_number: int
    filename: str
    capture_date: str
    modification_date: str


def _decode_utf16z(data: bytes, offset: int) -> tuple[str, int]:
    """解析 UTF-16LE、以 ``\\x00\\x00`` 结尾的字符串（无长度前缀）。

    返回 ``(文本, 结束 NUL 之后的偏移)``。若缓冲区中没有 NUL 终止符，
    则解码到缓冲区末尾（兼容个别不写终止符的相机实现）。
    """
    end = offset
    size = len(data)
    while end + 1 < size:
        if data[end] == 0 and data[end + 1] == 0:
            break
        end += 2
    text = data[offset:end].decode("utf-16-le", errors="replace")
    next_offset = min(end + 2, size)
    return text, next_offset


def _unpack_ptp_string(data: bytes, offset: int) -> tuple[str, int]:
    """解析 PTP String（ObjectInfo 尾部的 Filename/CaptureDate 等字段）。

    布局（小端）：
      * 偏移 offset+0 : N（u8）—— UTF-16LE 码元数量（包含结尾的 NUL 码元）
      * 偏移 offset+1 : N × 2 字节 UTF-16LE 文本
    N=0 表示空串。返回 ``(文本, 解析后的新偏移)``。
    """
    size = len(data)
    if offset >= size:
        logger.warning("ObjectInfo 字符串字段越界（偏移 %d，数据长 %d），按空串处理", offset, size)
        return "", offset
    n = data[offset]
    offset += 1
    if n == 0:
        return "", offset
    byte_len = n * 2
    end = offset + byte_len
    if end > size:
        logger.warning(
            "ObjectInfo 字符串越界：声明 %d 字节，仅剩 %d 字节，按可用数据截断",
            byte_len, size - offset,
        )
        end = size
    text = data[offset:end].decode("utf-16-le", errors="replace")
    # 去掉结尾 NUL（以及其后可能存在的填充）
    text = text.split("\x00", 1)[0]
    return text, end


def unpack_object_info(data: bytes) -> ObjectInfo:
    """解析 GetObjectInfo(0x1008) 返回的 ObjectInfo 数据集（小端序）。

    固定部分 52 字节布局：
      偏移  0: StorageID            (u32)
      偏移  4: ObjectFormat         (u16)
      偏移  6: ProtectionStatus     (u16)
      偏移  8: ObjectCompressedSize (u32)
      偏移 12: ThumbFormat          (u16)
      偏移 14: ThumbCompressedSize  (u32)
      偏移 18: ThumbPixWidth        (u32)
      偏移 22: ThumbPixHeight       (u32)
      偏移 26: ImagePixWidth        (u32)
      偏移 30: ImagePixHeight       (u32)
      偏移 34: ImageBitDepth        (u32)
      偏移 38: ParentObject         (u32)
      偏移 42: AssociationType      (u16)
      偏移 44: AssociationDesc      (u32)
      偏移 48: SequenceNumber       (u32)
    偏移 52 起依次为 4 个 PTP String：Filename / CaptureDate / ModificationDate / Keywords。
    """
    if len(data) < 52:
        raise PtpDataError(f"GetObjectInfo 数据过短：{len(data)} 字节（至少需要 52 字节）")

    # "<IHHIHIIIIIIIHII"：15 个字段，合计
    #   I×11 + H×4 = 44 + 8 = 52 字节（无对齐填充）。
    # 注意：偏移 14~38 连续 7 个 u32 —— ThumbCompressedSize / ThumbPixWidth / ThumbPixHeight /
    # ImagePixWidth / ImagePixHeight / ImageBitDepth / ParentObject。
    (
        storage_id,
        format_code,
        protection_status,
        size,
        thumb_format,
        thumb_size,
        thumb_width,
        thumb_height,
        width,
        height,
        bit_depth,
        parent_object,
        association_type,
        association_desc,
        sequence_number,
    ) = struct.unpack_from("<IHHIHIIIIIIIHII", data, 0)

    offset = 52
    filename, offset = _unpack_ptp_string(data, offset)
    capture_date, offset = _unpack_ptp_string(data, offset)
    modification_date, offset = _unpack_ptp_string(data, offset)
    _keywords, offset = _unpack_ptp_string(data, offset)

    return ObjectInfo(
        storage_id=storage_id,
        format_code=format_code,
        protection_status=protection_status,
        size=size,
        thumb_format=thumb_format,
        thumb_size=thumb_size,
        thumb_width=thumb_width,
        thumb_height=thumb_height,
        width=width,
        height=height,
        bit_depth=bit_depth,
        parent_object=parent_object,
        association_type=association_type,
        association_desc=association_desc,
        sequence_number=sequence_number,
        filename=filename,
        capture_date=capture_date,
        modification_date=modification_date,
    )


def is_image_info(info: ObjectInfo) -> bool:
    """判断对象是否为可备份的照片：格式码命中图片集合，且扩展名在白名单内。"""
    if info.format_code not in IMAGE_FORMAT_CODES:
        return False
    name = (info.filename or "").strip()
    if not name:
        return False
    # 取文件名部分（兼容相机返回带路径分隔符的情况），再做小写扩展名判断
    base = name.replace("\\", "/").rsplit("/", 1)[-1]
    ext = base.rsplit(".", 1)[-1].lower() if "." in base else ""
    # 白名单：视频、.THM/.LRV 以及 .html/.svg 等非图片文件一律跳过
    return ext in IMAGE_EXTENSIONS


# 三类时间写法：PTP 紧凑格式 / EXIF 式（冒号分隔）/ ISO 8601（短横线分隔）
_RE_PTP_COMPACT = re.compile(r"^(\d{4})(\d{2})(\d{2})[T ](\d{2})(\d{2})(\d{2})")
_RE_PTP_COLON = re.compile(r"^(\d{4})[:-](\d{2})[:-](\d{2})[T ](\d{2}):(\d{2}):(\d{2})")


def normalize_ptp_time(raw: str | None) -> str | None:
    """把相机时间字符串规范化为 ``YYYY-MM-DDTHH:MM:SS``，失败返回 None。

    支持示例：
      * ``"20260101T123456"``（PTP 标准，可带 ``.0`` 十分之一秒后缀）
      * ``"2026:01:01 12:34:56"``（EXIF 风格）
      * ``"2026-01-01T12:34:56"`` / ``"2026-01-01 12:34:56"``（ISO 风格）
    """
    if not raw or not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text:
        return None
    match = _RE_PTP_COLON.match(text) or _RE_PTP_COMPACT.match(text)
    if not match:
        return None
    try:
        year, month, day, hour, minute, second = (int(g) for g in match.groups())
        dt = datetime(year, month, day, hour, minute, second)
    except ValueError:
        return None
    return dt.strftime("%Y-%m-%dT%H:%M:%S")


# ---------------------------------------------------------------------------
# 内部数据结构
# ---------------------------------------------------------------------------

@dataclass
class _TxnResult:
    """单个 PTP 命令事务的返回结果。"""

    code: int                       # PTP 响应码（0x2001 = OK）
    params: list[int]               # Response 携带的响应参数（0~5 个）
    data: bytes | None              # data-in 数据（流式写盘时为 None）
    received: int                   # data-in 阶段累计收到的数据字节数


# ---------------------------------------------------------------------------
# PTP/IP 客户端
# ---------------------------------------------------------------------------

class PtpIpClient:
    """异步 PTP/IP 客户端（单命令通道 + 单事件通道）。

    所有命令经内部 ``asyncio.Lock`` 串行执行；事件通道由独立任务持续读取。
    """

    def __init__(
        self,
        host: str,
        port: int = PTPIP_PORT,
        *,
        friendly_name: str = "KeyMission 170 Manager",
        client_guid: bytes | None = None,
        session_id: int = 1,
        connect_timeout: float = 8.0,
        io_timeout: float = 15.0,
        event_callback: Callable[[int, list[int]], Any] | None = None,
        disconnect_callback: Callable[[str], Any] | None = None,
    ) -> None:
        self.host = host
        self.port = int(port)
        self.friendly_name = friendly_name
        if client_guid is None:
            # Nikon 要求每个客户端持有持久 GUID（16 字节原始数据，非字符串形式）
            self.client_guid = uuid.uuid4().bytes
        else:
            self.client_guid = bytes(client_guid)
            if len(self.client_guid) != 16:
                raise ValueError("client_guid 必须是 16 字节")
        self.session_id = int(session_id)
        self.connect_timeout = float(connect_timeout)
        self.io_timeout = float(io_timeout)
        self.event_callback = event_callback
        self.disconnect_callback = disconnect_callback

        # 流对象（连接后有效）
        self._cmd_reader: asyncio.StreamReader | None = None
        self._cmd_writer: asyncio.StreamWriter | None = None
        self._event_reader: asyncio.StreamReader | None = None
        self._event_writer: asyncio.StreamWriter | None = None
        self._event_task: asyncio.Task[None] | None = None
        # 事件回调由独立分发任务按到达顺序调用，读取循环不再内联 await 慢回调
        self._event_dispatch_task: asyncio.Task[None] | None = None
        self._event_queue: asyncio.Queue[tuple[int, list[int]] | None] | None = None

        self._lock = asyncio.Lock()
        self._txn_id = 0
        self._connected = False
        self._connecting = False
        self._closing = False
        self._disconnect_notified = False

        # 握手后从 Init_Command_Ack 解析出的相机信息
        self._connection_number = 0
        self._camera_name = ""
        self._camera_guid = b""
        self._protocol_version = (1, 0)

    # ---- 只读属性 -------------------------------------------------------

    @property
    def is_connected(self) -> bool:
        """当前是否处于已连接（握手完成且事件通道存活）状态。"""
        return self._connected

    @property
    def connection_number(self) -> int:
        """Init_Command_Ack 返回的连接号（用于 Init_Event_Request 绑定）。"""
        return self._connection_number

    @property
    def camera_name(self) -> str:
        """Init_Command_Ack 中相机自报的 UTF-16LE 名称。"""
        return self._camera_name

    @property
    def camera_guid(self) -> bytes:
        """Init_Command_Ack 中相机返回的 16 字节 GUID。"""
        return self._camera_guid

    @property
    def protocol_version(self) -> tuple[int, int]:
        """相机协议版本 (major, minor)；Ack 未携带时默认 (1, 0)。"""
        return self._protocol_version

    # ---- 底层收发 -------------------------------------------------------

    async def _read_exact(
        self,
        reader: asyncio.StreamReader,
        n: int,
        channel: str,
        timeout: float | None = None,
        *,
        use_default_timeout: bool = True,
    ) -> bytes:
        """带超时地精确读取 n 字节；EOF/超时/网络错误分别转为对应异常。

        ``timeout`` 为具体秒数时按该值等待；为 None 时：
          * ``use_default_timeout=True``  → 使用 ``self.io_timeout``（命令通道默认）；
          * ``use_default_timeout=False`` → 无限等待（事件通道空闲期专用：
            相机没有事件时本来就不会发数据，不能把空闲误判为超时）。
        """
        if n <= 0:
            return b""
        if reader is None:
            raise PtpConnectionError(f"{channel}已关闭（无法读取数据）")
        if timeout is None and use_default_timeout:
            timeout = self.io_timeout
        try:
            if timeout is None:
                return await reader.readexactly(n)
            return await asyncio.wait_for(reader.readexactly(n), timeout=timeout)
        except asyncio.TimeoutError as exc:
            raise PtpTimeoutError(
                f"{channel}读取超时（{timeout if timeout is not None else self.io_timeout:g} 秒内未收到完整数据）"
            ) from exc
        except asyncio.IncompleteReadError as exc:
            raise PtpConnectionError(
                f"{channel}连接已关闭（期望 {n} 字节，仅收到 {len(exc.partial)} 字节）"
            ) from exc
        except (ConnectionError, OSError) as exc:
            raise PtpConnectionError(f"{channel}网络读取失败：{exc}") from exc

    async def _read_packet(
        self,
        reader: asyncio.StreamReader,
        channel: str,
        *,
        idle_wait: bool = False,
    ) -> tuple[int, bytes]:
        """读取一个完整 PTP/IP 包，返回 ``(type, body)``。

        包头（8 字节，小端）：
          偏移 0: length (u32) —— 整包长度，含这 8 字节包头；合法范围 [8, 64MiB]
          偏移 4: type   (u32) —— 包类型 1..14
        body 长度为 ``length - 8``，用 readexactly 读满，避免半包。

        ``idle_wait=True``（事件通道主循环）表示允许无限空闲等待，不施加读超时；
        一旦包头已到达，包体仍按 ``io_timeout`` 读取，防止半包把任务卡死。
        """
        header = await self._read_exact(reader, 8, channel, use_default_timeout=not idle_wait)
        # "<II" = length(u32) + type(u32)，小端
        length, ptype = struct.unpack("<II", header)
        if length < 8 or length > PTPIP_MAX_PACKET:
            raise PtpConnectionError(
                f"{channel}包长度非法：{length} 字节（允许 8..{PTPIP_MAX_PACKET}）"
            )
        if ptype not in _VALID_PACKET_TYPES:
            raise PtpConnectionError(f"{channel}包类型非法：{ptype}（length={length}）")
        body = b""
        if length > 8:
            body = await self._read_exact(reader, length - 8, channel)
        return ptype, body

    async def _write_packet(
        self, writer: asyncio.StreamWriter, ptype: int, body: bytes, channel: str
    ) -> None:
        """发送一个 PTP/IP 包：length(u32) + type(u32) + body（小端）。"""
        length = 8 + len(body)
        if length > PTPIP_MAX_PACKET:
            raise PtpConnectionError(f"{channel}待发送包过大：{length} 字节")
        # "<II" = length(u32) + type(u32)，小端
        packet = struct.pack("<II", length, ptype) + body
        try:
            writer.write(packet)
            await asyncio.wait_for(writer.drain(), timeout=self.io_timeout)
        except asyncio.TimeoutError as exc:
            raise PtpTimeoutError(f"{channel}发送超时（{self.io_timeout:g} 秒）") from exc
        except (ConnectionError, OSError) as exc:
            raise PtpConnectionError(f"{channel}网络发送失败：{exc}") from exc

    # ---- 握手 -----------------------------------------------------------

    async def _open_tcp(self, what: str) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        try:
            return await asyncio.wait_for(
                asyncio.open_connection(self.host, self.port),
                timeout=self.connect_timeout,
            )
        except asyncio.TimeoutError as exc:
            raise PtpTimeoutError(
                f"连接相机{what} {self.host}:{self.port} 超时（{self.connect_timeout:g} 秒）"
            ) from exc
        except OSError as exc:
            raise PtpConnectionError(f"无法连接相机{what} {self.host}:{self.port}：{exc}") from exc

    async def _init_command_channel(self) -> None:
        """在命令通道上完成 Init_Command_Request → Init_Command_Ack 握手。"""
        assert self._cmd_writer is not None and self._cmd_reader is not None

        # Init_Command_Request（type 1）body 布局（小端）：
        #   偏移 0 : client GUID[16]（原始 16 字节）
        #   偏移 16: FriendlyName —— UTF-16LE 编码、以 0x0000 结尾，【没有长度前缀】
        #   末尾   : protocol_version(u32) = 0x00010000（major=1, minor=0）
        name_bytes = self.friendly_name.encode("utf-16-le") + b"\x00\x00"
        body = self.client_guid + name_bytes + struct.pack("<I", PTPIP_VERSION)
        await self._write_packet(self._cmd_writer, PTPIP_INIT_COMMAND_REQUEST, body, "命令通道")

        ptype, ack = await self._read_packet(self._cmd_reader, "命令通道")
        if ptype == PTPIP_INIT_FAIL:
            reason = struct.unpack_from("<I", ack, 0)[0] if len(ack) >= 4 else 0
            raise PtpConnectionError(f"相机拒绝 PTP/IP 初始化（Init_Fail，原因码 0x{reason:08X}）")
        if ptype != PTPIP_INIT_COMMAND_ACK:
            raise PtpConnectionError(f"期望 Init_Command_Ack(2)，实际收到包类型 {ptype}")
        if len(ack) < 20:
            raise PtpConnectionError(f"Init_Command_Ack 数据过短（{len(ack)} 字节，至少 20 字节）")

        # Init_Command_Ack（type 2）body 布局（小端）：
        #   偏移 0 : connection_number(u32) —— 事件通道绑定用
        #   偏移 4 : camera GUID[16]
        #   偏移 20: FriendlyName —— UTF-16LE、NUL 结尾（个别实现可能缺终止符）
        #   其后   : protocol_version(u32)，可能缺省
        (connection_number,) = struct.unpack_from("<I", ack, 0)
        camera_guid = bytes(ack[4:20])
        camera_name, next_off = _decode_utf16z(ack, 20)

        version = (1, 0)
        if len(ack) >= next_off + 4:
            # u32 小端：高 16 位为 major，低 16 位为 minor
            (raw_version,) = struct.unpack_from("<I", ack, next_off)
            version = ((raw_version >> 16) & 0xFFFF, raw_version & 0xFFFF)
        elif next_off >= len(ack) and camera_name:
            # 畸形 Ack：名称缺 NUL 终止符时，紧跟的 version(u32，如 1.1 的 01 00 01 00) 会被
            # 当作名称尾部解码成控制字符。截断到首个控制字符，并尝试把尾部 4 字节按 version 解析。
            cut = next((i for i, ch in enumerate(camera_name) if ord(ch) < 0x20), None)
            if cut is not None:
                version_offset = 20 + cut * 2
                camera_name = camera_name[:cut]
                if len(ack) >= version_offset + 4:
                    (raw_version,) = struct.unpack_from("<I", ack, version_offset)
                    version = ((raw_version >> 16) & 0xFFFF, raw_version & 0xFFFF)

        self._connection_number = connection_number
        self._camera_guid = camera_guid
        self._camera_name = camera_name
        self._protocol_version = version
        logger.debug(
            "Init_Command_Ack：连接号=%d 相机=%r GUID=%s 版本=%s",
            connection_number, camera_name, camera_guid.hex(), version,
        )

    async def _init_event_channel(self) -> None:
        """建立事件 TCP 通道并完成 Init_Event_Request → Init_Event_Ack 握手。"""
        # 事件通道与命令通道同端口（15740），独立 TCP 连接；
        # 相机刚握手后可能短暂未就绪：连接被拒时等 0.15s 重试 1 次。
        last_exc: BaseException | None = None
        for attempt in range(2):
            try:
                self._event_reader, self._event_writer = await self._open_tcp("事件通道")
                last_exc = None
                break
            except PtpConnectionError as exc:
                last_exc = exc
                if attempt == 0 and isinstance(exc.__cause__, ConnectionRefusedError):
                    logger.debug("事件通道连接被拒，0.15 秒后重试一次")
                    await asyncio.sleep(0.15)
                    continue
                break
        if last_exc is not None:
            raise last_exc
        assert self._event_writer is not None and self._event_reader is not None

        # Init_Event_Request（type 3）body：connection_number(u32)，整包 8+4=12 字节
        await self._write_packet(
            self._event_writer,
            PTPIP_INIT_EVENT_REQUEST,
            struct.pack("<I", self._connection_number),
            "事件通道",
        )
        ptype, ack = await self._read_packet(self._event_reader, "事件通道")
        if ptype == PTPIP_INIT_FAIL:
            reason = struct.unpack_from("<I", ack, 0)[0] if len(ack) >= 4 else 0
            raise PtpConnectionError(f"相机拒绝事件通道初始化（Init_Fail，原因码 0x{reason:08X}）")
        if ptype != PTPIP_INIT_EVENT_ACK:
            raise PtpConnectionError(f"期望 Init_Event_Ack(4)，实际收到包类型 {ptype}")
        # Init_Event_Ack 无 body（整包 8 字节），无需解析

    # ---- 事件循环 -------------------------------------------------------

    def _start_event_tasks(self) -> None:
        """启动事件读取任务与回调分发任务（需在 OpenSession 之前调用）。"""
        self._event_queue = asyncio.Queue()
        self._event_task = asyncio.create_task(
            self._event_loop(), name=f"ptpip-event-{self.host}:{self.port}"
        )
        # 名称不能用 km170-/ptpip-event- 前缀：其他测试按这两个前缀统计会话期间的任务
        self._event_dispatch_task = asyncio.create_task(
            self._event_dispatch_loop(), name=f"ptpip-dispatch-{self.host}:{self.port}"
        )

    def _enqueue_event(self, event_code: int, params: list[int]) -> None:
        queue = self._event_queue
        if queue is not None:
            queue.put_nowait((event_code, list(params)))

    def _stop_event_dispatch(self) -> None:
        """通知回调分发任务排空已入队的事件后退出。"""
        queue = self._event_queue
        if queue is not None:
            queue.put_nowait(None)

    async def _event_loop(self) -> None:
        """事件通道读取任务：入队 Event、回应 PING、在异常断开时通知回调。"""
        reason = "事件通道已断开"
        try:
            while True:
                # idle_wait=True：事件通道空闲期不施加读超时（无事件时相机不会发任何数据），
                # 只在包头到达后才对包体使用 io_timeout。
                ptype, body = await self._read_packet(
                    self._event_reader, "事件通道", idle_wait=True  # type: ignore[arg-type]
                )
                if ptype == PTPIP_EVENT:
                    # Event（type 8）body 布局（小端）：
                    #   偏移 0: event_code(u16)
                    #   偏移 2: transaction_id(u32)
                    #   偏移 6: params[] —— 每个 u32，(len(body)-6)//4 个
                    if len(body) < 6:
                        logger.warning("事件包过短（%d 字节），已忽略", len(body))
                        continue
                    event_code, _txn = struct.unpack_from("<HI", body, 0)
                    n = min(5, (len(body) - 6) // 4)
                    params = list(struct.unpack_from(f"<{n}I", body, 6)) if n else []
                    # 只入队，不在此处 await 回调：慢回调不能拖延 PONG 与后续事件读取
                    self._enqueue_event(event_code, params)
                elif ptype == PTPIP_PING:
                    # 收到 PING(13) 自动回 PONG(14)；两者都是空包，整包 8 字节
                    writer = self._event_writer
                    if writer is not None:
                        writer.write(struct.pack("<II", 8, PTPIP_PONG))
                        await asyncio.wait_for(writer.drain(), timeout=self.io_timeout)
                elif ptype == PTPIP_PONG:
                    logger.debug("事件通道收到 PONG")
                elif ptype == PTPIP_CANCEL_TRANSACTION:
                    logger.info("事件通道收到 Cancel Transaction 包，已忽略")
                else:
                    logger.debug("事件通道收到未处理的包类型 %d（%d 字节），已忽略", ptype, len(body))
        except asyncio.CancelledError:
            # 主动 close() 取消任务：静默退出，不触发 disconnect_callback
            raise
        except PtpTimeoutError as exc:
            reason = f"事件通道读取超时：{exc}"
        except PtpConnectionError as exc:
            reason = str(exc)
        except Exception as exc:  # 防御：任何意外异常都不应让任务静默消失
            logger.exception("事件通道读取任务异常")
            reason = f"事件通道异常：{exc!r}"

        if self._closing:
            # 主动关闭引起的 EOF：不通知
            self._stop_event_dispatch()
            return
        self._connected = False
        await self._notify_disconnect(reason)
        self._stop_event_dispatch()

    async def _event_dispatch_loop(self) -> None:
        """按到达顺序串行调用 event_callback（支持同步/async），异常在 _dispatch_event 内消化。"""
        queue = self._event_queue
        if queue is None:
            return
        while True:
            item = await queue.get()
            if item is None:
                return
            event_code, params = item
            await self._dispatch_event(event_code, params)

    async def _dispatch_event(self, event_code: int, params: list[int]) -> None:
        """调用 event_callback（支持同步或 async）；异常只记日志、不终止读取。"""
        logger.debug("收到 PTP 事件 0x%04X，params=%s", event_code, [f"0x{p:08X}" for p in params])
        callback = self.event_callback
        if callback is None:
            return
        try:
            result = callback(event_code, params)
            if inspect.isawaitable(result):
                await result
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("event_callback 执行异常（事件 0x%04X，已忽略）", event_code)

    async def _notify_disconnect(self, reason: str) -> None:
        """事件通道意外断开时调用一次 disconnect_callback(reason)。"""
        if self._disconnect_notified:
            return
        self._disconnect_notified = True
        logger.warning("PTP/IP 连接意外断开：%s", reason)
        callback = self.disconnect_callback
        if callback is None:
            return
        try:
            result = callback(reason)
            if inspect.isawaitable(result):
                await result
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("disconnect_callback 执行异常")

    # ---- 连接 / 关闭 ----------------------------------------------------

    async def _teardown(self) -> None:
        """取消事件任务并静默关闭各条 TCP 连接（不触发任何回调）。"""
        tasks = [t for t in (self._event_task, self._event_dispatch_task) if t is not None]
        self._event_task = None
        self._event_dispatch_task = None
        self._event_queue = None
        for task in tasks:
            if not task.done():
                task.cancel()
        for task in tasks:
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await task
        for attr in ("_cmd_writer", "_event_writer"):
            writer = getattr(self, attr)
            setattr(self, attr, None)
            if writer is not None:
                with contextlib.suppress(Exception):
                    writer.close()
        self._cmd_reader = None
        self._event_reader = None

    async def _invalidate_connection(self, reason: str) -> None:
        """命令通道致命错误后的收尾：停止事件任务、关闭两条 TCP，并通知一次断线。"""
        self._connected = False
        with contextlib.suppress(Exception):
            await self._teardown()
        if not self._closing:
            # 主动 close() 引发的失败不触发 disconnect_callback（与事件通道取消路径一致）
            await self._notify_disconnect(reason)

    async def connect(self) -> None:
        """建立双通道握手并打开会话（OpenSession）。

        步骤：
          1. 连接命令通道并发送 Init_Command_Request，解析 Init_Command_Ack；
          2. 连接事件通道并发送 Init_Event_Request（携带 connection_number）；
          3. 启动事件读取任务（先于 OpenSession，避免漏掉会话事件）；
          4. 发送 OpenSession(0x1002, session_id)。
        任一步失败都会清理已建立的资源并抛出 PtpConnectionError / PtpTimeoutError。
        """
        # 若之前残留连接，先静默清理（幂等）
        if (
            self._cmd_writer is not None
            or self._event_task is not None
            or self._event_dispatch_task is not None
        ):
            self._closing = True
            await self._teardown()

        self._closing = False
        self._disconnect_notified = False
        self._connected = False
        self._connecting = True
        self._txn_id = 0
        try:
            self._cmd_reader, self._cmd_writer = await self._open_tcp("命令通道")
            await self._init_command_channel()
            await self._init_event_channel()
            # 事件读取任务必须在 OpenSession 之前运行
            self._start_event_tasks()
            # OpenSession：opcode 0x1002，param1 = session_id，data_phase = 1（无数据）。
            # 按 ISO 15740 / libgphoto2：OpenSession 的 transaction_id 必须为 0，后续命令从 1 递增。
            try:
                await self._transact(PTP_OC_OPEN_SESSION, [self.session_id], data_phase=PTP_DP_NO_DATA_OR_DATA_IN)
            except PtpError as exc:
                if exc.code != PTP_RC_SESSION_ALREADY_OPENED:
                    raise
                # 相机仍保留着上次会话（如 Wi-Fi 抖动后 TCP 已断但会话未释放）：
                # best-effort 发送 CloseSession 清理残留会话，再重试一次 OpenSession。
                logger.info("OpenSession 返回 SessionAlreadyOpened(0x201E)，尝试 CloseSession 后重试")
                resync_needed = False
                try:
                    await asyncio.wait_for(
                        self._transact(PTP_OC_CLOSE_SESSION, (), data_phase=PTP_DP_NO_DATA_OR_DATA_IN),
                        timeout=CLOSE_SESSION_TIMEOUT,
                    )
                except asyncio.CancelledError:
                    raise
                except asyncio.TimeoutError as exc:
                    logger.debug("清理残留会话的 CloseSession 超时（忽略）：%r", exc)
                    resync_needed = True
                except PtpConnectionError as exc:
                    logger.debug("清理残留会话的 CloseSession 连接异常（忽略）：%r", exc)
                    resync_needed = True
                except Exception as exc:
                    # 相机明确返回错误码：命令流仍然同步，直接重试即可
                    logger.debug("清理残留会话的 CloseSession 失败（忽略）：%r", exc)
                if resync_needed:
                    # CloseSession 超时/被取消时会发出 Cancel Transaction(11)，相机随后回的
                    # Command Response(7) ack 仍带旧 transaction_id；若复用同一命令通道，重试的
                    # OpenSession(0) 会读到旧响应而报 tid 不匹配。这里直接重建两条 TCP 通道再重试。
                    logger.info(
                        "CloseSession 未正常完成，重建命令/事件通道后重试 OpenSession"
                    )
                    with contextlib.suppress(Exception, asyncio.CancelledError):
                        await self._teardown()
                    if self._closing:
                        raise PtpConnectionError("连接已关闭")
                    self._cmd_reader, self._cmd_writer = await self._open_tcp("命令通道")
                    await self._init_command_channel()
                    await self._init_event_channel()
                    self._start_event_tasks()
                # 新会话的 OpenSession 仍使用 transaction_id=0
                self._txn_id = 0
                await self._transact(PTP_OC_OPEN_SESSION, [self.session_id], data_phase=PTP_DP_NO_DATA_OR_DATA_IN)
            # 握手期间事件通道可能已断开并触发过 disconnect_callback；此时不能对外声称连接成功
            if self._closing or self._disconnect_notified or self._event_task is None or self._event_task.done():
                raise PtpConnectionError("事件通道在握手期间已断开")
        except BaseException:
            self._connected = False
            self._connecting = False
            self._closing = True
            with contextlib.suppress(Exception):
                await self._teardown()
            raise
        self._connecting = False
        self._connected = True
        logger.info(
            "PTP/IP 连接成功：%s:%d 相机=%r 连接号=%d 版本=%s",
            self.host, self.port, self._camera_name, self._connection_number, self._protocol_version,
        )

    async def close(self) -> None:
        """主动关闭连接（幂等、可被取消）。

        先 best-effort 发送 CloseSession(0x1003) 释放相机会话，避免相机保留残留会话导致
        下次连接收到 SessionAlreadyOpened；随后取消事件读取任务并关闭两条 TCP 连接。
        主动关闭不会触发 disconnect_callback。
        """
        was_connecting = self._connecting
        self._closing = True
        self._connecting = False
        # 事件通道先断或事务被取消后 _connected 已为 False，但只要命令通道仍在，
        # 仍 best-effort 发送 CloseSession 释放相机会话，避免残留会话留给下次 0x201E 恢复。
        if (
            not was_connecting
            and self._cmd_writer is not None
            and self._cmd_reader is not None
        ):
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await asyncio.wait_for(
                    self._transact(
                        PTP_OC_CLOSE_SESSION, (),
                        data_phase=PTP_DP_NO_DATA_OR_DATA_IN,
                        allow_disconnected=True,
                    ),
                    timeout=CLOSE_SESSION_TIMEOUT,
                )
        self._connected = False
        tasks = [t for t in (self._event_task, self._event_dispatch_task) if t is not None]
        self._event_task = None
        self._event_dispatch_task = None
        self._event_queue = None
        for t in tasks:
            if not t.done():
                t.cancel()
        try:
            for t in tasks:
                with contextlib.suppress(Exception, asyncio.CancelledError):
                    await t
        finally:
            for attr in ("_cmd_writer", "_event_writer"):
                writer = getattr(self, attr)
                setattr(self, attr, None)
                if writer is not None:
                    with contextlib.suppress(Exception):
                        writer.close()
            self._cmd_reader = None
            self._event_reader = None
        logger.debug("PTP/IP 连接已关闭（%s:%d）", self.host, self.port)

    # ---- 命令事务 -------------------------------------------------------

    def _next_txn_id(self) -> int:
        """返回当前 transaction_id 后递增（OpenSession 用 0，后续命令从 1 开始）。"""
        tid = self._txn_id
        self._txn_id = (self._txn_id + 1) & 0xFFFFFFFF
        return tid

    async def _call_progress(
        self,
        callback: Callable[[int, int | None], Any] | None,
        written: int,
        total: int | None,
    ) -> None:
        if callback is None:
            return
        result = callback(written, total)
        if inspect.isawaitable(result):
            await result

    async def _transact(
        self,
        opcode: int,
        params: Iterable[int] = (),
        *,
        data_phase: int = PTP_DP_NO_DATA_OR_DATA_IN,
        sink: Callable[[Any], Any] | None = None,
        progress: Callable[[int, int | None], Any] | None = None,
        allow_disconnected: bool = False,
    ) -> _TxnResult:
        """执行一次完整的 PTP 命令事务（持锁串行）。

        发送 Command(6) 后按 data-in 流程读取：
            Start Data(9) → Data(10)* → End Data(12)（带最后一块 payload）→ Response(7)
        容错：允许没有 Start 直接来 10/12；允许 Start 总长为未知 (0xFFFFFFFFFFFFFFFF)；
        最终以 Response 的响应码为准；若 Start 声明了已知总长则校验累计字节数。

        ``sink`` 不为 None 时，每块 payload 直接交给 sink 写盘（不缓存在内存），
        返回值中的 ``data`` 为 None；否则在内存中拼接后通过 ``data`` 返回。
        ``allow_disconnected=True`` 仅供 close() 在 _connected 已置 False 时仍尝试 CloseSession。
        """
        if self._cmd_writer is None or self._cmd_reader is None:
            # 致命错误收尾会关闭并清空命令通道：已通知过断线时仍报“已失效”，
            # 与处理致命错误前（仅置 _connected=False）对外错误文案保持一致
            if self._disconnect_notified:
                raise PtpConnectionError("与相机的连接已失效，请重新连接")
            raise PtpConnectionError("尚未连接相机（命令通道不可用）")
        if not self._connected and not self._connecting and not allow_disconnected:
            raise PtpConnectionError("与相机的连接已失效，请重新连接")

        async with self._lock:
            # 进入事务后固定使用局部 reader/writer 引用：即使并发调用 close()/teardown 把
            # self._cmd_reader/_cmd_writer 置空，本事务也只会读到 EOF（→ PtpConnectionError），
            # 不会出现对 None 调 readexactly 的 AttributeError。
            writer = self._cmd_writer
            reader = self._cmd_reader
            if writer is None or reader is None:
                raise PtpConnectionError("与相机的连接已关闭（命令通道不可用）")
            # 进入事务时是否处于已连接状态：决定致命错误是否要停掉事件任务并通知断线；
            # 握手阶段（_connecting）的失败由 connect() 自行清理，不触发 disconnect_callback。
            was_connected = self._connected
            tid = self._next_txn_id()
            param_list = [int(p) & 0xFFFFFFFF for p in params]
            if len(param_list) > 5:
                raise ValueError("PTP 命令最多携带 5 个参数")
            param_list += [0] * (5 - len(param_list))

            # Command Request（type 6）固定 38 字节：
            #   偏移 0 : length(u32) = 38
            #   偏移 4 : type(u32)   = 6
            #   偏移 8 : data_phase(u32) —— 1=数据从相机来(或无数据)，2=数据发往相机
            #   偏移 12: opcode(u16)
            #   偏移 14: transaction_id(u32)
            #   偏移 18: param1..param5（5 × u32，未用的补 0）→ 偏移 18..37
            # struct "<IHI5I" = data_phase(4) + opcode(2) + tid(4) + 5*param(20) = 30 字节 body，
            # 加上 8 字节包头恰为 38 字节。
            cmd_body = struct.pack(
                "<IHI5I",
                data_phase & 0xFFFFFFFF,
                opcode & 0xFFFF,
                tid,
                param_list[0], param_list[1], param_list[2], param_list[3], param_list[4],
            )
            try:
                await self._write_packet(writer, PTPIP_CMD_REQUEST, cmd_body, "命令通道")

                start_known = False          # Start Data 是否声明了已知总长
                start_total: int | None = None
                received = 0
                chunks: list[bytes] | None = None if sink is not None else []
                # 防御恶意/异常相机：流式下载受单文件上限约束，非流式事务受内存累积上限约束
                data_limit = PTPIP_MAX_OBJECT_BYTES if sink is not None else PTPIP_MAX_MEMORY_DATA
                progress_failed = False      # progress 回调抛错只提示一次，不中断传输
                resp_code = 0
                resp_params: list[int] = []

                while True:
                    ptype, pbody = await self._read_packet(reader, "命令通道")

                    if ptype == PTPIP_START_DATA_PACKET:
                        # Start Data（type 9）body 布局（小端）：
                        #   偏移 0: transaction_id(u32)
                        #   偏移 4: total_data_length(u64) —— 未知时为 0xFFFFFFFFFFFFFFFF
                        # 兼容旧实现：只有 4 字节长度（按 u32 读、高位补 0）。
                        if len(pbody) < 4:
                            raise PtpConnectionError(f"Start Data 包过短（{len(pbody)} 字节）")
                        (d_tid,) = struct.unpack_from("<I", pbody, 0)
                        if d_tid != tid:
                            logger.warning(
                                "忽略 transaction_id 不匹配的 Start Data 包（期望 0x%08X，收到 0x%08X）",
                                tid, d_tid,
                            )
                            continue
                        if len(pbody) >= 12:
                            (total,) = struct.unpack_from("<Q", pbody, 4)
                        elif len(pbody) >= 8:
                            (total,) = struct.unpack_from("<I", pbody, 4)  # 旧实现：u32 + 高位补 0
                            if total == 0xFFFFFFFF:
                                total = 0xFFFFFFFFFFFFFFFF  # 旧式 u32 用全 1 表示未知总长
                        else:
                            total = 0xFFFFFFFFFFFFFFFF
                        start_known = total != 0xFFFFFFFFFFFFFFFF
                        start_total = total if start_known else None
                        if start_known and total > data_limit:
                            raise PtpConnectionError(
                                f"相机声明的数据长度 {total} 字节超过允许上限 {data_limit} 字节"
                                f"（opcode=0x{opcode:04X}）"
                            )
                        continue

                    if ptype in (PTPIP_DATA_PACKET, PTPIP_END_DATA_PACKET):
                        # Data（type 10）/ End Data（type 12）body 布局（小端）：
                        #   偏移 0: transaction_id(u32)
                        #   偏移 4: payload（任意字节；End Data 携带最后一块，可能为空）
                        if len(pbody) < 4:
                            raise PtpConnectionError(f"数据包过短（{len(pbody)} 字节）")
                        (d_tid,) = struct.unpack_from("<I", pbody, 0)
                        if d_tid != tid:
                            logger.warning(
                                "忽略 transaction_id 不匹配的数据包（期望 0x%08X，收到 0x%08X）",
                                tid, d_tid,
                            )
                            continue
                        if len(pbody) > 4:
                            payload = memoryview(pbody)[4:]
                            received += len(payload)
                            if received > data_limit:
                                # 超过上限说明相机行为异常：立即中止并标记未连接（残余数据流已失步）
                                raise PtpConnectionError(
                                    f"相机发送的数据超过允许上限 {data_limit} 字节"
                                    f"（opcode=0x{opcode:04X}），传输已中止"
                                )
                            if sink is not None:
                                # 流式写盘：逐块交出，不整文件缓存
                                try:
                                    sink(payload)
                                except asyncio.CancelledError:
                                    raise
                                except Exception as exc:
                                    # 本地写盘失败时相机仍会继续发完本事务的数据，
                                    # 命令流已失步 → 按连接层错误处理（调用方应断开重连）
                                    self._connected = False
                                    raise PtpConnectionError(f"写入本地文件失败，传输中断：{exc}") from exc
                            else:
                                assert chunks is not None
                                chunks.append(bytes(payload))
                            # progress 仅为进度通知：回调异常只提示一次，不影响下载本身
                            try:
                                await self._call_progress(progress, received, start_total)
                            except asyncio.CancelledError:
                                raise
                            except Exception as exc:
                                if not progress_failed:
                                    progress_failed = True
                                    logger.warning("progress_callback 执行异常（已忽略，不影响下载）：%r", exc)
                        continue

                    if ptype == PTPIP_CMD_RESPONSE:
                        # Command Response（type 7）body 布局（小端）：
                        #   偏移 0: response_code(u16)
                        #   偏移 2: transaction_id(u32)
                        #   偏移 6: response params（n × u32，按包长兼容 0~5 个）
                        if len(pbody) < 6:
                            raise PtpConnectionError(f"Command Response 包过短（{len(pbody)} 字节）")
                        resp_code, r_tid = struct.unpack_from("<HI", pbody, 0)
                        if r_tid != tid:
                            raise PtpConnectionError(
                                f"Command Response 的 transaction_id 不匹配"
                                f"（期望 0x{tid:08X}，收到 0x{r_tid:08X}）"
                            )
                        n = min(5, (len(pbody) - 6) // 4)
                        if n:
                            resp_params = list(struct.unpack_from(f"<{n}I", pbody, 6))
                        break

                    if ptype == PTPIP_PING:
                        # PING/PONG 通常只走事件通道；命令通道收到 PING 也回 PONG，避免对端误判保活失效
                        await self._write_packet(writer, PTPIP_PONG, b"", "命令通道")
                        continue

                    if ptype == PTPIP_PONG:
                        logger.debug("命令通道收到 PONG，已忽略")
                        continue

                    if ptype == PTPIP_EVENT:
                        # 个别相机把 Event 混发到命令通道：忽略，事件应由事件通道送达
                        logger.debug("命令通道收到 Event 包（%d 字节），已忽略", len(pbody))
                        continue

                    if ptype == PTPIP_CANCEL_TRANSACTION:
                        raise PtpConnectionError(
                            f"相机取消了当前事务（Cancel Transaction，opcode=0x{opcode:04X}）"
                        )

                    logger.warning("命令通道收到意外包类型 %d（%d 字节），已忽略", ptype, len(pbody))
            except asyncio.CancelledError:
                # 命令已发出后被取消：相机可能仍在发送本事务的残余包，命令流已失步。
                # 标记为未连接（调用方应 close/重连），并 best-effort 发 Cancel Transaction 让相机停发。
                self._connected = False
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(
                        self._write_packet(
                            writer, PTPIP_CANCEL_TRANSACTION, struct.pack("<I", tid), "命令通道"
                        ),
                        timeout=0.5,
                    )
                raise
            except PtpError:
                raise
            except PtpConnectionError as exc:
                # 帧错误/超时/EOF/写盘失败等：命令流已不可信，标记未连接；
                # 已建立的连接还要停掉事件任务、关闭两条 TCP 并通知一次断线（F10）
                self._connected = False
                if was_connected:
                    await self._invalidate_connection(f"命令通道错误：{exc}")
                raise

            if resp_code != PTP_RC_OK:
                raise PtpError(resp_code)

            if start_known and received != start_total:
                self._connected = False
                exc = PtpConnectionError(
                    f"数据长度不一致：相机声明 {start_total} 字节，实际收到 {received} 字节"
                    f"（opcode=0x{opcode:04X}）"
                )
                if was_connected:
                    await self._invalidate_connection(f"命令通道错误：{exc}")
                raise exc

            if sink is not None:
                return _TxnResult(code=resp_code, params=resp_params, data=None, received=received)
            data = b"".join(chunks) if chunks else b""
            return _TxnResult(code=resp_code, params=resp_params, data=data, received=len(data))

    # ---- 公开 PTP 命令 --------------------------------------------------

    async def get_device_info(self) -> bytes:
        """GetDeviceInfo (0x1001)，data-in。返回设备信息数据集原始字节（心跳保活用）。"""
        result = await self._transact(PTP_OC_GET_DEVICE_INFO, (), data_phase=PTP_DP_NO_DATA_OR_DATA_IN)
        return result.data or b""

    async def get_storage_ids(self) -> list[int]:
        """GetStorageIDs (0x1004)，data-in。返回存储卡 ID 列表。"""
        result = await self._transact(PTP_OC_GET_STORAGE_IDS, (), data_phase=PTP_DP_NO_DATA_OR_DATA_IN)
        data = result.data or b""
        if len(data) < 4:
            raise PtpConnectionError(f"GetStorageIDs 返回数据过短（{len(data)} 字节）")
        # 数据布局（小端）：count(u32) + storage_ids(u32 × count)
        (count,) = struct.unpack_from("<I", data, 0)
        available = (len(data) - 4) // 4
        if count > available:
            logger.warning("GetStorageIDs 声明 %d 个 ID，但数据仅够 %d 个，按可用数量解析", count, available)
            count = available
        if count == 0:
            return []
        return list(struct.unpack_from(f"<{count}I", data, 4))

    async def get_object_handles(
        self, storage_id: int, format_code: int = 0, parent_handle: int = 0
    ) -> list[int]:
        """GetObjectHandles (0x1007)，data-in。

        params = [storage_id, format_code(0=全部格式), parent_handle(0=根目录/全部)]。
        返回 count(u32) + handles(u32 × count)。
        """
        result = await self._transact(
            PTP_OC_GET_OBJECT_HANDLES,
            (storage_id, format_code, parent_handle),
            data_phase=PTP_DP_NO_DATA_OR_DATA_IN,
        )
        data = result.data or b""
        if len(data) < 4:
            raise PtpConnectionError(f"GetObjectHandles 返回数据过短（{len(data)} 字节）")
        # 数据布局（小端）：count(u32) + handles(u32 × count)
        (count,) = struct.unpack_from("<I", data, 0)
        available = (len(data) - 4) // 4
        if count > available:
            logger.warning("GetObjectHandles 声明 %d 个句柄，但数据仅够 %d 个，按可用数量解析", count, available)
            count = available
        if count == 0:
            return []
        return list(struct.unpack_from(f"<{count}I", data, 4))

    async def get_object_info(self, handle: int) -> ObjectInfo:
        """GetObjectInfo (0x1008)，data-in。返回解析后的 ObjectInfo。"""
        result = await self._transact(
            PTP_OC_GET_OBJECT_INFO, (handle,), data_phase=PTP_DP_NO_DATA_OR_DATA_IN
        )
        return unpack_object_info(result.data or b"")

    async def get_object_bytes(self, handle: int) -> bytes:
        """GetObject (0x1009)，data-in，便捷方法：把整个对象读入内存（测试/小对象用）。"""
        result = await self._transact(
            PTP_OC_GET_OBJECT, (handle,), data_phase=PTP_DP_NO_DATA_OR_DATA_IN
        )
        return result.data or b""

    async def get_object_to_file(
        self,
        handle: int,
        dest_path: str | Path,
        progress_callback: Callable[[int, int | None], Any] | None = None,
    ) -> int:
        """GetObject (0x1009)，data-in，逐块流式写入 ``dest_path``，返回写入字节数。

        * 每收到一个 Data/End Data 包的 payload 立即写盘，不会把整文件缓存在内存。
        * ``progress_callback(bytes_written, total_or_None)`` 每块调用一次，支持同步或 async。
        * 失败时本函数只负责关闭文件，不删除已写入的部分文件（由调用方清理 .part）。
        """
        path = Path(dest_path)
        if path.parent and not path.parent.exists():
            path.parent.mkdir(parents=True, exist_ok=True)

        with open(path, "wb") as fh:
            def _sink(chunk: Any) -> None:
                fh.write(chunk)

            result = await self._transact(
                PTP_OC_GET_OBJECT,
                (handle,),
                data_phase=PTP_DP_NO_DATA_OR_DATA_IN,
                sink=_sink,
                progress=progress_callback,
            )
        return result.received


__all__ = [
    "PTPIP_PORT",
    "PTP_RC_OK",
    "PTPIP_MAX_PACKET",
    "PtpIpError",
    "PtpConnectionError",
    "PtpTimeoutError",
    "PtpDataError",
    "PtpError",
    "ObjectInfo",
    "PTP_RC_NAMES",
    "IMAGE_FORMAT_CODES",
    "IMAGE_EXTENSIONS",
    "NON_IMAGE_EXTENSIONS",
    "PTPIP_MAX_MEMORY_DATA",
    "PTPIP_MAX_OBJECT_BYTES",
    "PTP_EC_OBJECT_ADDED",
    "is_image_info",
    "normalize_ptp_time",
    "unpack_object_info",
    "PtpIpClient",
]
