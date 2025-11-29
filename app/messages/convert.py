import struct

from app.logging_config import get_logger

logger = get_logger(__name__)


def bytes_to_int(data: bytes) -> int:
    size = len(data)
    if size == 1:
        symbol = "B"
    elif size == 2:
        symbol = "H"
    elif size == 4:
        symbol = "I"
    else:
        logger.error(f"bytes_to_int: data = {data!r} size = {size}")  # noqa: WPS226
        raise NotImplementedError
    return int(struct.unpack(f">{symbol}", data)[0])


def int_to_bytes(data: int, size: int) -> bytes:
    if size == 1:
        symbol = "B"
    elif size == 2:
        symbol = "H"
    elif size == 4:
        symbol = "I"
    else:
        logger.error(f"int_to_bytes: data = {data!r} size = {size}")
        raise NotImplementedError
    return struct.pack(f">{symbol}", data)


def str_to_bytes(data: str) -> bytes:
    return data.encode("utf-8")


def read_next_int(data: bytes, size: int) -> tuple[bytes, int]:
    if len(data) < size:
        logger.error(f"read_next_int: data = {data!r} size = {size}")
        raise NotImplementedError
    result = bytes_to_int(data[:size])
    return data[size:], result


def read_next_str(data: bytes, size: int) -> tuple[bytes, str]:
    if len(data) < size:
        logger.error(f"read_next_str: data = {data!r} size = {size}")
        raise NotImplementedError
    result = data[:size].decode("utf-8")
    return data[size:], result
