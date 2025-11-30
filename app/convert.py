import struct

from app.logging_config import get_logger

logger = get_logger(__name__)

MAX_VARINT_BYTES = 10


def bytes_to_int(data: bytes) -> int:
    size = len(data)
    if size == 1:
        symbol = "b"
    elif size == 2:
        symbol = "h"
    elif size == 4:
        symbol = "i"
    elif size == 8:
        symbol = "q"
    else:
        logger.error(f"bytes_to_int: data = {data!r} size = {size}")  # noqa: WPS226
        raise NotImplementedError
    return int(struct.unpack(f">{symbol}", data)[0])


def int_to_bytes(data: int, size: int) -> bytes:
    if size == 1:
        symbol = "b"
    elif size == 2:
        symbol = "h"
    elif size == 4:
        symbol = "i"
    elif size == 8:
        symbol = "q"
    else:
        logger.error(f"int_to_bytes: data = {data!r} size = {size}")
        raise NotImplementedError
    return struct.pack(f">{symbol}", data)


def int_to_unsigned_varint(value: int) -> bytes:
    if value < 0:
        raise ValueError("Value must be non-negative for unsigned varint encoding")

    result = bytearray()

    while True:
        # Take the lowest 7 bits
        byte = value & 0x7F
        value >>= 7

        # If there are more bytes to write, set the continuation bit (0x80)
        if value != 0:
            byte |= 0x80

        result.append(byte)

        # Stop when all significant bits have been written
        if value == 0:
            break

    if len(result) >= MAX_VARINT_BYTES:
        raise ValueError(f"Varint exceeds maximum length of {MAX_VARINT_BYTES} bytes")

    return bytes(result)


def str_to_bytes(data: str) -> bytes:
    return data.encode("utf-8")


def read_next_int(data: bytes, size: int) -> tuple[bytes, int]:
    if len(data) < size:
        logger.error(f"read_next_int: data = {data!r} size = {size}")
        raise NotImplementedError
    # print(f"read_next_int: {data[:size]}")
    result = bytes_to_int(data[:size])
    return data[size:], result


def read_next_str(data: bytes, size: int) -> tuple[bytes, str]:
    if len(data) < size:
        logger.error(f"read_next_str: data = {data!r} len(data) = {len(data)} size = {size}")
        raise NotImplementedError
    result = data[:size].decode("utf-8")
    return data[size:], result


def read_next_bytes(data: bytes, size: int) -> tuple[bytes, bytes]:
    if len(data) < size:
        logger.error(f"read_next_bytes: data = {data!r} len(data) = {len(data)} size = {size}")
        raise NotImplementedError
    return data[size:], data[:size]


def skip_next(data: bytes, size: int) -> bytes:
    if len(data) < size:
        logger.error(f"skip_next: data = {data!r} len(data) = {len(data)} size = {size}")
        raise NotImplementedError
    # print(f"skipped {data[:size]!r} bytes {size}")
    return data[size:]


def zigzag_decode(n: int) -> int:
    return (n >> 1) ^ (-(n & 1))


def read_next_unsigned_varint(data: bytes) -> tuple[bytes, int]:
    result = 0
    shift = 0
    bytes_read = 0

    while True:
        if bytes_read >= len(data):
            logger.error(f"read_next_varint: data = {data!r} len(data) = {len(data)}")
            raise NotImplementedError

        byte = data[bytes_read]
        bytes_read += 1
        if bytes_read >= MAX_VARINT_BYTES:
            raise ValueError(f"Varint exceeds maximum length of {MAX_VARINT_BYTES} bytes")

        result |= (byte & 0x7F) << shift

        if (byte & 0x80) == 0:
            break

        shift += 7

    return data[bytes_read:], result


def read_next_signed_varint(data: bytes) -> tuple[bytes, int]:
    remainder, result = read_next_unsigned_varint(data)
    return remainder, zigzag_decode(result)


def skip_next_varint(data: bytes) -> bytes:
    result = 0
    shift = 0
    bytes_read = 0

    while True:
        if bytes_read >= len(data):
            logger.error(f"read_next_varint: data = {data!r} len(data) = {len(data)}")
            raise NotImplementedError

        byte = data[bytes_read]
        bytes_read += 1
        if bytes_read >= MAX_VARINT_BYTES:
            raise ValueError(f"Varint exceeds maximum length of {MAX_VARINT_BYTES} bytes")

        result |= (byte & 0x7F) << shift

        if (byte & 0x80) == 0:
            break

        shift += 7

    return data[bytes_read:]
