import struct
from dataclasses import dataclass
from typing import Awaitable, Callable

from app.logging_config import get_logger

logger = get_logger(__name__)


@dataclass
class Header:
    request_api_key: int
    request_api_version: int
    correlation_id: int
    client_id: str


@dataclass
class ResponseHeader:
    correlation_id: int


@dataclass
class Body:
    data: bytes


class KafkaRequest:
    def __init__(self, header: Header, body: Body) -> None:
        self.header = header
        self.body = body
        logger.debug(self)

    def __repr__(self) -> str:
        return f"KafkaRequest({self.header}, {self.body!r})"

    @classmethod
    async def from_stream(cls, reader: Callable[[int], Awaitable[bytes]]) -> "KafkaRequest":
        logger.debug("Hello, I am parsing")
        message_size_bytes = await reader(4)
        logger.debug(f"I've received {message_size_bytes!r}")
        message_size = struct.unpack(">I", message_size_bytes)[0]
        logger.debug(f"I've read {message_size!r}")
        message = await reader(message_size)
        logger.debug(f"I've received {message!r}")
        result: tuple[int, int, int, int] = struct.unpack(">HHIH", message[:10])
        request_api_key, request_api_version, correlation_id, client_id_length = result
        logger.debug(f"request_api_key = {request_api_key!r}")
        logger.debug(f"request_api_version = {request_api_version!r}")
        logger.debug(f"correlation_id = {correlation_id!r}")
        logger.debug(f"client_id_length = {client_id_length!r}")
        client_id = message[10 : 10 + client_id_length].decode()
        logger.debug(f"client_id = {client_id!r}")
        tag_buffer = int(message[10 + client_id_length])
        logger.debug(f"tag_buffer = {tag_buffer!r}")
        header = Header(
            request_api_key=request_api_key,
            request_api_version=request_api_version,
            correlation_id=correlation_id,
            client_id=client_id,
        )
        body = message[10 + client_id_length + 1 :]
        logger.debug(f"body = {body!r}")
        return KafkaRequest(header=header, body=Body(body))


class KafkaResponse:
    def __init__(self, header: ResponseHeader) -> None:
        self.header = header

    def to_bytes(self) -> bytes:
        result = struct.pack(">I", self.header.correlation_id)
        length_result = struct.pack(">I", len(result))
        return length_result + result
