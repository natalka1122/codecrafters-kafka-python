from typing import Awaitable, Callable

from app.const import ApiKey
from app.convert import bytes_to_int, read_next_int, read_next_str
from app.logging_config import get_logger
from app.messages.request.body import (
    ApiVersionsRequestBodyV4,
    DescribeTopicPartitionRequestBodyV0,
    FetchRequestBodyV16,
    ProduceRequestBodyV11,
)
from app.messages.request.header import RequestHeaderV2

logger = get_logger(__name__)


class KafkaRequest:
    def __init__(self, header: RequestHeaderV2, body_bytes: bytes) -> None:
        self.header = header
        self.body_bytes = body_bytes
        self.name = self.__class__.__name__

    def __repr__(self) -> str:
        body = getattr(self, "body", None)
        if body is not None:
            return f"{self.name}({self.header}, {body})"
        return f"{self.name}({self.header}, {self.body_bytes!r})"

    @classmethod
    async def from_stream(cls, reader: Callable[[int], Awaitable[bytes]]) -> "KafkaRequest":
        logger.debug("Hello, I am parsing")
        message_size_bytes = await reader(4)
        logger.debug(f"I've received {message_size_bytes!r}")
        message_size = bytes_to_int(message_size_bytes)
        logger.debug(f"I've read {message_size!r}")
        message = await reader(message_size)
        logger.debug(f"I've received {message!r}")
        message, request_api_key = read_next_int(message, 2)
        message, request_api_version = read_next_int(message, 2)
        message, correlation_id = read_next_int(message, 4)
        message, client_id_length = read_next_int(message, 2)
        logger.debug(f"request_api_key = {request_api_key!r}")
        logger.debug(f"request_api_version = {request_api_version!r}")
        logger.debug(f"correlation_id = {correlation_id!r}")
        logger.debug(f"client_id_length = {client_id_length!r}")
        message, client_id = read_next_str(message, client_id_length)
        logger.debug(f"client_id = {client_id!r}")
        message, tag_buffer = read_next_int(message, 1)
        if tag_buffer != 0:
            logger.error(f"KafkaRequest.from_stream: tag_buffer = {tag_buffer!r}")
            raise NotImplementedError
        header = RequestHeaderV2(
            request_api_key=request_api_key,
            request_api_version=request_api_version,
            correlation_id=correlation_id,
            client_id=client_id,
        )
        logger.debug(f"body_bytes = {message!r}")
        if request_api_key == ApiKey.API_VERSIONS:
            if header.request_api_version == 4:
                return ApiVersionsRequestV4(header=header, body_bytes=message)
        if request_api_key == ApiKey.DESCRIBE_TOPIC_PARTITIONS:
            if header.request_api_version == 0:
                return DescribeTopicPartitionRequestV0(header=header, body_bytes=message)
        if request_api_key == ApiKey.FETCH:
            if header.request_api_version == 16:
                return FetchRequestV16(header=header, body_bytes=message)
        if request_api_key == ApiKey.PRODUCE:
            if header.request_api_version == 11:
                return ProduceRequestV11(header=header, body_bytes=message)
        return KafkaRequest(header=header, body_bytes=message)


class ApiVersionsRequestV4(KafkaRequest):
    def __init__(self, header: RequestHeaderV2, body_bytes: bytes) -> None:
        super().__init__(header, body_bytes)
        if header.request_api_version != 4:
            raise NotImplementedError
        self.body = ApiVersionsRequestBodyV4.from_bytes(body_bytes)


class DescribeTopicPartitionRequestV0(KafkaRequest):
    def __init__(self, header: RequestHeaderV2, body_bytes: bytes) -> None:
        super().__init__(header, body_bytes)
        if header.request_api_version != 0:
            raise NotImplementedError
        self.body = DescribeTopicPartitionRequestBodyV0.from_bytes(body_bytes)


class FetchRequestV16(KafkaRequest):
    def __init__(self, header: RequestHeaderV2, body_bytes: bytes) -> None:
        super().__init__(header, body_bytes)
        if header.request_api_version != 16:
            raise NotImplementedError
        self.body = FetchRequestBodyV16.from_bytes(body_bytes)


class ProduceRequestV11(KafkaRequest):
    def __init__(self, header: RequestHeaderV2, body_bytes: bytes) -> None:
        super().__init__(header, body_bytes)
        if header.request_api_version != 11:
            raise NotImplementedError
        self.body = ProduceRequestBodyV11.from_bytes(body_bytes)
