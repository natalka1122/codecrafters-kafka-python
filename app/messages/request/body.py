from abc import abstractmethod
from dataclasses import dataclass

from app.logging_config import get_logger
from app.messages.convert import read_next_int, read_next_str

logger = get_logger(__name__)


@dataclass
class RequestBody:
    @classmethod
    @abstractmethod
    def from_bytes(cls, body_bytes: bytes) -> "RequestBody": ...


@dataclass
class ApiVersionsRequestBodyV4(RequestBody):
    client_id: str
    client_software_version: str
    tag_buffer: list[bytes]

    @classmethod
    def from_bytes(cls, body_bytes: bytes) -> "ApiVersionsRequestBodyV4":
        body_bytes, client_id_length = read_next_int(body_bytes, 1)
        body_bytes, client_id = read_next_str(body_bytes, client_id_length - 1)
        body_bytes, client_software_version_length = read_next_int(body_bytes, 1)
        body_bytes, client_software_version = read_next_str(
            body_bytes, client_software_version_length - 1
        )
        if body_bytes != b"\00":
            logger.error(f"ApiVersionsRequestBodyV4.from_bytes: body_bytes = {body_bytes!r}")
            raise NotImplementedError
        return cls(client_id, client_software_version, tag_buffer=[])


@dataclass
class DescribeTopicPartitionRequestBodyV0:
    topics_array: list[str]
    response_partition_limit: int
    cursor: int
    tag_buffer: list[bytes]

    @classmethod
    def from_bytes(cls, body_bytes: bytes) -> "DescribeTopicPartitionRequestBodyV0":
        body_bytes, array_length = read_next_int(body_bytes, 1)
        logger.info(f"array_length = {array_length}")
        topics_array: list[str] = []
        for _ in range(array_length - 1):
            body_bytes, topic_name_length = read_next_int(body_bytes, 1)
            logger.info(f"topic_name_length = {topic_name_length}")
            body_bytes, topic_name = read_next_str(body_bytes, topic_name_length - 1)
            logger.info(f"topic_name = {topic_name}")
            topics_array.append(topic_name)
            body_bytes, topic_tag_buffer = read_next_int(body_bytes, 1)
            if topic_tag_buffer != 0:
                logger.error(
                    f"ApiVersionsRequestV4Body.from_bytes: topic_tag_buffer = {topic_tag_buffer!r}"
                )
                raise NotImplementedError
        body_bytes, response_partition_limit = read_next_int(body_bytes, 4)
        logger.info(f"response_partition_limit = {response_partition_limit}")
        body_bytes, cursor = read_next_int(body_bytes, 1)
        logger.info(f"cursor = {cursor}")
        if body_bytes != b"\00":
            logger.error(f"ApiVersionsRequestV4Body.from_bytes: body_bytes = {body_bytes!r}")
            raise NotImplementedError
        tag_buffer: list[bytes] = []
        return cls(topics_array, response_partition_limit, cursor, tag_buffer)
