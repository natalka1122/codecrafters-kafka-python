from abc import abstractmethod
from dataclasses import dataclass

from app.convert import (
    read_next_bytes,
    read_next_int,
    read_next_str,
    read_next_unsigned_varint,
    skip_next,
)
from app.logging_config import get_logger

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
class DescribeTopicPartitionRequestBodyV0(RequestBody):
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


@dataclass
class FetchRequestBodyV16(RequestBody):
    session_id: int
    topics: list[tuple[bytes, list[int]]]

    @classmethod
    def from_bytes(cls, body_bytes: bytes) -> "FetchRequestBodyV16":
        body_bytes = skip_next(body_bytes, 4)  # max_wait_ms
        body_bytes = skip_next(body_bytes, 4)  # min_bytes
        body_bytes = skip_next(body_bytes, 4)  # max_bytes
        body_bytes = skip_next(body_bytes, 1)  # isolation_level
        body_bytes, session_id = read_next_int(body_bytes, 4)
        body_bytes = skip_next(body_bytes, 4)  # session_epoch
        topics: list[tuple[bytes, list[int]]] = []
        body_bytes, topics_length = read_next_int(body_bytes, 1)
        for _ in range(topics_length - 1):
            body_bytes, topic_id = read_next_bytes(body_bytes, 16)
            body_bytes, partitions_length = read_next_int(body_bytes, 1)
            partitions: list[int] = []
            for _ in range(partitions_length - 1):
                body_bytes, partition = read_next_int(body_bytes, 4)
                body_bytes, current_leader_epoch = read_next_int(body_bytes, 4)
                body_bytes, fetch_offset = read_next_bytes(body_bytes, 8)
                body_bytes, last_fetched_epoch = read_next_int(body_bytes, 4)
                body_bytes, log_start_offset = read_next_bytes(body_bytes, 8)
                body_bytes, partition_max_bytes = read_next_int(body_bytes, 4)
                body_bytes, topic_tag_buffer = read_next_int(body_bytes, 1)
                if topic_tag_buffer != 0:
                    logger.error(
                        f"FetchRequestBodyV16.from_bytes: topic_tag_buffer = {topic_tag_buffer!r}"
                    )
                partitions.append(partition)
            topics.append((topic_id, partitions))

        return cls(session_id, topics)


@dataclass
class ProduceRequestBodyV11(RequestBody):
    topics_array: list[tuple[str, list[tuple[int, bytes]]]]

    @classmethod
    def from_bytes(cls, body_bytes: bytes) -> "ProduceRequestBodyV11":
        body_bytes = skip_next(body_bytes, 1)  # Transactional ID
        body_bytes = skip_next(body_bytes, 2)  # Required ACKs
        body_bytes = skip_next(body_bytes, 4)  # Timeout
        topics_array: list[tuple[str, list[tuple[int, bytes]]]] = []
        body_bytes, topics_array_length = read_next_unsigned_varint(body_bytes)
        for _ in range(topics_array_length - 1):
            body_bytes, topic_name_length = read_next_unsigned_varint(body_bytes)
            body_bytes, topic_name = read_next_str(body_bytes, topic_name_length - 1)

            partitions_array: list[tuple[int, bytes]] = []
            body_bytes, partitions_array_length = read_next_unsigned_varint(body_bytes)
            for _ in range(partitions_array_length - 1):
                body_bytes, partition_index = read_next_int(body_bytes, 4)
                body_bytes, record_batch_size = read_next_unsigned_varint(body_bytes)
                body_bytes, record_batch = read_next_bytes(body_bytes, record_batch_size - 1)
                body_bytes = skip_next(body_bytes, 1)  # Partition Tag Buffer
                partitions_array.append((partition_index, record_batch))
            topics_array.append((topic_name, partitions_array))
            body_bytes = skip_next(body_bytes, 1)  # Array Tag Buffer
        body_bytes = skip_next(body_bytes, 1)  # Tag Buffer

        return cls(topics_array)
