from abc import abstractmethod
from dataclasses import dataclass
from typing import Optional

from app.cluster_data import Partition
from app.const import LOG_DIR, TARGET_FILE
from app.convert import int_to_bytes, int_to_unsigned_varint, str_to_bytes


@dataclass
class ResponseBody:
    @property
    @abstractmethod
    def to_bytes(self) -> bytes: ...


@dataclass
class ApiVersionsResponseBodyV4(ResponseBody):
    error_code: int
    api_versions_array: tuple[tuple[int, int, int], ...]
    throttle_time: int

    @property
    def to_bytes(self) -> bytes:
        result = int_to_bytes(self.error_code, 2)
        result += int_to_bytes(len(self.api_versions_array) + 1, 1)
        for api_key, min_version, max_version in self.api_versions_array:
            result += int_to_bytes(api_key, 2)
            result += int_to_bytes(min_version, 2)
            result += int_to_bytes(max_version, 2)
            result += int_to_unsigned_varint(0)  # API Version Tag Buffer # noqa: WPS204
        result += int_to_bytes(self.throttle_time, 4)
        result += int_to_unsigned_varint(0)  # Tag Buffer
        return result


@dataclass
class ResponseTopic:
    error_code: int
    topic_name: str
    topic_id: bytes
    is_internal: bool
    partitions_array: list[Partition]
    topic_authorized_operations: int

    @property
    def to_bytes(self) -> bytes:
        result = int_to_bytes(self.error_code, 2)
        result += int_to_bytes(len(self.topic_name) + 1, 1)
        result += str_to_bytes(self.topic_name)
        result += self.topic_id
        result += int_to_bytes(int(self.is_internal), 1)
        result += int_to_bytes(len(self.partitions_array) + 1, 1)
        result += b"".join(partition.to_bytes for partition in self.partitions_array)
        result += int_to_bytes(self.topic_authorized_operations, 4)
        result += int_to_unsigned_varint(0)  # Tag Buffer
        return result


@dataclass
class DescribeTopicPartitionResponseBodyV0(ResponseBody):
    throttle_time: int
    topics_array: list[ResponseTopic]
    next_cursor: int

    @property
    def to_bytes(self) -> bytes:
        result = int_to_bytes(self.throttle_time, 4)
        result += int_to_bytes(len(self.topics_array) + 1, 1)
        result += b"".join(topic.to_bytes for topic in self.topics_array)
        result += int_to_bytes(self.next_cursor, 1)
        result += int_to_unsigned_varint(0)  # Tag Buffer
        return result


@dataclass
class FetchResponseBodyV16(ResponseBody):
    throttle_time_ms: int
    session_id: int
    responses: list[tuple[bytes, str, list[tuple[int, int]]]]

    @property
    def to_bytes(self) -> bytes:
        result = int_to_bytes(self.throttle_time_ms, 4)
        result += int_to_bytes(0, 2)  # Error Code
        result += int_to_bytes(self.session_id, 4)
        result += int_to_unsigned_varint(len(self.responses) + 1)
        for topic_id, topic_name, partitions in self.responses:
            result += topic_id
            result += int_to_unsigned_varint(len(partitions) + 1)
            for partition_index, error_code in partitions:
                result += int_to_bytes(partition_index, 4)
                result += int_to_bytes(error_code, 2)
                result += int_to_bytes(0, 8)  # high_watermark
                result += int_to_bytes(0, 8)  # last_stable_offset
                result += int_to_bytes(0, 8)  # log_start_offset
                result += int_to_bytes(1, 1)  # aborted_transactions_length
                result += int_to_bytes(0, 4)  # preferred_read_replica
                record = _read_record(topic_name, partition_index)
                if record is None:
                    result += int_to_unsigned_varint(0)
                else:
                    result += int_to_unsigned_varint(len(record) + 1)
                    result += record
                result += int_to_unsigned_varint(0)  # Partition Tag Buffer
            result += int_to_unsigned_varint(0)  # Topic Tag Buffer
        result += int_to_unsigned_varint(0)  # Tag Buffer
        return result


@dataclass
class ProduceResponseBodyV11(ResponseBody):
    topic_responces_array: list[tuple[str, list[tuple[int, int, int, int, int]]]]

    @property
    def to_bytes(self) -> bytes:
        result = int_to_unsigned_varint(len(self.topic_responces_array) + 1)
        for topic_name, partitions_array in self.topic_responces_array:
            result += int_to_unsigned_varint(len(topic_name) + 1)
            result += str_to_bytes(topic_name)
            result += int_to_unsigned_varint(len(partitions_array) + 1)
            for (
                partition_index,
                error_code,
                base_offset,
                log_append_time,
                log_start_offset,
            ) in partitions_array:
                result += int_to_bytes(partition_index, 4)
                result += int_to_bytes(error_code, 2)
                result += int_to_bytes(base_offset, 8)
                result += int_to_bytes(log_append_time, 8)
                result += int_to_bytes(log_start_offset, 8)
                result += int_to_unsigned_varint(1)  # Record Errors Array
                result += int_to_unsigned_varint(0)  # Error Message
                result += int_to_unsigned_varint(0)  # Partition Tag Buffer

            result += int_to_unsigned_varint(0)  # Topic Tag Buffer
        result += int_to_bytes(0, 4)  # Throttle Time
        result += int_to_unsigned_varint(0)  # Tag Buffer
        return result


def _read_record(topic_name: str, partition_index: int) -> Optional[bytes]:
    log_file = LOG_DIR / f"{topic_name}-{partition_index}" / TARGET_FILE
    if log_file.exists():
        data = log_file.read_bytes()
        return data
    return None
