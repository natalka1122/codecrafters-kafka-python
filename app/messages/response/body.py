from abc import abstractmethod
from dataclasses import dataclass

from app.messages.convert import int_to_bytes, str_to_bytes


@dataclass
class ResponseBody:
    @property
    @abstractmethod
    def to_bytes(self) -> bytes: ...


@dataclass
class ApiVersionsResponseBodyV4(ResponseBody):
    error_code: int
    api_versions_array: list[tuple[int, int, int]]
    throttle_time: int

    @property
    def to_bytes(self) -> bytes:
        result = int_to_bytes(self.error_code, 2)
        result += int_to_bytes(len(self.api_versions_array) + 1, 1)
        for api_key, min_version, max_version in self.api_versions_array:
            result += int_to_bytes(api_key, 2)
            result += int_to_bytes(min_version, 2)
            result += int_to_bytes(max_version, 2)
            result += int_to_bytes(0, 1)
        result += int_to_bytes(self.throttle_time, 4)
        result += int_to_bytes(0, 1)
        return result


@dataclass
class Partition:
    error_code: int
    partition_index: int
    leader_id: int
    leader_epoch: int
    replica_nodes: list[int]
    isr_nodes: list[int]

    @property
    def to_bytes(self) -> bytes:
        result = int_to_bytes(self.error_code, 2)
        result += int_to_bytes(self.partition_index, 4)
        result += int_to_bytes(self.leader_id, 4)
        result += int_to_bytes(self.leader_epoch, 4)
        result += int_to_bytes(len(self.replica_nodes), 1)
        result += b"".join(int_to_bytes(replica_node, 4) for replica_node in self.replica_nodes)
        result += int_to_bytes(len(self.isr_nodes), 1)
        result += b"".join(int_to_bytes(isr_node, 4) for isr_node in self.isr_nodes)
        result += int_to_bytes(1, 1)  # Eligible Leader Replicas
        result += int_to_bytes(1, 1)  # Last Known ELR
        result += int_to_bytes(1, 1)  # Offline Replicas
        result += int_to_bytes(0, 1)  # Tag Buffer
        return result


@dataclass
class Topic:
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
        result += int_to_bytes(0, 1)  # Tag Buffer
        return result


@dataclass
class DescribeTopicPartitionResponseBodyV0(ResponseBody):
    throttle_time: int
    topics_array: list[Topic]
    next_cursor: int

    @property
    def to_bytes(self) -> bytes:
        result = int_to_bytes(self.throttle_time, 4)
        result += int_to_bytes(len(self.topics_array) + 1, 1)
        result += b"".join(topic.to_bytes for topic in self.topics_array)
        result += int_to_bytes(self.next_cursor, 1)
        result += int_to_bytes(0, 1)  # Tag Buffer
        return result
