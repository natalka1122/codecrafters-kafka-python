from dataclasses import dataclass
from typing import Optional

from app.const import CLUSTER_METADATA, LOG_DIR, TARGET_FILE
from app.convert import (  # noqa: WPS235
    bytes_to_int,
    int_to_bytes,
    read_next_bytes,
    read_next_int,
    read_next_signed_varint,
    read_next_str,
    read_next_unsigned_varint,
    skip_next,
    skip_next_varint,
)
from app.logging_config import get_logger

logger = get_logger(__name__)


class Topics:
    def __init__(self) -> None:
        self.name_to_uuid: dict[str, bytes] = {}
        self.uuid_to_name: dict[bytes, str] = {}

    def __repr__(self) -> str:
        return str(self.name_to_uuid)

    def add(self, name: str, uuid: bytes) -> None:
        old_name = self.uuid_to_name.get(uuid)
        if old_name is not None:
            self.name_to_uuid.pop(old_name, None)
        self.name_to_uuid[name] = uuid
        self.uuid_to_name[uuid] = name

    def get_by_uuid(self, uuid: bytes) -> Optional[str]:
        return self.uuid_to_name.get(uuid, None)

    def get_by_name(self, name: str) -> Optional[bytes]:
        return self.name_to_uuid.get(name, None)


@dataclass(frozen=True)
class Partition:
    partition_id: int
    topic_uuid: bytes
    partition_index: int
    leader_id: int
    leader_epoch: int
    replica_nodes: list[int]
    isr_nodes: list[int]

    def __hash__(self) -> int:
        return hash((self.partition_id, self.topic_uuid, self.partition_index))

    @property
    def to_bytes(self) -> bytes:
        result = int_to_bytes(0, 2)  # Error Code
        result += int_to_bytes(self.partition_index, 4)
        result += int_to_bytes(self.leader_id, 4)
        result += int_to_bytes(self.leader_epoch, 4)
        result += int_to_bytes(len(self.replica_nodes) + 1, 1)
        result += b"".join(int_to_bytes(replica_node, 4) for replica_node in self.replica_nodes)
        result += int_to_bytes(len(self.isr_nodes) + 1, 1)
        result += b"".join(int_to_bytes(isr_node, 4) for isr_node in self.isr_nodes)
        result += int_to_bytes(1, 1)  # Eligible Leader Replicas
        result += int_to_bytes(1, 1)  # Last Known ELR
        result += int_to_bytes(1, 1)  # Offline Replicas
        result += int_to_bytes(0, 1)  # Tag Buffer
        return result


class Partitions:
    def __init__(self) -> None:
        self._data: set[Partition] = set()

    def __repr__(self) -> str:
        return str(self._data)

    def add_partition(self, partition: Partition) -> None:
        self._data.add(partition)

    def get_all_by_uuid(self, uuid: bytes) -> list[Partition]:
        result: list[Partition] = []
        for partition in self._data:
            if partition.topic_uuid == uuid:
                result.append(partition)
        return result

    def if_exist(self, uuid: bytes, partition_id: int) -> bool:
        for partition in self._data:
            if partition.topic_uuid == uuid and partition.partition_id == partition_id:
                return True
        return False


def _read_topic_record(value: bytes, topics: Topics) -> None:
    logger.info("Topic Record")
    value, version = read_next_int(value, 1)
    if version != 0:
        raise NotImplementedError
    value, name_length = read_next_int(value, 1)
    value, name = read_next_str(value, name_length - 1)
    value, topic_uuid = read_next_bytes(value, 16)
    value = skip_next(value, 1)
    if len(value) > 0:
        logger.error(f"value = {value!r}")
        raise NotImplementedError
    topics.add(name=name, uuid=topic_uuid)


def _read_partition_record(value: bytes, partitions: Partitions) -> None:  # noqa: WPS210
    logger.info("Partition Record")
    value, version = read_next_int(value, 1)
    if version != 1:
        raise NotImplementedError
    value, partition_id = read_next_int(value, 4)  # noqa: WPS204
    value, topic_uuid = read_next_bytes(value, 16)

    value, replica_array_length = read_next_unsigned_varint(value)  # noqa: WPS204
    replicas: list[int] = []
    for _ in range(replica_array_length - 1):
        value, replica = read_next_int(value, 4)
        replicas.append(replica)

    value, in_sync_replica_array_length = read_next_unsigned_varint(value)
    isr_nodes: list[int] = []
    for _ in range(in_sync_replica_array_length - 1):
        value, in_sync_replica = read_next_int(value, 4)
        isr_nodes.append(in_sync_replica)

    value, removing_replicas_array_length = read_next_unsigned_varint(value)
    for _ in range(removing_replicas_array_length - 1):
        value = skip_next(value, 4)

    value, adding_replicas_array_length = read_next_unsigned_varint(value)
    for _ in range(adding_replicas_array_length - 1):
        value = skip_next(value, 4)

    value, leader = read_next_int(value, 4)

    value, leader_epoch = read_next_int(value, 4)

    value = skip_next(value, 4)  # Partition Epoch

    value, directories_array_length = read_next_unsigned_varint(value)
    for _ in range(directories_array_length - 1):
        value = skip_next(value, 16)

    value = skip_next(value, 1)  # Tagged Fields
    if len(value) > 0:
        logger.error(f"value = {value!r}")
        raise NotImplementedError

    partitions.add_partition(
        Partition(
            partition_id=partition_id,
            topic_uuid=topic_uuid,
            partition_index=partition_id,
            leader_id=leader,
            leader_epoch=leader_epoch,
            replica_nodes=replicas,
            isr_nodes=isr_nodes,
        ),
    )


def _read_value(value: bytes, topics: Topics, partitions: Partitions) -> None:
    value, frame_version = read_next_int(value, 1)
    if frame_version != 1:
        raise NotImplementedError
    value, type_of_the_record = read_next_int(value, 1)
    if type_of_the_record == 2:
        _read_topic_record(value, topics)
    elif type_of_the_record == 3:
        _read_partition_record(value, partitions)


def _read_record(record: bytes, topics: Topics, partitions: Partitions) -> None:
    record = skip_next(record, 1)  # Record Attributes
    record = skip_next_varint(record)  # Timestamp Delta
    record = skip_next_varint(record)  # Offset Delta
    record, key_length = read_next_signed_varint(record)
    if key_length > 0:
        logger.error(f"key_length = {key_length}")
        raise NotImplementedError
    record, value_length = read_next_signed_varint(record)
    record, value = read_next_bytes(record, value_length)
    _read_value(value, topics, partitions)
    record, headers_array_count = read_next_unsigned_varint(record)
    if headers_array_count > 0:
        logger.error(f"headers_array_count = {headers_array_count!r}")
        raise NotImplementedError
    if len(record) > 0:
        logger.error(f"record = {record!r}")
        raise NotImplementedError


def _read_batch(batch: bytes, topics: Topics, partitions: Partitions) -> None:
    batch = skip_next(batch, 4)  # Partition Leader Epoch
    batch = skip_next(batch, 1)  # Magic Byte
    batch = skip_next(batch, 4)  # CRC
    batch = skip_next(batch, 2)  # Attributes
    batch = skip_next(batch, 4)  # Last Offset Delta
    batch = skip_next(batch, 8)  # Base Timestamp
    batch = skip_next(batch, 8)  # Max Timestamp
    batch = skip_next(batch, 8)  # Producer ID
    batch = skip_next(batch, 2)  # Producer Epoch
    batch = skip_next(batch, 4)  # Base Sequence

    batch, records_length = read_next_int(batch, 4)
    for _ in range(records_length):
        batch, length = read_next_signed_varint(batch)
        # print(f"length = {length}")
        batch, record = read_next_bytes(batch, length)
        # print(f"record = {record!r}")
        _read_record(record, topics, partitions)
    if len(batch) > 0:
        logger.error(f"batch = {batch!r}")
        raise NotImplementedError


def read_cluster_data() -> tuple[Topics, Partitions]:  # noqa: WPS210
    topics: Topics = Topics()
    partitions: Partitions = Partitions()
    log_file = LOG_DIR / CLUSTER_METADATA / TARGET_FILE
    if log_file.exists():
        with open(log_file, "rb") as f:
            batch_offset = f.read(8)
            while len(batch_offset) > 0:
                batch_length = bytes_to_int(f.read(4))
                batch = f.read(batch_length)
                _read_batch(batch, topics, partitions)
                batch_offset = f.read(8)

    logger.info("Everything is fine")
    logger.info(f"topics = {topics}")
    logger.info(f"partitions = {partitions}")
    return topics, partitions
