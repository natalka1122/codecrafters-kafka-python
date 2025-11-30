from app.cluster_data import Partition
from app.const import LOG_DIR, TARGET_FILE, ApiKey, ErrorType
from app.kafka_state import KafkaState
from app.messages.request.request import (
    ApiVersionsRequestV4,
    DescribeTopicPartitionRequestV0,
    FetchRequestV16,
    KafkaRequest,
    ProduceRequestV11,
)
from app.messages.response.body import (
    ApiVersionsResponseBodyV4,
    DescribeTopicPartitionResponseBodyV0,
    FetchResponseBodyV16,
    ProduceResponseBodyV11,
    ResponseTopic,
)
from app.messages.response.header import ResponseHeaderV0, ResponseHeaderV1
from app.messages.response.response import KafkaResponse

API_VERSIONS_ARRAY = (
    (ApiKey.API_VERSIONS, 4, 4),
    (ApiKey.DESCRIBE_TOPIC_PARTITIONS, 0, 0),
    (ApiKey.FETCH, 16, 16),
    (ApiKey.PRODUCE, 11, 11),
)


def processor(request: KafkaRequest, kafka_state: KafkaState) -> KafkaResponse:
    if isinstance(request, ApiVersionsRequestV4):
        return process_api_versions_request_v4(request, kafka_state)
    if isinstance(request, DescribeTopicPartitionRequestV0):
        return process_describe_topic_partition_request_v0(request, kafka_state)
    if isinstance(request, FetchRequestV16):
        return process_fetch_request_v16(request, kafka_state)
    if isinstance(request, ProduceRequestV11):
        return process_produce_request_v11(request, kafka_state)

    header = ResponseHeaderV0(correlation_id=request.header.correlation_id)
    body = ApiVersionsResponseBodyV4(
        error_code=ErrorType.UNSUPPORTED_VERSION,
        api_versions_array=API_VERSIONS_ARRAY,
        throttle_time=0,
    )
    return KafkaResponse(header=header, body=body)


def process_api_versions_request_v4(
    request: ApiVersionsRequestV4, kafka_state: KafkaState
) -> KafkaResponse:
    if 4 <= request.header.request_api_version <= 4:
        error_code = 0
    else:
        error_code = ErrorType.UNSUPPORTED_VERSION
    header = ResponseHeaderV0(correlation_id=request.header.correlation_id)
    body = ApiVersionsResponseBodyV4(
        error_code=error_code,
        api_versions_array=API_VERSIONS_ARRAY,
        throttle_time=0,
    )
    return KafkaResponse(header=header, body=body)


def process_describe_topic_partition_request_v0(
    request: DescribeTopicPartitionRequestV0, kafka_state: KafkaState
) -> KafkaResponse:
    header = ResponseHeaderV1(correlation_id=request.header.correlation_id)
    topics_array: list[ResponseTopic] = []
    for topic in request.body.topics_array:
        uuid = kafka_state.topics.get_by_name(topic)
        if uuid is None:
            topics_array.append(
                ResponseTopic(
                    error_code=3,
                    topic_name=topic,
                    topic_id=b"\00" * 16,
                    is_internal=False,
                    partitions_array=[],
                    topic_authorized_operations=0,
                )
            )
        else:
            partitions_array: list[Partition] = kafka_state.partitions.get_all_by_uuid(uuid)
            partitions_array.sort(key=lambda x: x.partition_id)
            topics_array.append(
                ResponseTopic(
                    error_code=0,
                    topic_name=topic,
                    topic_id=uuid,
                    is_internal=False,
                    partitions_array=partitions_array,
                    topic_authorized_operations=0,
                )
            )
    topics_array.sort(key=lambda x: x.topic_name)
    body = DescribeTopicPartitionResponseBodyV0(
        throttle_time=0, topics_array=topics_array, next_cursor=-1
    )
    return KafkaResponse(header=header, body=body)


def process_fetch_request_v16(request: FetchRequestV16, kafka_state: KafkaState) -> KafkaResponse:
    header = ResponseHeaderV1(correlation_id=request.header.correlation_id)
    session_id = request.body.session_id
    responses: list[tuple[bytes, str, list[tuple[int, int]]]] = []
    for uuid, _ in request.body.topics:
        topic_name = kafka_state.topics.get_by_uuid(uuid)
        if topic_name is None:
            responses.append((uuid, "", [(0, ErrorType.UNKNOWN_TOPIC_ID)]))
        else:
            partitions: list[tuple[int, int]] = []
            for partition in kafka_state.partitions.get_all_by_uuid(uuid):
                partitions.append((partition.partition_id, 0))
            responses.append((uuid, topic_name, partitions))
    body = FetchResponseBodyV16(throttle_time_ms=0, session_id=session_id, responses=responses)
    return KafkaResponse(header=header, body=body)


def _write_file(topic_name: str, partition_index: int, record_batch: bytes) -> None:
    log_file_path = LOG_DIR / f"{topic_name}-{partition_index}" / TARGET_FILE
    log_file_path.parent.mkdir(parents=True, exist_ok=True)
    with log_file_path.open("ab") as f:
        f.write(record_batch)


def process_produce_request_v11(
    request: ProduceRequestV11, kafka_state: KafkaState
) -> KafkaResponse:
    header = ResponseHeaderV1(correlation_id=request.header.correlation_id)
    topic_responces_array: list[tuple[str, list[tuple[int, int, int, int, int]]]] = []
    for topic in request.body.topics_array:
        topic_name = topic[0]
        uuid = kafka_state.topics.get_by_name(topic_name)
        partition_array: list[tuple[int, int, int, int, int]] = []
        for partition_index, record_batch in topic[1]:
            if uuid is None or not kafka_state.partitions.if_exist(
                uuid=uuid, partition_id=partition_index
            ):
                partition_array.append(
                    (partition_index, ErrorType.UNKNOWN_TOPIC_OR_PARTITION, -1, -1, -1)
                )
            else:
                _write_file(topic_name, partition_index, record_batch)
                partition_array.append((partition_index, ErrorType.NO_ERROR, 0, -1, 0))

        topic_responces_array.append((topic_name, partition_array))
    body = ProduceResponseBodyV11(topic_responces_array)
    return KafkaResponse(header=header, body=body)
