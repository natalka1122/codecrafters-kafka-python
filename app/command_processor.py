from app.const import ApiKey, ErrorType
from app.messages.request.request import (
    ApiVersionsRequestV4,
    DescribeTopicPartitionRequestV0,
    KafkaRequest,
)
from app.messages.response.body import (
    ApiVersionsResponseBodyV4,
    DescribeTopicPartitionResponseBodyV0,
    Topic,
)
from app.messages.response.header import ResponseHeaderV0, ResponseHeaderV1
from app.messages.response.response import KafkaResponse


def processor(request: KafkaRequest) -> KafkaResponse:
    if isinstance(request, ApiVersionsRequestV4):
        return process_api_versions_request_v4(request)
    if isinstance(request, DescribeTopicPartitionRequestV0):
        return process_describe_topic_partition_request_v0(request)

    header = ResponseHeaderV0(correlation_id=request.header.correlation_id)
    body = ApiVersionsResponseBodyV4(
        error_code=ErrorType.UNSUPPORTED_VERSION,
        api_versions_array=[(ApiKey.API_VERSIONS, 4, 4), (ApiKey.DESCRIBE_TOPIC_PARTITIONS, 0, 0)],
        throttle_time=0,
    )
    return KafkaResponse(header=header, body=body)


def process_api_versions_request_v4(request: ApiVersionsRequestV4) -> KafkaResponse:
    if 4 <= request.header.request_api_version <= 4:
        error_code = 0
    else:
        error_code = ErrorType.UNSUPPORTED_VERSION
    header = ResponseHeaderV0(correlation_id=request.header.correlation_id)
    body = ApiVersionsResponseBodyV4(
        error_code=error_code,
        api_versions_array=[(ApiKey.API_VERSIONS, 4, 4), (ApiKey.DESCRIBE_TOPIC_PARTITIONS, 0, 0)],
        throttle_time=0,
    )
    return KafkaResponse(header=header, body=body)


def process_describe_topic_partition_request_v0(
    request: DescribeTopicPartitionRequestV0,
) -> KafkaResponse:
    header = ResponseHeaderV1(correlation_id=request.header.correlation_id)
    topics_array: list[Topic] = []
    for topic in request.body.topics_array:
        topics_array.append(
            Topic(
                error_code=3,
                topic_name=topic,
                topic_id=b"\00" * 16,
                is_internal=False,
                partitions_array=[],
                topic_authorized_operations=0,
            )
        )
    body = DescribeTopicPartitionResponseBodyV0(
        throttle_time=0, topics_array=topics_array, next_cursor=255
    )
    return KafkaResponse(header=header, body=body)
