from app.const import ApiKey, ErrorType
from app.messages import (
    ApiVersionsResponseBodyV4,
    KafkaRequest,
    KafkaResponse,
    ResponseHeaderV0,
)


def processor(request: KafkaRequest) -> KafkaResponse:
    if 0 <= request.header.request_api_version <= 4:
        error_code = 0
    else:
        error_code = ErrorType.UNSUPPORTED_VERSION
    header = ResponseHeaderV0(correlation_id=request.header.correlation_id)
    body = ApiVersionsResponseBodyV4(
        error_code=error_code,
        api_versions_array=[(ApiKey.API_VERSIONS, 0, 4), (ApiKey.DESCRIBE_TOPIC_PARTITIONS, 0, 0)],
        throttle_time=0,
    )
    return KafkaResponse(header=header, body=body)
