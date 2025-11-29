from app.messages import KafkaRequest, KafkaResponse, ResponseHeader


def processor(request: KafkaRequest) -> KafkaResponse:
    header = ResponseHeader(correlation_id=request.header.correlation_id)
    return KafkaResponse(header=header)
