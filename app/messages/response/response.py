from app.messages.convert import int_to_bytes
from app.messages.response.body import ResponseBody
from app.messages.response.header import ResponseHeader


class KafkaResponse:
    def __init__(self, header: ResponseHeader, body: ResponseBody) -> None:
        self.header = header
        self.body = body
        self.name = self.__class__.__name__

    def __repr__(self) -> str:
        return f"{self.name}({self.header}, {self.body})"

    def to_bytes(self) -> bytes:
        result = self.header.to_bytes + self.body.to_bytes
        length_result = int_to_bytes(len(result), 4)
        return length_result + result
