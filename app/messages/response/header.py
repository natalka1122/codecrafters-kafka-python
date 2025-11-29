from abc import abstractmethod
from dataclasses import dataclass

from app.messages.convert import int_to_bytes


@dataclass
class ResponseHeader:
    correlation_id: int

    @property
    @abstractmethod
    def to_bytes(self) -> bytes: ...


@dataclass
class ResponseHeaderV0(ResponseHeader):
    correlation_id: int

    @property
    def to_bytes(self) -> bytes:
        return int_to_bytes(self.correlation_id, 4)


@dataclass
class ResponseHeaderV1(ResponseHeader):
    correlation_id: int

    @property
    def to_bytes(self) -> bytes:
        result = int_to_bytes(self.correlation_id, 4)
        result += int_to_bytes(0, 1)
        return result
