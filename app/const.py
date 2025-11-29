from enum import IntEnum

HOST = "0.0.0.0"
LOCALHOST = "127.0.0.1"
DEFAULT_PORT = 9092


class ErrorType(IntEnum):
    UNSUPPORTED_VERSION = 35


class ApiKey(IntEnum):
    API_VERSIONS = 18
    DESCRIBE_TOPIC_PARTITIONS = 75
