from enum import IntEnum

HOST = "0.0.0.0"
LOCALHOST = "127.0.0.1"
DEFAULT_PORT = 9092

LOG_FILE = "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log"


class ErrorType(IntEnum):
    UNSUPPORTED_VERSION = 35
    UNKNOWN_TOPIC_ID = 100


class ApiKey(IntEnum):
    PRODUCE = 0
    FETCH = 1
    API_VERSIONS = 18
    DESCRIBE_TOPIC_PARTITIONS = 75
