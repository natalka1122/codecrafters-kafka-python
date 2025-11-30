from enum import IntEnum
from pathlib import Path

HOST = "0.0.0.0"
LOCALHOST = "127.0.0.1"
DEFAULT_PORT = 9092

LOG_DIR = Path("/tmp/kraft-combined-logs/")
CLUSTER_METADATA = "__cluster_metadata-0"
TARGET_FILE = "00000000000000000000.log"


class ErrorType(IntEnum):
    NO_ERROR = 0
    UNKNOWN_TOPIC_OR_PARTITION = 3
    UNSUPPORTED_VERSION = 35
    UNKNOWN_TOPIC_ID = 100


class ApiKey(IntEnum):
    PRODUCE = 0
    FETCH = 1
    API_VERSIONS = 18
    DESCRIBE_TOPIC_PARTITIONS = 75
