"""Shared native-idempotence policy qualified in S3.01.

Return a new dictionary so service-specific serializers never alter the
common policy. A client that rejects these settings must fail explicitly.
"""


def idempotent_producer_options() -> dict:
    return {
        "acks": "all",
        "enable_idempotence": True,
        "retries": 3,
        "retry_backoff_ms": 100,
        "max_in_flight_requests_per_connection": 5,
        "max_block_ms": 10000,
        "request_timeout_ms": 10000,
    }
