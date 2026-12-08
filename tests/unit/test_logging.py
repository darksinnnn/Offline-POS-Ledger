"""Unit tests for M0.2 structured JSON logging."""

import io
import json
import logging

from app.core.logging import JsonFormatter, log_context


def test_json_formatter_includes_standard_context_and_extra_fields() -> None:
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter(replica_id="api1"))

    logger = logging.getLogger("tests.logging")
    logger.handlers = [handler]
    logger.setLevel(logging.INFO)
    logger.propagate = False

    with log_context(request_id="req-123", store_id="STORE-UTC"):
        logger.info("Batch accepted", extra={"batch_id": "batch-1", "ledger_seq": 42})

    line = stream.getvalue().strip()
    record = json.loads(line)
    assert record["level"] == "INFO"
    assert record["replica_id"] == "api1"
    assert record["message"] == "Batch accepted"
    assert record["request_id"] == "req-123"
    assert record["store_id"] == "STORE-UTC"
    assert record["batch_id"] == "batch-1"
    assert record["ledger_seq"] == 42
    assert "timestamp" in record

    # Context should be unbound outside the context manager
    stream.truncate(0)
    stream.seek(0)
    logger.info("Outside context")
    after = json.loads(stream.getvalue().strip())
    assert "request_id" not in after
    assert "store_id" not in after
