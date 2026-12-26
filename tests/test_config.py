import pytest

from binomic.base import BaseStruct, ValidationError
from binomic.client.config import BinomicConfig


class TestBinomicConfig:
    def test_requires_queues(self) -> None:

        config = BinomicConfig(queues=["default"])

        assert config.queues == ["default"]
        assert config.workers == 1
        assert config.concurrency == 5
        assert config.max_attempts == 3

    def test_accepts_overrides(self) -> None:

        config = BinomicConfig(
            queues=["a", "b"],
            workers=3,
            concurrency=10,
            max_attempts=5,
        )

        assert config.workers == 3
        assert config.concurrency == 10
        assert config.max_attempts == 5

    def test_capacity_defaults_to_unlimited(self) -> None:

        assert BinomicConfig(queues=["default"]).capacity is None

    def test_accepts_capacity(self) -> None:

        assert BinomicConfig(queues=["default"], capacity=10).capacity == 10
        assert BinomicConfig(queues=["default"], capacity=0).capacity == 0

    def test_rejects_negative_capacity(self) -> None:

        with pytest.raises(ValidationError, match="capacity") as excinfo:
            BinomicConfig(queues=["default"], capacity=-1)

        assert excinfo.value.extra == {"field": "capacity", "capacity": -1}

    def test_is_base_struct(self) -> None:

        assert issubclass(BinomicConfig, BaseStruct)

    def test_dlq_retention_defaults_to_seven_days(self) -> None:

        assert BinomicConfig(queues=["default"]).dlq_retention == 7 * 86400.0

    def test_accepts_dlq_retention_overrides(self) -> None:

        assert BinomicConfig(queues=["default"], dlq_retention=60.0).dlq_retention == 60.0
        assert BinomicConfig(queues=["default"], dlq_retention=None).dlq_retention is None

    def test_rejects_non_positive_dlq_retention(self) -> None:

        with pytest.raises(ValidationError, match="dlq_retention") as excinfo:
            BinomicConfig(queues=["default"], dlq_retention=0)

        assert excinfo.value.extra == {"field": "dlq_retention", "dlq_retention": 0}

        with pytest.raises(ValidationError, match="dlq_retention"):
            BinomicConfig(queues=["default"], dlq_retention=-1.0)

    def test_result_ttl_defaults_to_six_hundred_seconds(self) -> None:

        assert BinomicConfig(queues=["default"]).result_ttl == 600.0

    def test_accepts_result_ttl_overrides(self) -> None:

        assert BinomicConfig(queues=["default"], result_ttl=120.0).result_ttl == 120.0
        assert BinomicConfig(queues=["default"], result_ttl=None).result_ttl is None

    def test_rejects_non_positive_result_ttl(self) -> None:

        with pytest.raises(ValidationError, match="result_ttl") as excinfo:
            BinomicConfig(queues=["default"], result_ttl=0)

        assert excinfo.value.extra == {"field": "result_ttl", "result_ttl": 0}

        with pytest.raises(ValidationError, match="result_ttl"):
            BinomicConfig(queues=["default"], result_ttl=-5.0)

        for bad in (float("nan"), float("inf"), float("-inf")):
            with pytest.raises(ValidationError, match="result_ttl"):
                BinomicConfig(queues=["default"], result_ttl=bad)
