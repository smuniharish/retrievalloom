"""Error hierarchy, config validators, logging helpers and the package facade."""

from __future__ import annotations

import dataclasses
import inspect
import logging
from typing import Any

import pytest
import structlog
from pydantic import ValidationError as PydanticValidationError

import retrievalloom
from retrievalloom import errors
from retrievalloom._logging import ROOT_LOGGER_NAME, get_logger
from retrievalloom.config import (
    Components,
    EngineConfig,
    EngineResources,
    EngineSetup,
    IndexChannelConfig,
    IngestionConfig,
    MethodConfig,
    RetrievalConfig,
    TenantPolicy,
)
from retrievalloom.domain.records import Channel
from retrievalloom.engine import RetrievalEngine, create_retrieval_engine

ERROR_CLASSES = [
    cls
    for _, cls in inspect.getmembers(errors, inspect.isclass)
    if issubclass(cls, errors.RetrievalLoomError)
]


# --- errors ----------------------------------------------------------------------------


@pytest.mark.parametrize("cls", ERROR_CLASSES, ids=lambda cls: cls.__name__)
def test_every_error_uses_class_defaults(cls: type[errors.RetrievalLoomError]) -> None:
    exc = cls("safe message")
    assert isinstance(exc, errors.RetrievalLoomError)
    assert exc.code == cls.default_code
    assert exc.retryable is cls.default_retryable
    assert exc.details == {}
    assert str(exc) == "safe message"
    assert repr(exc) == f"{cls.__name__}(code={cls.default_code!r}, message='safe message')"


def test_error_codes_are_unique_and_exported() -> None:
    codes = [cls.default_code for cls in ERROR_CLASSES]
    assert len(codes) == len(set(codes))
    assert {cls.__name__ for cls in ERROR_CLASSES} == set(errors.__all__)


def test_error_overrides_and_details_are_copied() -> None:
    details: dict[str, Any] = {"backend": "qdrant"}
    exc = errors.BackendUnavailableError("down", code="custom", retryable=False, details=details)
    details["backend"] = "mutated"
    assert exc.code == "custom"
    assert exc.retryable is False
    assert exc.details == {"backend": "qdrant"}
    assert errors.ConfigurationError("x", retryable=True).retryable is True


def test_error_hierarchy_inherits_category() -> None:
    assert errors.CoverageError("x").category == "retrieval"
    assert isinstance(errors.CoverageError("x"), errors.RetrievalError)
    assert errors.EmbeddingValidationError("x").category == "validation"
    assert errors.VersionConflictError("x").retryable
    assert not errors.TenantIsolationError("x").retryable
    with pytest.raises(errors.BackendError):
        raise errors.BackendTimeoutError("slow")


# --- config ----------------------------------------------------------------------------


def test_ingestion_config_rejects_unknown_hash_profile() -> None:
    assert IngestionConfig().hash_profile == "rl-hash-v1"
    with pytest.raises(PydanticValidationError, match="unsupported hash profile"):
        IngestionConfig(hash_profile="rl-hash-v0")


@pytest.mark.parametrize(
    ("model", "payload"),
    [
        (IngestionConfig, {"concurrency": 0}),
        (EngineConfig, {"ingestion": {"concurrency": 257}}),
        (EngineConfig, {"ingestion": {"concurrency": {"mode": "auto", "maximum": 257}}}),
        (EngineConfig, {"lifecycle": {"max_concurrency": {"mode": "auto", "minimum": 65}}}),
        (IngestionConfig, {"index_wait_timeout": 0}),
        (IngestionConfig, {"index_wait": "some"}),
        (MethodConfig, {"weight": float("inf")}),
        (MethodConfig, {"weight": -0.1}),
        (MethodConfig, {"on_error": "ignore"}),
        (RetrievalConfig, {"request_timeout": 0}),
        (RetrievalConfig, {"tenant_policies": {" bad": {}}}),
        (EngineConfig, {"unknown": True}),
    ],
)
def test_config_rejects_invalid_values(model: Any, payload: dict[str, Any]) -> None:
    with pytest.raises(PydanticValidationError):
        model.model_validate(payload)


def test_index_channel_method_lookup() -> None:
    config = IndexChannelConfig.model_validate({"fuzzy": {"enabled": False, "score_cutoff": 70}})
    assert config.method("fuzzy") is config.fuzzy
    assert not config.method("fuzzy").enabled
    assert config.method("dense") is config.dense
    with pytest.raises(ValueError, match="'graph' is not a valid IndexMethod"):
        config.method("graph")


def test_tenant_policy_lookup_falls_back_to_default() -> None:
    special = TenantPolicy(max_top_k=5, allowed_channels=(Channel.INDEX,))
    config = RetrievalConfig(tenant_policies={"vip": special})
    assert config.tenant_policy("vip") is special
    assert config.tenant_policy("other") is config.default_tenant_policy


def test_tenant_policy_rejects_unknown_limits() -> None:
    with pytest.raises(PydanticValidationError, match="Extra inputs"):
        TenantPolicy.model_validate({"unknown_job_limit": 2})


def test_engine_config_is_frozen_and_roundtrips() -> None:
    config = EngineConfig.model_validate({"retrieval": {"channels": {"graph": {"enabled": True}}}})
    assert config.retrieval.channels.graph.enabled
    assert not config.retrieval.channels.structure.enabled
    assert EngineConfig.model_validate_json(config.model_dump_json()) == config
    with pytest.raises(PydanticValidationError):
        config.log_content = True  # type: ignore[misc]


# --- logging ---------------------------------------------------------------------------


def test_library_root_logger_has_null_handler() -> None:
    handlers = logging.getLogger(ROOT_LOGGER_NAME).handlers
    assert any(isinstance(handler, logging.NullHandler) for handler in handlers)


@pytest.mark.parametrize(
    ("name", "expected"),
    [(None, "retrievalloom"), ("", "retrievalloom"), ("engine", "retrievalloom.engine")],
)
def test_get_logger_routes_to_named_stdlib_logger(
    name: str | None, expected: str, caplog: pytest.LogCaptureFixture
) -> None:
    structlog.configure(
        processors=[structlog.processors.KeyValueRenderer(key_order=["event"])],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=False,
    )
    try:
        with caplog.at_level(logging.INFO, logger=ROOT_LOGGER_NAME):
            get_logger(name, engine_id="e1").info("hello", n=2)
    finally:
        structlog.reset_defaults()
    (record,) = [record for record in caplog.records if record.name == expected]
    message = record.getMessage()
    assert "event='hello'" in message
    assert "engine_id='e1'" in message
    assert "n=2" in message


def test_get_logger_uses_stdlib_when_structlog_is_unconfigured(
    caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    structlog.reset_defaults()
    assert not structlog.is_configured()
    logger = get_logger("engine", engine_id="e1").bind(request_id="r1")
    with caplog.at_level(logging.INFO, logger=ROOT_LOGGER_NAME):
        logger.debug("filtered")
        logger.info("hello", n=2)
        try:
            raise ValueError("boom")
        except ValueError:
            logger.exception("failed")
    # structlog's default PrintLogger would have written these to stdout.
    assert capsys.readouterr().out == ""
    hello, failed = [r for r in caplog.records if r.name == "retrievalloom.engine"]
    assert hello.getMessage() == "event='hello' engine_id='e1' n=2 request_id='r1'"
    assert hello.levelno == logging.INFO
    assert failed.levelno == logging.ERROR
    assert "ValueError: boom" in failed.getMessage()


# --- package facade --------------------------------------------------------------------


def test_package_exports_resolve() -> None:
    missing = [name for name in retrievalloom.__all__ if not hasattr(retrievalloom, name)]
    assert missing == []
    assert isinstance(retrievalloom.__version__, str)
    assert retrievalloom.__version__


# --- engine setup ----------------------------------------------------------------------


def test_engine_setup_is_frozen_and_both_entry_points_use_it() -> None:
    config = EngineConfig(log_content=True)
    components = Components()
    resources = EngineResources()
    setup = EngineSetup(
        config=config, components=components, resources=resources, engine_id="search-1"
    )
    with pytest.raises(dataclasses.FrozenInstanceError):
        setup.engine_id = "other"  # type: ignore[misc]
    for engine in (RetrievalEngine(setup), create_retrieval_engine(setup)):
        assert engine.setup is setup
        assert engine.config is config
        assert engine.engine_id == "search-1"
    assert RetrievalEngine(EngineSetup()).engine_id.startswith("engine_")


@pytest.mark.parametrize(
    ("fields", "error"),
    [
        ({"config": RetrievalConfig()}, TypeError),
        ({"components": None}, TypeError),
        ({"resources": {}}, TypeError),
        ({"engine_id": ""}, ValueError),
        ({"engine_id": " padded"}, ValueError),
        ({"engine_id": 7}, ValueError),
    ],
)
def test_engine_setup_rejects_invalid_fields(
    fields: dict[str, Any], error: type[Exception]
) -> None:
    with pytest.raises(error):
        EngineSetup(**fields)


@pytest.mark.parametrize("argument", [EngineConfig(), None, Components()])
def test_engine_requires_an_engine_setup(argument: Any) -> None:
    with pytest.raises(TypeError, match="EngineSetup"):
        RetrievalEngine(argument)
    with pytest.raises(TypeError, match="EngineSetup"):
        create_retrieval_engine(argument)
