import importlib
import sys
from collections.abc import Callable, Iterator
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from binomic.base import (
    DependencyError,
    StateError,
    ValidationError,
)
from binomic.client import BinomicConfig, BinomicFactory


@pytest.fixture(autouse=True)
def _reset_plugin_module() -> Iterator[None]:

    sys.modules.pop("binomic.plugin.litestar", None)
    try:
        yield

    finally:
        sys.modules.pop("binomic.plugin.litestar", None)


class _FakeProvide:
    def __init__(
        self, dependency: Callable[..., Any], sync_to_thread: bool = False
    ) -> None:

        self.dependency = dependency
        self.sync_to_thread = sync_to_thread


class _FakeInitPluginProtocol:
    pass


def _install_fake_litestar(monkeypatch: pytest.MonkeyPatch) -> Any:

    litestar_mod = ModuleType("litestar")
    di_mod = ModuleType("litestar.di")
    plugins_mod = ModuleType("litestar.plugins")

    di_mod.Provide = _FakeProvide  # type: ignore[attr-defined]
    plugins_mod.InitPluginProtocol = _FakeInitPluginProtocol  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "litestar", litestar_mod)
    monkeypatch.setitem(sys.modules, "litestar.di", di_mod)
    monkeypatch.setitem(sys.modules, "litestar.plugins", plugins_mod)
    monkeypatch.delitem(sys.modules, "binomic.plugin.litestar", raising=False)

    return importlib.import_module("binomic.plugin.litestar")


class TestLitestarImport:
    def test_missing_litestar_raises_dependency_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:

        monkeypatch.setitem(sys.modules, "litestar", None)
        monkeypatch.delitem(sys.modules, "binomic.plugin.litestar", raising=False)

        with pytest.raises(DependencyError, match="litestar") as excinfo:
            importlib.import_module("binomic.plugin.litestar")

        assert isinstance(excinfo.value.__cause__, ImportError)
        assert excinfo.value.extra == {"package": "litestar"}


class TestBinomicPlugin:
    def test_defaults_module_name_to_app_name(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:

        plugin_mod = _install_fake_litestar(monkeypatch)
        config = BinomicConfig(queues=["default"])

        plugin = plugin_mod.BinomicPlugin(
            app_name="billing",
            broker_dsn="redis://localhost:6379/0",
            config=config,
        )

        assert plugin._module_name == ("billing",)

    def test_accepts_multiple_module_names_and_forwards_to_factory(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:

        plugin_mod = _install_fake_litestar(monkeypatch)
        config = BinomicConfig(queues=["default"])

        captured: dict[str, Any] = {}

        class FakeFactory:
            def __init__(
                self,
                broker_dsn: str,
                module_name: Any,
                config: BinomicConfig,
            ) -> None:

                captured["broker_dsn"] = broker_dsn
                captured["module_name"] = module_name
                captured["config"] = config

        monkeypatch.setattr(plugin_mod, "BinomicFactory", FakeFactory)

        plugin = plugin_mod.BinomicPlugin(
            app_name="api",
            broker_dsn="redis://localhost:6379/0",
            config=config,
            module_name=["billing", "notifications"],
        )
        app_config = SimpleNamespace(
            signature_namespace={},
            state={},
            dependencies={},
            lifespan=[],
        )

        plugin.on_app_init(app_config)

        assert plugin._module_name == ("billing", "notifications")
        assert captured["module_name"] == ("billing", "notifications")
        assert "binomic_factory" in app_config.state
        assert "binomic" in app_config.dependencies
        assert plugin.__lifespan__ in app_config.lifespan

    def test_rejects_invalid_module_names(self, monkeypatch: pytest.MonkeyPatch) -> None:

        plugin_mod = _install_fake_litestar(monkeypatch)
        config = BinomicConfig(queues=["default"])

        with pytest.raises(ValidationError):
            plugin_mod.BinomicPlugin(
                app_name="api",
                broker_dsn="redis://localhost:6379/0",
                config=config,
                module_name=["pkg", "pkg.sub"],
            )

    def test_provide_binomic_requires_configured_state(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:

        plugin_mod = _install_fake_litestar(monkeypatch)
        config = BinomicConfig(queues=["default"])
        plugin = plugin_mod.BinomicPlugin(
            app_name="api",
            broker_dsn="redis://localhost:6379/0",
            config=config,
        )

        with pytest.raises(StateError, match="BinomicFactory") as excinfo:
            plugin.provide_binomic({})

        assert excinfo.value.extra == {"state_key": "binomic_factory"}

    def test_provide_binomic_creates_client_from_factory(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:

        plugin_mod = _install_fake_litestar(monkeypatch)
        config = BinomicConfig(queues=["default"])
        plugin = plugin_mod.BinomicPlugin(
            app_name="api",
            broker_dsn="redis://localhost:6379/0",
            config=config,
        )
        sentinel = object()

        class FakeFactory(BinomicFactory):
            def __init__(self) -> None:

                pass

            def create(self) -> Any:

                return sentinel

        assert plugin.provide_binomic({"binomic_factory": FakeFactory()}) is sentinel
