from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, ClassVar, cast

from binomic.base import DependencyError, StateError
from binomic.client import Binomic, BinomicFactory
from binomic.task.discover import normalize_module_names

if TYPE_CHECKING:
    from binomic.client import BinomicConfig

try:
    import litestar  # noqa: F401  # pyright: ignore[reportMissingImports, reportUnusedImport]
    from litestar.di import Provide  # pyright: ignore[reportMissingImports]
    from litestar.plugins import (  # pyright: ignore[reportMissingImports]
        InitPluginProtocol,
    )

    if TYPE_CHECKING:
        from litestar import Litestar  # pyright: ignore[reportMissingImports]
        from litestar.config.app import AppConfig  # pyright: ignore[reportMissingImports]
        from litestar.datastructures import State  # pyright: ignore[reportMissingImports]

except ImportError as err:
    raise DependencyError(
        "litestar is not installed. Please install it using pip install litestar.",
        extra={"package": "litestar"},
    ) from err


__all__ = ("BinomicPlugin",)


class BinomicPlugin(InitPluginProtocol):
    """Wire a Binomic client into a Litestar application.

    ``module_name`` selects one or more packages for task discovery and
    defaults to ``app_name`` when omitted. The plugin registers a
    ``BinomicFactory`` in ``app.state``, exposes a ``binomic`` dependency,
    and enters the client's async context from the application lifespan.
    """

    _binomic_factory_state_key: ClassVar[str] = "binomic_factory"

    def __init__(
        self,
        app_name: str,
        broker_dsn: str,
        config: "BinomicConfig",
        module_name: str | Sequence[str] | None = None,
    ) -> None:

        self._app_name = app_name
        self._module_name: tuple[str, ...] = normalize_module_names(
            app_name if module_name is None else module_name
        )
        self._broker_dsn = broker_dsn
        self._config = config

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":

        self.setup_signature_namespaces(app_config)
        self.setup_states(app_config)
        self.setup_dependencies(app_config)
        self.setup_lifespan(app_config)

        return app_config

    def provide_binomic(self, state: "State") -> "Binomic":

        if (
            factory := cast(
                "BinomicFactory | None",
                state.get(self._binomic_factory_state_key),
            )
        ) is None:
            raise StateError(
                "BinomicFactory is not provided. "
                "Please ensure that the BinomicPlugin is properly configured.",
                extra={"state_key": self._binomic_factory_state_key},
            )

        return factory.create()

    @asynccontextmanager
    async def __lifespan__(self, app: "Litestar") -> AsyncGenerator[None, None]:

        binomic = self.provide_binomic(app.state)

        async with binomic:
            yield

    def setup_signature_namespaces(self, app_config: "AppConfig") -> None:

        app_config.signature_namespace.update(
            {
                "Binomic": Binomic,
                "BinomicFactory": BinomicFactory,
            }
        )

    def setup_states(self, app_config: "AppConfig") -> None:

        need_setup = {}

        state = app_config.state
        if self._binomic_factory_state_key not in state:
            need_setup[self._binomic_factory_state_key] = BinomicFactory(
                broker_dsn=self._broker_dsn,
                module_name=self._module_name,
                config=self._config,
            )

        state.update(need_setup)

    def setup_dependencies(self, app_config: "AppConfig") -> None:

        app_config.dependencies.update(
            {
                "binomic": Provide(
                    dependency=self.provide_binomic,
                    sync_to_thread=True,
                )
            }
        )

    def setup_lifespan(self, app_config: "AppConfig") -> None:

        app_config.lifespan.append(self.__lifespan__)
