from pathlib import Path
from typing import Any, cast

import pytest

from binomic.base import ValidationError
from binomic.task import (
    DuplicateTaskError,
    TaskDiscoveryError,
    TaskRegistry,
    TaskSpec,
    autodiscover,
)


def make_package(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    tasks_body: str,
) -> None:

    pkg = tmp_path / name
    pkg.mkdir()
    (pkg / "__init__.py").touch()
    (pkg / "tasks.py").write_text(tasks_body, encoding="utf-8")
    monkeypatch.syspath_prepend(tmp_path)


class TestAutodiscover:
    def test_returns_specs_from_tasks_modules(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:

        make_package(
            tmp_path,
            monkeypatch,
            "fakeapp",
            "from binomic.task import task\n\n\n"
            '@task("default", mode="direct")\n'
            "def alpha() -> None: ...\n"
            '@task("default", mode="direct")\n'
            "def beta() -> None: ...\n",
        )

        specs = autodiscover("fakeapp")

        assert sorted(spec.name for spec in specs) == ["alpha", "beta"]
        assert all(isinstance(spec, TaskSpec) for spec in specs)

    def test_finds_nested_tasks_modules(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:

        pkg = tmp_path / "nestedapp"
        (pkg / "sub").mkdir(parents=True)
        (pkg / "__init__.py").touch()
        (pkg / "sub" / "__init__.py").touch()
        (pkg / "sub" / "tasks.py").write_text(
            "from binomic.task import task\n\n\n"
            '@task("default", mode="direct")\n'
            "def deep() -> None: ...\n",
            encoding="utf-8",
        )
        monkeypatch.syspath_prepend(tmp_path)

        specs = autodiscover("nestedapp")

        assert [spec.name for spec in specs] == ["deep"]

    def test_missing_package_raises(self) -> None:

        with pytest.raises(TaskDiscoveryError, match="not found") as excinfo:
            autodiscover("no_such_pkg_anywhere")

        assert isinstance(excinfo.value.__cause__, ModuleNotFoundError)
        assert excinfo.value.extra == {"package": "no_such_pkg_anywhere"}

    def test_missing_nested_package_raises_discovery_error(self) -> None:

        with pytest.raises(TaskDiscoveryError, match="not found") as excinfo:
            autodiscover("no_such_parent_anywhere.sub")

        assert isinstance(excinfo.value.__cause__, ModuleNotFoundError)
        assert excinfo.value.extra == {"package": "no_such_parent_anywhere.sub"}

    def test_autodiscovers_multiple_packages(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:

        make_package(
            tmp_path,
            monkeypatch,
            "svc_alpha",
            "from binomic.task import task\n\n\n"
            '@task("default", mode="direct")\n'
            "def first_task() -> None: ...\n",
        )
        make_package(
            tmp_path,
            monkeypatch,
            "svc_beta",
            "from binomic.task import task\n\n\n"
            '@task("default", mode="direct")\n'
            "def second_task() -> None: ...\n",
        )

        specs = autodiscover(["svc_alpha", "svc_beta"])

        assert sorted(spec.name for spec in specs) == ["first_task", "second_task"]

    def test_autodiscovers_sibling_subpackages_and_shared_string_prefixes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:

        root = tmp_path / "pkgmulti"
        (root / "a").mkdir(parents=True)
        (root / "b").mkdir(parents=True)
        (root / "__init__.py").touch()
        (root / "a" / "__init__.py").touch()
        (root / "b" / "__init__.py").touch()
        (root / "a" / "tasks.py").write_text(
            "from binomic.task import task\n\n\n"
            '@task("default", mode="direct")\n'
            "def sub_a() -> None: ...\n",
            encoding="utf-8",
        )
        (root / "b" / "tasks.py").write_text(
            "from binomic.task import task\n\n\n"
            '@task("default", mode="direct")\n'
            "def sub_b() -> None: ...\n",
            encoding="utf-8",
        )

        make_package(
            tmp_path,
            monkeypatch,
            "pkgmulti2",
            "from binomic.task import task\n\n\n"
            '@task("default", mode="direct")\n'
            "def sibling_prefix() -> None: ...\n",
        )

        specs = autodiscover(["pkgmulti.a", "pkgmulti.b", "pkgmulti2"])

        assert sorted(spec.name for spec in specs) == [
            "sibling_prefix",
            "sub_a",
            "sub_b",
        ]

    @pytest.mark.parametrize(
        "packages",
        [
            "",
            "   ",
            "bad name",
            ".leading",
            "trailing.",
            "double..dot",
            [],
            ["app", ""],
            ["app", "   "],
            ["app", "app"],
            ["app", "app.sub"],
            ["app.sub", "app"],
            ["pkg.a", "pkg.a.sub"],
            cast("Any", [123]),
            cast("Any", 123),
            cast("Any", b"bytespkg"),
        ],
    )
    def test_invalid_or_overlapping_packages_rejected(
        self, packages: str | list[str]
    ) -> None:

        with pytest.raises(ValidationError):
            autodiscover(packages)

    def test_duplicate_task_names_across_packages_fail_on_register(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:

        make_package(
            tmp_path,
            monkeypatch,
            "dup_pkg_a",
            "from binomic.task import task\n\n\n"
            '@task("default", mode="direct")\n'
            "def shared_name() -> None: ...\n",
        )
        make_package(
            tmp_path,
            monkeypatch,
            "dup_pkg_b",
            "from binomic.task import task\n\n\n"
            '@task("default", mode="direct")\n'
            "def shared_name() -> None: ...\n",
        )

        specs = autodiscover(["dup_pkg_a", "dup_pkg_b"])
        registry = TaskRegistry()

        registry.register(specs[0])
        with pytest.raises(DuplicateTaskError):
            registry.register(specs[1])

    def test_plain_module_returns_empty(self) -> None:
        """A single module has no ``__path__`` to recurse — silently empty."""

        assert autodiscover("binomic.client") == []

    def test_skips_modules_with_other_names(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:

        pkg = tmp_path / "quietapp"
        pkg.mkdir()
        (pkg / "__init__.py").touch()
        (pkg / "helpers.py").write_text("VALUE = 1\n", encoding="utf-8")
        monkeypatch.syspath_prepend(tmp_path)

        assert autodiscover("quietapp") == []

    def test_import_error_in_a_tasks_module_is_skipped(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """One bad module must not take down discovery (fail-soft, matching
        the historical ``on_error="warn"`` spirit)."""

        make_package(
            tmp_path,
            monkeypatch,
            "halfbroken",
            "from binomic.task import task\n"
            "import no_such_dependency_xyz\n\n\n"
            '@task("default", mode="direct")\n'
            "def good() -> None: ...\n",
        )

        assert autodiscover("halfbroken") == []

    def test_non_import_error_still_propagates(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Genuinely broken code (syntax errors, raise at import) fails fast —
        only import-resolution failures are skipped."""

        make_package(
            tmp_path,
            monkeypatch,
            "brokenapp",
            "raise RuntimeError('boom')\n",
        )

        with pytest.raises(RuntimeError, match="boom"):
            autodiscover("brokenapp")


class TestDiscoveryDoesNotTouchRegistries:
    def test_returns_specs_without_filling_a_registry(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Discovery is pure: it returns specs, the caller registers them."""

        make_package(
            tmp_path,
            monkeypatch,
            "purityapp",
            "from binomic.task import task\n\n\n"
            '@task("default", mode="direct")\n'
            "def pure() -> None: ...\n",
        )
        registry = TaskRegistry()

        specs = autodiscover("purityapp")

        assert [spec.name for spec in specs] == ["pure"]
        assert len(registry) == 0
