import contextlib
import importlib
from collections.abc import Sequence
from pathlib import Path

from binomic.base import ValidationError

from .exceptions import TaskDiscoveryError
from .types import TaskSpec

__all__ = ("autodiscover",)


def _normalize_module_names(packages: str | Sequence[str]) -> tuple[str, ...]:
    """Normalize and validate one or more non-overlapping package names.

    Rejects empty inputs, non-string or blank items, duplicate package names,
    and segment-aware parent/child overlapping paths (such as ``a`` and
    ``a.b``), while allowing sibling subpackages (``pkg.a`` and ``pkg.b``) or
    shared string prefixes (``app`` and ``app2``).
    """

    raw_input: object = packages

    if isinstance(raw_input, str):
        raw_items: Sequence[object] = (raw_input,)

    elif isinstance(raw_input, (bytes, bytearray)) or not isinstance(raw_input, Sequence):
        raise ValidationError(
            "`module_name` must be a package name or a sequence of package names",
            extra={"module_name": repr(packages)},
        )

    else:
        raw_items = raw_input

    if not raw_items:
        raise ValidationError(
            "`module_name` must not be empty",
            extra={"module_name": list(raw_items)},
        )

    normalized: list[str] = []
    seen_names: set[str] = set()

    for pkg in raw_items:
        if not isinstance(pkg, str):
            raise ValidationError(
                "`module_name` entries must be strings",
                extra={"package": repr(pkg)},
            )

        if not pkg or not pkg.strip() or any(ch.isspace() for ch in pkg):
            raise ValidationError(
                "Package name must not be empty or contain whitespace",
                extra={"package": pkg},
            )

        parts = tuple(pkg.split("."))
        if any(not part for part in parts):
            raise ValidationError(
                f"Invalid package name `{pkg}`",
                extra={"package": pkg},
            )

        if pkg in seen_names:
            raise ValidationError(
                f"Duplicate package name `{pkg}`",
                extra={"package": pkg},
            )

        for existing in normalized:
            existing_parts = tuple(existing.split("."))

            if existing_parts == parts[: len(existing_parts)]:
                raise ValidationError(
                    f"Overlapping packages `{existing}` and `{pkg}` are not allowed",
                    extra={"parent": existing, "child": pkg},
                )

            if parts == existing_parts[: len(parts)]:
                raise ValidationError(
                    f"Overlapping packages `{pkg}` and `{existing}` are not allowed",
                    extra={"parent": pkg, "child": existing},
                )

        seen_names.add(pkg)
        normalized.append(pkg)

    return tuple(normalized)


def autodiscover(package: str | Sequence[str]) -> list["TaskSpec"]:
    """Import every ``tasks`` module under ``package`` and collect its specs.

    ``package`` may be a single package name or a sequence of non-overlapping
    package names. A tasks module is a ``tasks.py`` or ``tasks/__init__.py`` at
    any depth below each package. A missing package raises
    ``TaskDiscoveryError``; an ``ImportError`` raised while importing a tasks
    module skips that module, and any other error propagates. Specs are
    returned, not registered.
    """

    packages = _normalize_module_names(package)
    seen: set[int] = set()
    specs: list[TaskSpec] = []

    for pkg_name in packages:
        try:
            pkg = importlib.import_module(pkg_name)

        except ModuleNotFoundError as err:
            if err.name == pkg_name or (
                err.name is not None and pkg_name.startswith(f"{err.name}.")
            ):
                raise TaskDiscoveryError(
                    f"Package `{pkg_name}` not found",
                    extra={"package": pkg_name},
                ) from err

            raise

        pkg_paths = getattr(pkg, "__path__", None)
        if pkg_paths is None:
            continue

        for raw_path in pkg_paths:
            pkg_root = Path(raw_path).resolve()
            if not pkg_root.exists():
                continue

            files: list[Path] = []
            files.extend(pkg_root.rglob("tasks.py"))
            files.extend(pkg_root.rglob("tasks/__init__.py"))

            for path in files:
                rel_path = path.relative_to(pkg_root)
                parts = list(rel_path.parts)

                if parts[-1] == "__init__.py":
                    module_parts = [pkg_name, *parts[:-1]]
                else:
                    module_parts = [pkg_name, *parts[:-1], path.stem]

                module_name = ".".join(module_parts)

                with contextlib.suppress(ImportError):
                    module = importlib.import_module(module_name)

                    for obj in vars(module).values():
                        if isinstance(obj, TaskSpec) and id(obj) not in seen:
                            seen.add(id(obj))
                            specs.append(obj)

    return specs
