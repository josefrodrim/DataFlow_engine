"""Load and validate YAML configuration files with ``${variable}`` interpolation."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError

from dataflow.config.models import PipelineConfig
from dataflow.exceptions import ConfigError

_VARIABLE = re.compile(r"\$\{((?:env\.)?[A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")
_ENV_PREFIX = "env."


def _interpolate(value: Any, variables: Mapping[str, str], path: str = "") -> Any:
    """Replace ``${name}`` / ``${name:-default}`` in every string of ``value``.

    ``$${name}`` escapes interpolation and yields the literal ``${name}``.
    """
    if isinstance(value, str):
        placeholder = "\x00ESCAPED\x00"
        text = value.replace("$${", placeholder)

        def replace(match: re.Match[str]) -> str:
            name, default = match.group(1), match.group(2)
            if name in variables:
                return variables[name]
            if default is not None:
                return default
            raise ConfigError(
                f"Undefined variable ${{{name}}} at {path or '<root>'}",
                details={"variable": name, "location": path},
            )

        return _VARIABLE.sub(replace, text).replace(placeholder, "${")
    if isinstance(value, dict):
        return {
            k: _interpolate(v, variables, f"{path}.{k}" if path else str(k))
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [_interpolate(v, variables, f"{path}[{i}]") for i, v in enumerate(value)]
    return value


def _format_validation_error(error: ValidationError) -> str:
    lines = []
    for item in error.errors():
        location = ".".join(str(part) for part in item["loc"]) or "<root>"
        lines.append(f"  - {location}: {item['msg']}")
    return "\n".join(lines)


def _normalize_keys(value: Any) -> Any:
    """Undo YAML 1.1 boolean coercion of mapping keys (``on:`` -> ``True``)."""
    if isinstance(value, dict):
        fixed: dict[Any, Any] = {}
        for key, item in value.items():
            name = "on" if key is True else "off" if key is False else key
            fixed[name] = _normalize_keys(item)
        return fixed
    if isinstance(value, list):
        return [_normalize_keys(v) for v in value]
    return value


def load_yaml(path: str | Path) -> dict[str, Any]:
    """Parse a YAML file into a mapping, raising :class:`ConfigError` on failure."""
    file_path = Path(path)
    if not file_path.is_file():
        raise ConfigError(f"Configuration file not found: {file_path}", details={"path": str(path)})
    try:
        data = yaml.safe_load(file_path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ConfigError(
            f"Invalid YAML in {file_path}: {exc}", details={"path": str(path)}
        ) from exc
    except UnicodeDecodeError as exc:
        raise ConfigError(f"Configuration file is not UTF-8: {file_path}") from exc
    data = _normalize_keys(data)
    if not isinstance(data, dict):
        raise ConfigError(
            f"Top level of {file_path} must be a mapping", details={"path": str(path)}
        )
    return data


def parse_pipeline(
    data: Mapping[str, Any],
    variables: Mapping[str, str] | None = None,
    *,
    source: str = "<pipeline>",
    allow_env: bool = True,
) -> PipelineConfig:
    """Validate a pipeline mapping. ``variables`` override those declared in the file.

    Environment variables are available as ``${env.NAME}`` unless ``allow_env`` is
    False (the REST API disables them so requests cannot read server environment).
    """
    raw = _normalize_keys(dict(data))
    declared = raw.get("variables") or {}
    if not isinstance(declared, dict):
        raise ConfigError("'variables' must be a mapping")
    merged: dict[str, str] = {str(k): str(v) for k, v in declared.items()}
    merged.update({str(k): str(v) for k, v in (variables or {}).items()})
    env_vars = {f"{_ENV_PREFIX}{k}": v for k, v in os.environ.items()} if allow_env else {}
    lookup = {**env_vars, **merged}
    resolved = _interpolate({k: v for k, v in raw.items() if k != "variables"}, lookup)
    resolved["variables"] = merged
    try:
        return PipelineConfig.model_validate(resolved)
    except ValidationError as exc:
        raise ConfigError(
            f"Invalid pipeline configuration in {source}:\n{_format_validation_error(exc)}",
            details={"errors": exc.errors(include_url=False, include_context=False)},
        ) from exc


def load_pipeline(
    path: str | Path,
    variables: Mapping[str, str] | None = None,
    *,
    allow_env: bool = True,
) -> PipelineConfig:
    """Load and validate a pipeline YAML file."""
    return parse_pipeline(load_yaml(path), variables, source=str(path), allow_env=allow_env)
