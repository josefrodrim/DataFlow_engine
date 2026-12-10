"""Workspace sandboxing.

A :class:`Workspace` confines file access to a root directory. It is used by the REST
API (and optionally by pipelines) to prevent path traversal and symlink escapes.
"""

from __future__ import annotations

from pathlib import Path

from dataflow.exceptions import WorkspaceAccessError


class Workspace:
    """A directory that bounds every file path the framework may touch."""

    def __init__(self, root: str | Path) -> None:
        root_path = Path(root).expanduser().resolve()
        if not root_path.is_dir():
            raise WorkspaceAccessError(
                f"Workspace root does not exist or is not a directory: {root_path}",
                details={"root": str(root_path)},
            )
        self.root = root_path

    def resolve(self, path: str | Path, *, must_exist: bool = False) -> Path:
        """Resolve ``path`` relative to the root and ensure it stays inside it.

        Absolute paths are accepted only when they point inside the workspace.
        Symlinks are resolved before the containment check.
        """
        raw = Path(path).expanduser()
        if "\x00" in str(raw):
            raise WorkspaceAccessError("Path contains a null byte", details={"path": str(path)})
        candidate = raw if raw.is_absolute() else self.root / raw
        resolved = candidate.resolve()
        if not resolved.is_relative_to(self.root):
            raise WorkspaceAccessError(
                "Path escapes the configured workspace",
                details={"path": str(path), "workspace": str(self.root)},
            )
        if must_exist and not resolved.exists():
            raise WorkspaceAccessError(
                f"Path does not exist in workspace: {path}", details={"path": str(path)}
            )
        return resolved

    def relative(self, path: Path) -> str:
        """Return ``path`` relative to the workspace root as a POSIX string."""
        return path.resolve().relative_to(self.root).as_posix()

    def __repr__(self) -> str:
        return f"Workspace(root={str(self.root)!r})"
