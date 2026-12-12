"""Escritores da landing zone: pasta local (dev/testes) ou Volume do Unity Catalog (prod)."""

from __future__ import annotations

import io
from pathlib import Path
from typing import Protocol


class LandingWriter(Protocol):
    def write_text(self, relative_path: str, content: str) -> str: ...
    def read_text(self, relative_path: str) -> str | None: ...


class LocalWriter:
    def __init__(self, root: str | Path):
        self.root = Path(root)

    def write_text(self, relative_path: str, content: str) -> str:
        path = self.root / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return str(path)

    def read_text(self, relative_path: str) -> str | None:
        path = self.root / relative_path
        return path.read_text(encoding="utf-8") if path.exists() else None


class VolumeWriter:
    """Grava em /Volumes/<catalog>/<schema>/<volume>/ pela Files API do Databricks.

    A autenticação vem das variáveis de ambiente padrão (DATABRICKS_HOST, DATABRICKS_TOKEN
    ou OAuth M2M).
    """

    def __init__(self, volume_path: str, client=None):
        if not volume_path.startswith("/Volumes/"):
            raise ValueError("volume_path deve ter o formato /Volumes/<catalog>/<schema>/<volume>")
        self.root = volume_path.rstrip("/")
        if client is None:
            from databricks.sdk import WorkspaceClient

            client = WorkspaceClient()
        self.client = client

    def write_text(self, relative_path: str, content: str) -> str:
        path = f"{self.root}/{relative_path}"
        self.client.files.upload(path, io.BytesIO(content.encode("utf-8")), overwrite=True)
        return path

    def read_text(self, relative_path: str) -> str | None:
        from databricks.sdk.errors import NotFound

        try:
            resp = self.client.files.download(f"{self.root}/{relative_path}")
        except NotFound:
            return None
        return resp.contents.read().decode("utf-8")
