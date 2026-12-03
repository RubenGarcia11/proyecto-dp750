"""Configuración del pipeline separada del código (Bloque H).

Los valores por defecto están en `config/databricks.json`; los notebooks
permiten sobrescribir el catálogo con un parámetro del job (p.ej. para
ejecutar el mismo pipeline en un catálogo de pruebas `iot_hogar_dev`).
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

DEFAULT_CONFIG = Path(__file__).resolve().parents[2] / "config" / "databricks.json"


@dataclass(frozen=True)
class Settings:
    env: str
    catalog: str
    landing_path: str
    checkpoint_path: str
    schemas: dict = field(default_factory=lambda: {
        "bronze": "bronze", "silver": "silver", "gold": "gold", "ops": "ops"})
    timezone: str = "Europe/Madrid"
    # En Databricks: True. En pruebas locales (pyspark + delta-spark): False ->
    # no se crean catálogo/volúmenes y bronze usa el lector JSON de Spark en vez de Auto Loader.
    unity_catalog: bool = True
    autoloader: bool = True

    # ---- helpers de nombres (convención catalogo.capa.tabla) ----
    def fqn(self, layer: str, table: str) -> str:
        return f"{self.catalog}.{self.schemas[layer]}.{table}"

    def schema_fqn(self, layer: str) -> str:
        return f"{self.catalog}.{self.schemas[layer]}"

    def landing(self, dataset: str) -> str:
        return f"{self.landing_path.rstrip('/')}/{dataset}"

    def checkpoint(self, name: str) -> str:
        return f"{self.checkpoint_path.rstrip('/')}/{name}"


def load_settings(path: str | os.PathLike | None = None, catalog: str | None = None) -> Settings:
    """Carga la configuración desde JSON. Si se cambia el catálogo, las rutas de
    los Volumes se recalculan para apuntar a ese catálogo."""
    cfg_path = Path(path or os.environ.get("PIPELINE_CONFIG", DEFAULT_CONFIG))
    data = json.loads(cfg_path.read_text(encoding="utf-8"))
    if catalog and catalog != data["catalog"]:
        for key in ("landing_path", "checkpoint_path"):
            data[key] = data[key].replace(f"/Volumes/{data['catalog']}/", f"/Volumes/{catalog}/")
        data["catalog"] = catalog
    return Settings(**data)
