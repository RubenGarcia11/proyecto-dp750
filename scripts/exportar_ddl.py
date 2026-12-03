"""Exporta a sql/01_catalogo_y_tablas.sql el DDL que ejecuta `tables.create_all`
(fuente única de verdad: src/iot_pipeline/tables.py).

    python scripts/exportar_ddl.py
"""
import sys
import textwrap
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from iot_pipeline.config import load_settings  # noqa: E402
from iot_pipeline.tables import SCHEMA_COMMENTS, VOLUMES, table_ddls, view_ddls  # noqa: E402

s = load_settings(ROOT / "config" / "databricks.json")
out = ["-- Generado por scripts/exportar_ddl.py a partir de src/iot_pipeline/tables.py. No editar a mano.",
       "-- Organización: <catalogo>.<capa>.<entidad>. Todas las tablas son Delta *managed*.", "",
       f"CREATE CATALOG IF NOT EXISTS {s.catalog} COMMENT 'Proyecto DP-750: sensores IoT';", ""]
for layer, comment in SCHEMA_COMMENTS.items():
    out.append(f"CREATE SCHEMA IF NOT EXISTS {s.schema_fqn(layer)} COMMENT '{comment}';")
out.append("")
for (layer, name), comment in VOLUMES.items():
    out.append(f"CREATE VOLUME IF NOT EXISTS {s.schema_fqn(layer)}.{name} COMMENT '{comment}';")
for ddl in {**table_ddls(s), **view_ddls(s)}.values():
    out += ["", textwrap.dedent(ddl).strip() + ";"]
(ROOT / "sql" / "01_catalogo_y_tablas.sql").write_text("\n".join(out) + "\n", encoding="utf-8")
print("sql/01_catalogo_y_tablas.sql actualizado")
