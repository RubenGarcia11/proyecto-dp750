"""Generador de datos de sensores IoT para el pipeline.

Simula una vivienda con 16 sensores (temperatura, humedad, CO2, presión,
iluminancia, potencia, energía, puerta y movimiento) y escribe ficheros JSONL en
la estructura que ingiere Auto Loader:

    <destino>/estados/AAAA/MM/DD/*.jsonl     cambios de estado de los sensores
    <destino>/entidades/AAAA/MM/DD/*.jsonl   registro de sensores (nombre, estancia, unidad)

Lotes:
    1  carga inicial: 7 días, ~14.400 lecturas
    2  carga incremental: 3 días nuevos + 6 h solapadas (duplicados) + 25 correcciones
       + cambio de estancia / renombrado / sensor nuevo (SCD2)
    3  lote con errores: JSON corrupto, unavailable, fuera de rango, °F, entity_id
       inválido, fechas nulas o futuras, campo inesperado y reinicio de contador

Uso en local:
    python scripts/generar_datos.py --lote 1                  # -> data/landing
    python scripts/generar_datos.py --lote todos --destino /tmp/landing

Uso en Databricks (tarea Python o celda %run/%sh): por defecto escribe en el Volume
    python scripts/generar_datos.py --lote 2 --catalog iot_hogar
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from iot_pipeline.sample_data import generar_lote  # noqa: E402


def destino_por_defecto(catalog: str) -> str:
    if "DATABRICKS_RUNTIME_VERSION" in os.environ:
        return f"/Volumes/{catalog}/bronze/landing"
    return str(ROOT / "data" / "landing")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--lote", choices=["1", "2", "3", "todos"], required=True)
    ap.add_argument("--destino", help="Carpeta raíz de landing (por defecto data/landing o el Volume)")
    ap.add_argument("--catalog", default="iot_hogar", help="Catálogo (sólo para el destino por defecto en Databricks)")
    args = ap.parse_args(argv)

    destino = args.destino or destino_por_defecto(args.catalog)
    lotes = [1, 2, 3] if args.lote == "todos" else [int(args.lote)]
    for n in lotes:
        info = generar_lote(n, destino)
        print(json.dumps({"lote": n, "destino": destino, **info}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
