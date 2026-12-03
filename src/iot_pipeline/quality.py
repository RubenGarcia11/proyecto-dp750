"""Reglas de calidad y normalización de lecturas (Bloque E).

Cada regla es una expresión booleana que vale TRUE cuando el registro es válido.
Un registro que incumple al menos una regla va a `silver.lecturas_rechazadas`
con la lista de motivos; el resto sigue hacia `silver.lecturas`.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Rangos físicamente plausibles por magnitud, en unidades normalizadas.
RANGOS_FISICOS: dict[str, tuple[float | None, float | None]] = {
    "temperature": (-40.0, 85.0),      # °C
    "humidity": (0.0, 100.0),          # %
    "battery": (0.0, 100.0),           # %
    "power": (0.0, 25_000.0),          # W (instalación doméstica)
    "energy": (0.0, None),             # kWh (contador acumulado)
    "pressure": (870.0, 1085.0),       # hPa
    "carbon_dioxide": (250.0, 10_000.0),  # ppm
    "illuminance": (0.0, 200_000.0),   # lx
    "voltage": (0.0, 400.0),           # V
}

ESTADOS_NO_DISPONIBLES = ["unavailable", "unknown", "none", "null", ""]

# Conversión de unidades -> (unidad destino, factor, offset)  valor_dest = valor*factor + offset
CONVERSIONES: dict[str, tuple[str, float, float]] = {
    "°F": ("°C", 5.0 / 9.0, -32.0 * 5.0 / 9.0),
    "K": ("°C", 1.0, -273.15),
    "kW": ("W", 1000.0, 0.0),
    "Wh": ("kWh", 0.001, 0.0),
    "MWh": ("kWh", 1000.0, 0.0),
    "mbar": ("hPa", 1.0, 0.0),
    "Pa": ("hPa", 0.01, 0.0),
}

TS_MIN = "2015-01-01 00:00:00"


def _attr(name: str) -> Column:
    return F.get_json_object(F.col("attributes"), f"$.{name}")


def parse_estados(df: DataFrame) -> DataFrame:
    """Tipado y extracción de atributos sobre el esquema bronze (sin filtrar)."""
    estado = F.lower(F.trim(F.col("state")))
    dominio = F.split(F.col("entity_id"), r"\.").getItem(0)
    valor_num = F.expr("try_cast(state AS DOUBLE)")
    valor_bin = (F.when(estado.isin("on", "open", "detected", "home"), F.lit(1.0))
                  .when(estado.isin("off", "closed", "clear", "not_home"), F.lit(0.0)))
    return (
        df.withColumn("dominio", dominio)
        .withColumn("ts", F.expr("try_cast(last_changed AS TIMESTAMP)"))
        .withColumn("last_updated_ts", F.expr("try_cast(last_updated AS TIMESTAMP)"))
        .withColumn("unidad_original", _attr("unit_of_measurement"))
        .withColumn("magnitud", F.coalesce(_attr("device_class"),
                                           F.when(dominio == "binary_sensor", F.lit("binary"))))
        .withColumn("estado_norm", estado)
        .withColumn("valor_raw",
                    F.when(dominio == "binary_sensor", valor_bin).otherwise(valor_num))
    )


def normalizar_unidades(df: DataFrame) -> DataFrame:
    """Convierte a unidades canónicas (°F→°C, kW→W, Wh→kWh...)."""
    unidad = F.col("unidad_original")
    valor = F.col("valor_raw")
    unidad_dest = unidad
    valor_dest = valor
    for origen, (destino, factor, offset) in CONVERSIONES.items():
        unidad_dest = F.when(unidad == origen, F.lit(destino)).otherwise(unidad_dest)
        valor_dest = F.when(unidad == origen, valor * F.lit(factor) + F.lit(offset)).otherwise(valor_dest)
    return df.withColumn("unidad", unidad_dest).withColumn("valor", F.round(valor_dest, 4))


def _rango_ok() -> Column:
    cond = F.lit(True)
    magnitud = F.col("magnitud")
    for mag, (lo, hi) in RANGOS_FISICOS.items():
        ok = F.lit(True)
        if lo is not None:
            ok = ok & (F.col("valor") >= lo)
        if hi is not None:
            ok = ok & (F.col("valor") <= hi)
        cond = F.when(magnitud == mag, ok).otherwise(cond)
    # Sin valor no se evalúa el rango (ese caso ya lo cubre R05_valor_numerico)
    return F.when(F.col("valor").isNull(), F.lit(True)).otherwise(cond)


def reglas() -> dict[str, Column]:
    """Reglas de calidad. TRUE = cumple."""
    return {
        "R01_json_valido": F.col("_corrupt_record").isNull(),
        "R02_entity_id_valido": F.col("entity_id").rlike(r"^[a-z_]+\.[a-z0-9_]+$"),
        "R03_timestamp_valido": F.col("ts").isNotNull()
            & (F.col("ts") >= F.lit(TS_MIN).cast("timestamp"))
            & (F.col("ts") <= F.current_timestamp() + F.expr("INTERVAL 1 HOUR")),
        "R04_estado_disponible": F.col("estado_norm").isNotNull()
            & ~F.col("estado_norm").isin(ESTADOS_NO_DISPONIBLES),
        "R05_valor_numerico": F.col("valor").isNotNull(),
        "R06_rango_fisico": _rango_ok(),
    }


def aplicar_reglas(df: DataFrame) -> DataFrame:
    """Añade `motivos` (array de reglas incumplidas) y `es_valido`.
    Un NULL en una condición cuenta como incumplimiento."""
    fallos = [F.when(~F.coalesce(cond, F.lit(False)), F.lit(nombre)) for nombre, cond in reglas().items()]
    return (
        df.withColumn("motivos", F.filter(F.array(*fallos), lambda x: x.isNotNull()))
        .withColumn("es_valido", F.size("motivos") == 0)
    )


def preparar(df: DataFrame) -> DataFrame:
    """bronze -> parse -> normaliza -> valida."""
    return aplicar_reglas(normalizar_unidades(parse_estados(df)))


def conteo_por_regla(df_validado: DataFrame) -> dict[str, int]:
    rows = (df_validado.select(F.explode("motivos").alias("regla"))
            .groupBy("regla").count().collect())
    return {r["regla"]: int(r["count"]) for r in rows}
