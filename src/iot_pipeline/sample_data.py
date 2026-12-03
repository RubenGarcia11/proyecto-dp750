"""Simulador de sensores IoT de una vivienda (librería del generador de datos).

Produce ficheros JSONL con el formato de un hub domótico: un registro por cambio
de estado (`entity_id`, `state` en texto, `attributes` con unidad y clase de
dispositivo, `last_changed`, `last_updated`) y un registro de sensores (nombre,
estancia, unidad). Tres lotes para la demo:
  * lote1 : carga inicial (7 días, 16 sensores)
  * lote2 : carga incremental (3 días nuevos + 6 h solapadas = duplicados +
            correcciones de valores + cambios de área/nombre + sensor nuevo)
  * lote3 : lote con errores (JSON corrupto, unavailable, fuera de rango,
            °F, entity_id inválido, timestamps nulos/futuros, schema drift,
            reinicio de contador de energía)

Sólo usa la librería estándar: lo usan `scripts/generar_datos.py` (en local o en
Databricks) y el notebook `10_cargar_datos_ejemplo`, que escribe directamente en el Volume.
"""
from __future__ import annotations

import json
import math
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

INICIO = datetime(2026, 11, 1, tzinfo=timezone.utc)
PASO_MIN = 10


@dataclass(frozen=True)
class Sensor:
    entity_id: str
    nombre: str
    device_class: str | None
    unidad: str | None
    state_class: str | None
    area: str


SENSORES = [
    Sensor("sensor.salon_temperatura", "Temperatura Salón", "temperature", "°C", "measurement", "salon"),
    Sensor("sensor.salon_humedad", "Humedad Salón", "humidity", "%", "measurement", "salon"),
    Sensor("sensor.salon_co2", "CO2 Salón", "carbon_dioxide", "ppm", "measurement", "salon"),
    Sensor("sensor.dormitorio_temperatura", "Temperatura Dormitorio", "temperature", "°C", "measurement", "dormitorio"),
    Sensor("sensor.dormitorio_humedad", "Humedad Dormitorio", "humidity", "%", "measurement", "dormitorio"),
    Sensor("sensor.cocina_temperatura", "Temperatura Cocina", "temperature", "°C", "measurement", "cocina"),
    Sensor("sensor.cocina_humedad", "Humedad Cocina", "humidity", "%", "measurement", "cocina"),
    Sensor("sensor.bano_humedad", "Humedad Baño", "humidity", "%", "measurement", "bano"),
    Sensor("sensor.exterior_temperatura", "Temperatura Exterior", "temperature", "°C", "measurement", "exterior"),
    Sensor("sensor.exterior_presion", "Presión Atmosférica", "pressure", "hPa", "measurement", "exterior"),
    Sensor("sensor.exterior_iluminancia", "Iluminancia Exterior", "illuminance", "lx", "measurement", "exterior"),
    Sensor("sensor.consumo_potencia", "Potencia Consumida", "power", "W", "measurement", "cuadro_electrico"),
    Sensor("sensor.consumo_energia", "Energía Consumida", "energy", "kWh", "total_increasing", "cuadro_electrico"),
    Sensor("sensor.lavadora_potencia", "Potencia Lavadora", "power", "W", "measurement", "lavadero"),
    Sensor("binary_sensor.puerta_entrada", "Puerta Entrada", "door", None, None, "recibidor"),
    Sensor("binary_sensor.salon_movimiento", "Movimiento Salón", "motion", None, None, "salon"),
]
SENSOR_NUEVO = Sensor("sensor.despacho_temperatura", "Temperatura Despacho", "temperature", "°C",
                      "measurement", "despacho")


# --------------------------------------------------------------------------- modelos de señal
def _hora_local(ts: datetime) -> float:
    return ((ts + timedelta(hours=1)).hour + ts.minute / 60)  # Europe/Madrid en invierno (UTC+1)


def _valor(sensor: Sensor, ts: datetime, rnd: random.Random) -> float:
    h = _hora_local(ts)
    diurno = math.sin((h - 9) / 24 * 2 * math.pi)           # máximo ~15h
    eid = sensor.entity_id
    if "exterior_temperatura" in eid:
        return round(9 + 5 * diurno + rnd.gauss(0, 0.4), 1)
    if sensor.device_class == "temperature":
        base = {"salon": 21.5, "dormitorio": 19.5, "cocina": 22.5, "despacho": 21.0}.get(sensor.area, 21)
        calefaccion = 1.2 if 7 <= h <= 23 else -0.8
        return round(base + calefaccion + 0.6 * diurno + rnd.gauss(0, 0.25), 1)
    if sensor.device_class == "humidity":
        base = {"bano": 62, "cocina": 55, "salon": 48, "dormitorio": 52}.get(sensor.area, 50)
        ducha = 20 if sensor.area == "bano" and (7.5 <= h <= 8.2 or 21 <= h <= 21.6) else 0
        return round(min(99, base + ducha - 4 * diurno + rnd.gauss(0, 1.5)), 1)
    if sensor.device_class == "carbon_dioxide":
        ocupado = 18 <= h <= 24 or 7 <= h <= 9
        return round((850 if ocupado else 520) + rnd.gauss(0, 40))
    if sensor.device_class == "pressure":
        return round(1016 + 6 * math.sin(ts.timestamp() / 86400 / 3) + rnd.gauss(0, 0.3), 1)
    if sensor.device_class == "illuminance":
        return round(max(0.0, 30000 * math.sin((h - 8) / 10 * math.pi)) if 8 <= h <= 18 else 0.0)
    if eid == "sensor.lavadora_potencia":
        return round(rnd.choice([0, 0, 0, 0, 1900, 450]) if 10 <= h <= 13 else 0.0, 1)
    if eid == "sensor.consumo_potencia":
        pico = 2500 if 13.5 <= h <= 15 or 20 <= h <= 22 else 0
        return round(180 + pico * rnd.random() + 300 * max(0, diurno) + rnd.gauss(0, 30), 1)
    raise ValueError(eid)


def _iso(ts: datetime) -> str:
    return ts.isoformat(timespec="microseconds")


def _estado(sensor: Sensor, state, ts: datetime, extraido: datetime, last_updated: datetime | None = None,
            nombre: str | None = None) -> dict:
    attrs = {"friendly_name": nombre or sensor.nombre}
    if sensor.unidad:
        attrs["unit_of_measurement"] = sensor.unidad
    if sensor.device_class:
        attrs["device_class"] = sensor.device_class
    if sensor.state_class:
        attrs["state_class"] = sensor.state_class
    return {"entity_id": sensor.entity_id, "state": str(state), "attributes": attrs,
            "last_changed": _iso(ts), "last_updated": _iso(last_updated or ts),
            "_extracted_at": _iso(extraido)}


def _entidad(sensor: Sensor, extraido: datetime, **cambios) -> dict:
    d = {"entity_id": sensor.entity_id, "friendly_name": sensor.nombre,
         "device_class": sensor.device_class, "unit_of_measurement": sensor.unidad,
         "state_class": sensor.state_class, "area": sensor.area,
         "domain": sensor.entity_id.split(".")[0], "_extracted_at": _iso(extraido)}
    d.update(cambios)
    return d


def serie(sensores: list[Sensor], desde: datetime, hasta: datetime, extraido: datetime,
          seed: int, energia_inicial: float = 1520.0) -> tuple[list[dict], float]:
    """Genera lecturas cada PASO_MIN minutos. Los binarios sólo emiten cambios."""
    rnd = random.Random(seed)
    filas: list[dict] = []
    energia = energia_inicial
    estado_bin: dict[str, str] = {}
    ts = desde
    while ts < hasta:
        potencia = None
        for s in sensores:
            if s.entity_id.startswith("binary_sensor"):
                h = _hora_local(ts)
                p = 0.25 if (s.device_class == "motion" and 7 <= h <= 23) else 0.03
                nuevo = "on" if rnd.random() < p else "off"
                if estado_bin.get(s.entity_id) != nuevo:
                    estado_bin[s.entity_id] = nuevo
                    filas.append(_estado(s, nuevo, ts + timedelta(seconds=rnd.randint(0, 590)), extraido))
                continue
            if s.entity_id == "sensor.consumo_energia":
                continue
            v = _valor(s, ts, rnd)
            if s.entity_id == "sensor.consumo_potencia":
                potencia = v
            jitter = timedelta(seconds=rnd.randint(0, 20), microseconds=rnd.randint(0, 999_999))
            filas.append(_estado(s, v, ts + jitter, extraido))
        energia_s = next((s for s in sensores if s.entity_id == "sensor.consumo_energia"), None)
        if energia_s is not None and potencia is not None:
            energia += potencia * PASO_MIN / 60 / 1000
            filas.append(_estado(energia_s, round(energia, 3), ts + timedelta(seconds=30), extraido))
        ts += timedelta(minutes=PASO_MIN)
    return filas, energia


# --------------------------------------------------------------------------- escritura
def _escribir(base: Path, dataset: str, nombre: str, filas: list[dict], por_dia: bool = True) -> list[Path]:
    """Escribe JSONL en landing/<dataset>/AAAA/MM/DD/<nombre>_AAAAMMDD.jsonl
    (escritura atómica: .tmp + rename para que Auto Loader nunca lea ficheros a medias)."""
    grupos: dict[str, list[str]] = {}
    for f in filas:
        clave = (f.get("last_changed") or f.get("_extracted_at") or "1970-01-01")[:10] if por_dia else "x"
        linea = f if isinstance(f, str) else json.dumps(f, ensure_ascii=False)
        grupos.setdefault(clave, []).append(linea)
    rutas = []
    for clave, lineas in sorted(grupos.items()):
        dia = clave if por_dia else (filas[0].get("_extracted_at", "")[:10] if isinstance(filas[0], dict) else "")
        sub = base / dataset / dia.replace("-", "/") if dia else base / dataset
        sub.mkdir(parents=True, exist_ok=True)
        destino = sub / f"{nombre}_{dia.replace('-', '')}.jsonl"
        tmp = sub / f".{destino.name}.tmp"
        tmp.write_text("\n".join(lineas) + "\n", encoding="utf-8")
        tmp.replace(destino)
        rutas.append(destino)
    return rutas


def generar_lote(n: int, destino: str | Path) -> dict[str, int]:
    """Genera el lote `n` (1, 2 o 3) en `destino` (raíz de landing)."""
    base = Path(destino)
    if n == 1:
        extraido = INICIO + timedelta(days=7, minutes=5)
        estados, _ = serie(SENSORES, INICIO, INICIO + timedelta(days=7), extraido, seed=1)
        entidades = [_entidad(s, INICIO) for s in SENSORES]
    elif n == 2:
        extraido = INICIO + timedelta(days=10, minutes=5)
        # Se regeneran las 6 h finales del lote 1 con la MISMA semilla para producir
        # duplicados exactos (el generador solapa ventanas para no perder datos).
        estados_l1, energia = serie(SENSORES, INICIO, INICIO + timedelta(days=7), extraido, seed=1)
        corte = _iso(INICIO + timedelta(days=7) - timedelta(hours=6))
        solape = [e for e in estados_l1 if e["last_changed"] >= corte]
        nuevos, _ = serie(SENSORES + [SENSOR_NUEVO], INICIO + timedelta(days=7),
                          INICIO + timedelta(days=10), extraido, seed=2, energia_inicial=energia)
        # 25 correcciones: misma clave (entity_id, last_changed), valor distinto y last_updated posterior
        rnd = random.Random(22)
        corregibles = [e for e in solape if e["entity_id"] == "sensor.salon_temperatura"][:25]
        correcciones = []
        for e in corregibles:
            c = json.loads(json.dumps(e))
            c["state"] = str(round(float(e["state"]) + rnd.choice([-0.3, 0.2, 0.4]), 1))
            c["last_updated"] = _iso(datetime.fromisoformat(e["last_updated"]) + timedelta(minutes=2))
            correcciones.append(c)
        estados = solape + correcciones + nuevos
        snap = INICIO + timedelta(days=8)
        entidades = []
        for s in SENSORES + [SENSOR_NUEVO]:
            cambios = {}
            if s.entity_id == "sensor.dormitorio_temperatura":
                cambios["area"] = "dormitorio_principal"        # cambio de área -> SCD2
            if s.entity_id == "sensor.salon_co2":
                cambios["friendly_name"] = "Calidad Aire Salón"  # renombrado -> SCD2
            entidades.append(_entidad(s, snap, **cambios))
    elif n == 3:
        return _generar_lote_erroneo(base)
    else:
        raise ValueError("Lote debe ser 1, 2 o 3")

    rutas = _escribir(base, "estados", f"estados_lote{n}", estados)
    _escribir(base, "entidades", f"entidades_lote{n}", entidades, por_dia=False)
    return {"estados": len(estados), "entidades": len(entidades), "ficheros": len(rutas) + 1}


def _generar_lote_erroneo(base: Path) -> dict[str, int]:
    dia = INICIO + timedelta(days=10)
    extraido = dia + timedelta(days=1, minutes=5)
    sens = {s.entity_id: s for s in SENSORES}
    buenos, _ = serie([sens["sensor.salon_temperatura"], sens["sensor.salon_humedad"]],
                      dia, dia + timedelta(hours=6), extraido, seed=3)
    t = lambda m: dia + timedelta(minutes=m)  # noqa: E731
    temp, hum, ener = (sens["sensor.salon_temperatura"], sens["sensor.salon_humedad"],
                       sens["sensor.consumo_energia"])
    fahrenheit = Sensor("sensor.exterior_temperatura_f", "Temperatura Exterior (°F)", "temperature",
                        "°F", "measurement", "exterior")
    malos = [
        _estado(temp, "unavailable", t(401), extraido),                       # R04
        _estado(temp, "unknown", t(402), extraido),                           # R04
        _estado(temp, "150.0", t(403), extraido),                             # R06 fuera de rango
        _estado(hum, "120", t(404), extraido),                                # R06 fuera de rango
        _estado(hum, "humedo", t(405), extraido),                             # R05 no numérico
        {**_estado(temp, "21.0", t(406), extraido), "entity_id": "Sensor Malo"},  # R02
        {**_estado(temp, "21.0", t(407), extraido), "last_changed": None},    # R03 nulo
        _estado(temp, "21.0", datetime(2030, 1, 1, tzinfo=timezone.utc), extraido),  # R03 futuro
        _estado(fahrenheit, "48.2", t(410), extraido),                        # válido: °F -> 9 °C
        _estado(fahrenheit, "51.8", t(420), extraido),
        # schema drift: campo nuevo a nivel raíz -> _rescued_data (no se rechaza)
        {**_estado(temp, "21.3", t(430), extraido), "context": {"id": "01JXYZ", "user_id": None}},
        # reinicio de contador de energía (sustitución del medidor): el contador
        # vuelve a ~0 tras el último valor del lote 2 (~1640 kWh)
        _estado(ener, "0.150", t(450), extraido),
        _estado(ener, "0.420", t(460), extraido),
    ]
    corruptas = [
        '{"entity_id": "sensor.salon_temperatura", "state": "21.4", "last_changed": ',   # truncada
        "esto no es json",
        '{"entity_id": "sensor.salon_humedad" "state": "50"}',                          # falta coma
    ]
    lineas = [json.dumps(f, ensure_ascii=False) for f in buenos + malos] + corruptas
    sub = base / "estados" / dia.strftime("%Y/%m/%d")
    sub.mkdir(parents=True, exist_ok=True)
    destino = sub / "estados_lote3_erroneo.jsonl"
    tmp = sub / f".{destino.name}.tmp"
    tmp.write_text("\n".join(lineas) + "\n", encoding="utf-8")
    tmp.replace(destino)
    ent = [_entidad(fahrenheit, extraido), '{"entity_id": "sensor.roto", "friendly_name": ']
    _escribir(base, "entidades", "entidades_lote3", ent, por_dia=False)
    return {"estados": len(lineas), "entidades": len(ent), "ficheros": 2,
            "esperado_rechazados": 8 + len(corruptas)}
