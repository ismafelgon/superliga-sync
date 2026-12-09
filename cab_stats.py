#!/usr/bin/env python3
"""
Sincroniza partidos, jugadores, directores técnicos, estadísticas PFSY y jugadas de anotación en Supabase.
Soporta múltiples torneos ('superliga' y 'primera_a') con ambos calendarios embebidos
en el código (admite tanto nombres completos como abreviaciones en los cruces).

  pip install supabase requests

  Antes de correrlo (PowerShell):
    $env:SUPABASE_SECRET_KEY="tu_clave"

  python cab_stats.py                    # Sincroniza Superliga y Primera A (en vivo primero)
  python cab_stats.py --liga primera_a   # Sincroniza Primera A
  python cab_stats.py --liga todas       # Sincroniza Superliga y Primera A
  python cab_stats.py --vivo             # Bucle cada 30s para partidos en curso (ambos torneos)
  python cab_stats.py --vivo --esperar   # Sigue vigilando aunque aún no haya empezado ninguno
  python cab_stats.py --forzar
  python cab_stats.py 123456 --liga primera_a
"""
import hashlib
import json
import os
import re
import sys
import threading
import time
import unicodedata
import uuid
from datetime import datetime, timezone, timedelta
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from supabase import create_client, Client

SUPABASE_URL = "https://azcaadnopzthgwnqwolt.supabase.co"
SUPABASE_SECRET_KEY = os.environ.get("SUPABASE_SECRET_KEY", "")

ABREVIACIONES_EQUIPOS = {
    "ALB": "alba maciel",
    "ALU": "alumni",
    "ATA": "atalaya",
    "ASC": "atlantic sportsmen club",
    "CAL": "calzada",
    "CAO": "caova",
    "MAC": "club maciel",
    "ECH": "echesortu",
    "TAL": "el tala",
    "CAF": "fisherton",
    "GER": "gimnasia y esgrima rosario",
    "GRB": 'gimnasia y esgrima rosario "b"',
    "LIB": "libertad rosario",
    "LRE": "los rosarinos estudiantil",
    "PSM": "municipalidad de puerto san martin",
    "NSA": "nautico sportivo avellaneda",
    "NOB": "newell's old boys",
    "PAG": "paganini alumni",
    "CAP": "provincial rosario",
    "RED": "red star",
    "REG": "regatas rosario",
    "ROS": "rosario central",
    "SAL": "saladillo",
    "STE": "san telmo",
    "SPA": "sportivo america",
    "SPF": "sportivo federal",
    "SPU": "sportsmen unidos",
    "TAS": "talleres arroyo seco",
    "TRP": "talleres r.p.b.",
    "CAT": "temperley",
    "TIR": "tiro suizo",
    "UAS": "union arroyo seco",
    "USR": "union sionista",
    "UYP": "union y progreso",
}

ALIAS_SLUGS_EQUIPOS = {
    "puerto_san_martin": "municipalidad_de_puerto_san_martin",
    "m_puerto_san_martin": "municipalidad_de_puerto_san_martin",
    "munic_puerto_san_martin": "municipalidad_de_puerto_san_martin",
    "municipalidad_puerto_san_martin": "municipalidad_de_puerto_san_martin",
    "psm": "municipalidad_de_puerto_san_martin",
}

JORNADAS_SUPERLIGA = {
  "1": ["atlantic sportsmen club vs alumni", "sportivo america vs sportsmen unidos", "union arroyo seco vs tiro suizo", "atalaya vs regatas rosario", "temperley vs rosario central", "nautico sportivo avellaneda vs gimnasia y esgrima rosario", "el tala vs caova", "provincial rosario vs union y progreso"],
  "2": ["regatas rosario vs provincial rosario", "alumni vs union arroyo seco", "union y progreso vs el tala", "caova vs atlantic sportsmen club", "rosario central vs atalaya", "tiro suizo vs sportsmen unidos", "gimnasia y esgrima rosario vs temperley", "nautico sportivo avellaneda vs sportivo america"],
  "3": ["union arroyo seco vs caova", "sportivo america vs tiro suizo", "el tala vs regatas rosario", "provincial rosario vs rosario central", "atlantic sportsmen club vs union y progreso", "atalaya vs gimnasia y esgrima rosario", "temperley vs nautico sportivo avellaneda", "sportsmen unidos vs alumni"],
  "4": ["regatas rosario vs atlantic sportsmen club", "caova vs sportsmen unidos", "union y progreso vs union arroyo seco", "provincial rosario vs gimnasia y esgrima rosario", "rosario central vs el tala", "alumni vs tiro suizo", "temperley vs sportivo america", "nautico sportivo avellaneda vs atalaya"],
  "5": ["sportivo america vs alumni", "provincial rosario vs nautico sportivo avellaneda", "atalaya vs temperley", "union arroyo seco vs regatas rosario", "atlantic sportsmen club vs rosario central", "tiro suizo vs caova", "el tala vs gimnasia y esgrima rosario", "sportsmen unidos vs union y progreso"],
  "6": ["temperley vs provincial rosario", "caova vs alumni", "rosario central vs union arroyo seco", "atalaya vs sportivo america", "regatas rosario vs sportsmen unidos", "nautico sportivo avellaneda vs el tala", "union y progreso vs tiro suizo", "gimnasia y esgrima rosario vs atlantic sportsmen club"],
  "7": ["tiro suizo vs regatas rosario", "sportivo america vs caova", "atlantic sportsmen club vs nautico sportivo avellaneda", "provincial rosario vs atalaya", "sportsmen unidos vs rosario central", "union arroyo seco vs gimnasia y esgrima rosario", "el tala vs temperley", "alumni vs union y progreso"],
  "8": ["regatas rosario vs alumni", "atalaya vs el tala", "gimnasia y esgrima rosario vs sportsmen unidos", "rosario central vs tiro suizo", "temperley vs atlantic sportsmen club", "nautico sportivo avellaneda vs union arroyo seco", "provincial rosario vs sportivo america", "union y progreso vs caova"],
  "9": ["sportsmen unidos vs nautico sportivo avellaneda", "sportivo america vs union y progreso", "alumni vs rosario central", "tiro suizo vs gimnasia y esgrima rosario", "union arroyo seco vs temperley", "atlantic sportsmen club vs atalaya", "el tala vs provincial rosario", "caova vs regatas rosario"],
  "10": ["el tala vs sportivo america", "atalaya vs union arroyo seco", "nautico sportivo avellaneda vs tiro suizo", "gimnasia y esgrima rosario vs alumni", "rosario central vs caova", "provincial rosario vs atlantic sportsmen club", "temperley vs sportsmen unidos", "regatas rosario vs union y progreso"],
  "11": ["sportivo america vs regatas rosario", "union y progreso vs rosario central", "alumni vs nautico sportivo avellaneda", "tiro suizo vs temperley", "union arroyo seco vs provincial rosario", "atlantic sportsmen club vs el tala", "caova vs gimnasia y esgrima rosario", "sportsmen unidos vs atalaya"],
  "12": ["atlantic sportsmen club vs sportivo america", "el tala vs union arroyo seco", "atalaya vs tiro suizo", "nautico sportivo avellaneda vs caova", "gimnasia y esgrima rosario vs union y progreso", "rosario central vs regatas rosario", "provincial rosario vs sportsmen unidos", "temperley vs alumni"],
  "13": ["sportsmen unidos vs el tala", "sportivo america vs rosario central", "union y progreso vs nautico sportivo avellaneda", "alumni vs atalaya", "tiro suizo vs provincial rosario", "union arroyo seco vs atlantic sportsmen club", "regatas rosario vs gimnasia y esgrima rosario", "caova vs temperley"],
  "14": ["union arroyo seco vs sportivo america", "atlantic sportsmen club vs sportsmen unidos", "el tala vs tiro suizo", "atalaya vs caova", "nautico sportivo avellaneda vs regatas rosario", "gimnasia y esgrima rosario vs rosario central", "provincial rosario vs alumni", "temperley vs union y progreso"],
  "15": ["sportivo america vs gimnasia y esgrima rosario", "rosario central vs nautico sportivo avellaneda", "union y progreso vs atalaya", "alumni vs el tala", "tiro suizo vs atlantic sportsmen club", "temperley vs regatas rosario", "caova vs provincial rosario", "sportsmen unidos vs union arroyo seco"],
  "16": ["alumni vs atlantic sportsmen club", "sportsmen unidos vs sportivo america", "tiro suizo vs union arroyo seco", "regatas rosario vs atalaya", "rosario central vs temperley", "gimnasia y esgrima rosario vs nautico sportivo avellaneda", "caova vs el tala", "union y progreso vs provincial rosario"],
  "17": ["provincial rosario vs regatas rosario", "union arroyo seco vs alumni", "el tala vs union y progreso", "atlantic sportsmen club vs caova", "atalaya vs rosario central", "sportsmen unidos vs tiro suizo", "temperley vs gimnasia y esgrima rosario", "sportivo america vs nautico sportivo avellaneda"],
  "18": ["caova vs union arroyo seco", "tiro suizo vs sportivo america", "regatas rosario vs el tala", "rosario central vs provincial rosario", "union y progreso vs atlantic sportsmen club", "gimnasia y esgrima rosario vs atalaya", "nautico sportivo avellaneda vs temperley", "alumni vs sportsmen unidos"],
  "19": ["atlantic sportsmen club vs regatas rosario", "sportsmen unidos vs caova", "union arroyo seco vs union y progreso", "gimnasia y esgrima rosario vs provincial rosario", "el tala vs rosario central", "tiro suizo vs alumni", "sportivo america vs temperley", "atalaya vs nautico sportivo avellaneda"],
  "20": ["alumni vs sportivo america", "nautico sportivo avellaneda vs provincial rosario", "temperley vs atalaya", "regatas rosario vs union arroyo seco", "rosario central vs atlantic sportsmen club", "caova vs tiro suizo", "gimnasia y esgrima rosario vs el tala", "union y progreso vs sportsmen unidos"],
  "21": ["provincial rosario vs temperley", "alumni vs caova", "union arroyo seco vs rosario central", "sportivo america vs atalaya", "sportsmen unidos vs regatas rosario", "el tala vs nautico sportivo avellaneda", "tiro suizo vs union y progreso", "atlantic sportsmen club vs gimnasia y esgrima rosario"],
  "22": ["regatas rosario vs tiro suizo", "caova vs sportivo america", "nautico sportivo avellaneda vs atlantic sportsmen club", "atalaya vs provincial rosario", "rosario central vs sportsmen unidos", "gimnasia y esgrima rosario vs union arroyo seco", "temperley vs el tala", "union y progreso vs alumni"],
  "23": ["alumni vs regatas rosario", "el tala vs atalaya", "sportsmen unidos vs gimnasia y esgrima rosario", "tiro suizo vs rosario central", "atlantic sportsmen club vs temperley", "union arroyo seco vs nautico sportivo avellaneda", "sportivo america vs provincial rosario", "caova vs union y progreso"],
  "24": ["nautico sportivo avellaneda vs sportsmen unidos", "union y progreso vs sportivo america", "rosario central vs alumni", "gimnasia y esgrima rosario vs tiro suizo", "temperley vs union arroyo seco", "atalaya vs atlantic sportsmen club", "provincial rosario vs el tala", "regatas rosario vs caova"],
  "25": ["sportivo america vs el tala", "union arroyo seco vs atalaya", "tiro suizo vs nautico sportivo avellaneda", "alumni vs gimnasia y esgrima rosario", "caova vs rosario central", "atlantic sportsmen club vs provincial rosario", "sportsmen unidos vs temperley", "union y progreso vs regatas rosario"],
  "26": ["regatas rosario vs sportivo america", "rosario central vs union y progreso", "nautico sportivo avellaneda vs alumni", "temperley vs tiro suizo", "provincial rosario vs union arroyo seco", "el tala vs atlantic sportsmen club", "gimnasia y esgrima rosario vs caova", "atalaya vs sportsmen unidos"],
  "27": ["sportivo america vs atlantic sportsmen club", "union arroyo seco vs el tala", "tiro suizo vs atalaya", "caova vs nautico sportivo avellaneda", "union y progreso vs gimnasia y esgrima rosario", "regatas rosario vs rosario central", "sportsmen unidos vs provincial rosario", "alumni vs temperley"],
  "28": ["el tala vs sportsmen unidos", "rosario central vs sportivo america", "nautico sportivo avellaneda vs union y progreso", "atalaya vs alumni", "provincial rosario vs tiro suizo", "atlantic sportsmen club vs union arroyo seco", "gimnasia y esgrima rosario vs regatas rosario", "temperley vs caova"],
  "29": ["sportivo america vs union arroyo seco", "sportsmen unidos vs atlantic sportsmen club", "tiro suizo vs el tala", "caova vs atalaya", "regatas rosario vs nautico sportivo avellaneda", "rosario central vs gimnasia y esgrima rosario", "alumni vs provincial rosario", "union y progreso vs temperley"],
  "30": ["gimnasia y esgrima rosario vs sportivo america", "nautico sportivo avellaneda vs rosario central", "atalaya vs union y progreso", "el tala vs alumni", "atlantic sportsmen club vs tiro suizo", "regatas rosario vs temperley", "provincial rosario vs caova", "union arroyo seco vs sportsmen unidos"],
  "31": ["nautico sportivo avellaneda vs rosario central", "el tala vs union arroyo seco", "alumni vs caova", "provincial rosario vs atlantic sportsmen club"],
  "32": ["rosario central vs nautico sportivo avellaneda", "union arroyo seco vs el tala", "caova vs alumni", "atlantic sportsmen club vs provincial rosario"],
  "33": ["alumni vs caova"],
  "34": ["temperley vs rosario central", "sportsmen unidos vs union arroyo seco", "gimnasia y esgrima rosario vs caova", "atalaya vs provincial rosario"],
  "35": ["rosario central vs temperley", "union arroyo seco vs sportsmen unidos", "caova vs gimnasia y esgrima rosario", "provincial rosario vs atalaya"],
  "36": ["gimnasia y esgrima rosario vs sportsmen unidos", "temperley vs provincial rosario"],
  "37": ["sportsmen unidos vs gimnasia y esgrima rosario", "provincial rosario vs temperley"],
  "38": ["gimnasia y esgrima rosario vs sportsmen unidos", "temperley vs provincial rosario"],
  "39": ["temperley vs gimnasia y esgrima rosario"],
  "40": ["gimnasia y esgrima rosario vs temperley"],
  "41": ["temperley vs gimnasia y esgrima rosario"],
}

JORNADAS_PRIMERA_A = {
    "1": [
        "GRB vs PAG", "TAS vs PSM", "ECH vs RED", "USR vs LRE",
        "NOB vs SAL", "SPF vs TRP", "STE vs CAF", "CAL vs LIB"
    ],
    "2": [
        "RED vs TAS", "LRE vs ECH", "SAL vs USR", "TRP vs NOB",
        "CAF vs SPF", "LIB vs STE", "PSM vs PAG", "CAL vs GRB"
    ],
    "3": [
        "STE vs CAL", "SPF vs LIB", "NOB vs CAF", "USR vs TRP",
        "ECH vs SAL", "TAS vs LRE", "PAG vs RED", "GRB vs PSM"
    ],
    "4": [
        "SAL vs TAS", "TRP vs ECH", "CAF vs USR", "LIB vs NOB",
        "CAL vs SPF", "RED vs PSM", "LRE vs PAG", "STE vs GRB"
    ],
    "5": [
        "SPF vs STE", "NOB vs CAL", "USR vs LIB", "ECH vs CAF",
        "TAS vs TRP", "PAG vs SAL", "PSM vs LRE", "GRB vs RED"
    ],
    "6": [
        "CAF vs TAS", "LIB vs ECH", "CAL vs USR", "STE vs NOB",
        "LRE vs RED", "SAL vs PSM", "TRP vs PAG", "SPF vs GRB"
    ],
    "7": [
        "NOB vs SPF", "USR vs STE", "ECH vs CAL", "TAS vs LIB",
        "PAG vs CAF", "PSM vs TRP", "RED vs SAL", "GRB vs LRE"
    ],
    "8": [
        "CAL vs TAS", "STE vs ECH", "SPF vs USR", "SAL vs LRE",
        "TRP vs RED", "CAF vs PSM", "LIB vs PAG", "NOB vs GRB"
    ],
    "9": [
        "USR vs NOB", "ECH vs SPF", "TAS vs STE", "PAG vs CAL",
        "PSM vs LIB", "RED vs CAF", "LRE vs TRP", "GRB vs SAL"
    ],
    "10": [
        "SPF vs TAS", "NOB vs ECH", "TRP vs SAL", "CAF vs LRE",
        "LIB vs RED", "CAL vs PSM", "STE vs PAG", "USR vs GRB"
    ],
    "11": [
        "ECH vs USR", "TAS vs NOB", "PAG vs SPF", "PSM vs STE",
        "RED vs CAL", "LRE vs LIB", "SAL vs CAF", "GRB vs TRP"
    ],
    "12": [
        "USR vs TAS", "CAF vs TRP", "LIB vs SAL", "CAL vs LRE",
        "STE vs RED", "SPF vs PSM", "NOB vs PAG", "ECH vs GRB"
    ],
    "13": [
        "TAS vs ECH", "PAG vs USR", "PSM vs NOB", "RED vs SPF",
        "LRE vs STE", "SAL vs CAL", "TRP vs LIB", "GRB vs CAF"
    ],
    "14": [
        "LIB vs CAF", "CAL vs TRP", "STE vs SAL", "SPF vs LRE",
        "NOB vs RED", "USR vs PSM", "ECH vs PAG", "TAS vs GRB"
    ],
    "15": [
        "PAG vs TAS", "PSM vs ECH", "RED vs USR", "LRE vs NOB",
        "SAL vs SPF", "TRP vs STE", "CAF vs CAL", "GRB vs LIB"
    ],
    "16": [
        "PSM vs TAS", "RED vs ECH", "LRE vs USR", "SAL vs NOB",
        "TRP vs SPF", "CAF vs STE", "LIB vs CAL", "PAG vs GRB"
    ],
    "17": [
        "GRB vs CAL", "STE vs LIB", "SPF vs CAF", "NOB vs TRP",
        "USR vs SAL", "ECH vs LRE", "TAS vs RED", "PAG vs PSM"
    ],
    "18": [
        "LRE vs TAS", "SAL vs ECH", "TRP vs USR", "CAF vs NOB",
        "LIB vs SPF", "CAL vs STE", "RED vs PAG", "PSM vs GRB"
    ],
    "19": [
        "GRB vs STE", "SPF vs CAL", "NOB vs LIB", "USR vs CAF",
        "ECH vs TRP", "TAS vs SAL", "PAG vs LRE", "PSM vs RED"
    ],
    "20": [
        "TRP vs TAS", "CAF vs ECH", "LIB vs USR", "CAL vs NOB",
        "STE vs SPF", "LRE vs PSM", "SAL vs PAG", "RED vs GRB"
    ],
    "21": [
        "GRB vs SPF", "NOB vs STE", "USR vs CAL", "ECH vs LIB",
        "TAS vs CAF", "PAG vs TRP", "PSM vs SAL", "RED vs LRE"
    ],
    "22": [
        "LIB vs TAS", "CAL vs ECH", "STE vs USR", "SPF vs NOB",
        "SAL vs RED", "TRP vs PSM", "CAF vs PAG", "LRE vs GRB"
    ],
    "23": [
        "GRB vs NOB", "USR vs SPF", "ECH vs STE", "TAS vs CAL",
        "PAG vs LIB", "PSM vs CAF", "RED vs TRP", "LRE vs SAL"
    ],
    "24": [
        "STE vs TAS", "SPF vs ECH", "NOB vs USR", "TRP vs LRE",
        "CAF vs RED", "LIB vs PSM", "CAL vs PAG", "SAL vs GRB"
    ],
    "25": [
        "GRB vs USR", "ECH vs NOB", "TAS vs SPF", "PAG vs STE",
        "PSM vs CAL", "RED vs LIB", "LRE vs CAF", "SAL vs TRP"
    ],
    "26": [
        "NOB vs TAS", "USR vs ECH", "CAF vs SAL", "LIB vs LRE",
        "CAL vs RED", "STE vs PSM", "SPF vs PAG", "TRP vs GRB"
    ],
    "27": [
        "GRB vs ECH", "TAS vs USR", "PAG vs NOB", "PSM vs SPF",
        "RED vs STE", "LRE vs CAL", "SAL vs LIB", "TRP vs CAF"
    ],
    "28": [
        "ECH vs TAS", "LIB vs TRP", "CAL vs SAL", "STE vs LRE",
        "SPF vs RED", "NOB vs PSM", "USR vs PAG", "CAF vs GRB"
    ],
    "29": [
        "GRB vs TAS", "PAG vs ECH", "PSM vs USR", "RED vs NOB",
        "LRE vs SPF", "SAL vs STE", "TRP vs CAL", "CAF vs LIB"
    ],
    "30": [
        "CAL vs CAF", "STE vs TRP", "SPF vs SAL", "NOB vs LRE",
        "USR vs RED", "ECH vs PSM", "TAS vs PAG", "LIB vs GRB"
    ],
    "31": [
        "LRE vs NOB", "CAL vs USR", "SPF vs TAS", "RED vs TRP"
    ],
    "32": [
        "NOB vs LRE", "USR vs CAL", "TAS vs SPF", "TRP vs RED"
    ],
    "33": [
        "CAL vs USR", "SPF vs TAS"
    ],
    "34": [
        "STE vs RED", "CAF vs SPF", "LIB vs CAL", "ECH vs LRE"
    ],
    "35": [
        "RED vs STE", "SPF vs CAF", "CAL vs LIB", "LRE vs ECH"
    ],
    "36": [
        "ECH vs LRE"
    ],
    "37": [
        "STE vs ECH", "CAF vs LIB"
    ],
    "38": [
        "ECH vs STE", "LIB vs CAF"
    ],
    "39": [
        "STE vs ECH"
    ],
    "40": [
        "LIB vs ECH"
    ],
    "41": [
        "ECH vs LIB"
    ],
    "42": [
        "LIB vs ECH"
    ]
}

TORNEOS_CONFIG = {
    "superliga": {
        "nombre_api": "ARBB MAYORES MASCULINO 2026",
        "jornadas_data": JORNADAS_SUPERLIGA,
        "prefijo_id": "",
    },
    "primera_a": {
        "nombre_api": "ARBB MAYORES MASCULINO 2026",
        "jornadas_data": JORNADAS_PRIMERA_A,
        "prefijo_id": "",
    },
}

BASE = "https://appaficioncabb.indalweb.net/"
DEBUG = os.environ.get("DEBUG") == "1"
PLATAFORMA = "android"
TIPO_DISPOSITIVO = "movil"
VERSION = "010000"
TIMEOUT = (6, 20)
INTERVALO_VIVO_SEG = 30
AR_TZ = timezone(timedelta(hours=-3))

_thread_local = threading.local()
_sesion_cache = None
_fixture_api_cache = {}
_jugadas_count_cache = {}
_ultimo_hash_stats = {}
_dt_intentados = set()


def get_supabase() -> Client:
    if not SUPABASE_SECRET_KEY:
        sys.exit('🔑 Falta la clave de Supabase. En PowerShell: $env:SUPABASE_SECRET_KEY="tu_clave"')
    return create_client(SUPABASE_URL, SUPABASE_SECRET_KEY)


def _sb_retry(fn, intentos=4, espera_base=4.0):
    """Reintenta llamadas a Supabase ante caídas temporales 522/5xx o timeouts de red."""
    ultimo_err = None
    for i in range(intentos):
        try:
            return fn()
        except Exception as e:
            ultimo_err = e
            msg = str(e)
            es_transitorio = any(code in msg for code in ("522", "502", "503", "504", "500", "timed out", "Connection", "EOF"))
            if not es_transitorio or i == intentos - 1:
                raise
            espera = espera_base * (i + 1)
            print(f"   ⚠️  Supabase ocupado/522 (intento {i + 1}/{intentos}). Reintentando en {int(espera)}s...")
            time.sleep(espera)
    raise ultimo_err


def get_session() -> requests.Session:
    if not hasattr(_thread_local, "session"):
        s = requests.Session()
        s.headers["User-Agent"] = "Dalvik/2.1.0 (Linux; U; Android 13)"
        retries = Retry(total=2, backoff_factor=1.0, status_forcelist=[500, 502, 503, 504], allowed_methods=["POST", "GET"])
        s.mount("https://", HTTPAdapter(max_retries=retries))
        _thread_local.session = s
    return _thread_local.session


def post_seguro(url, data):
    r = get_session().post(url, data=data, timeout=TIMEOUT)
    if r.status_code == 403:
        sys.exit("🚫 HTTP 403: La IP sigue bloqueada temporalmente por el servidor.")
    r.raise_for_status()
    if not r.text.strip():
        return {}
    return r.json()


def acceso():
    global _sesion_cache
    if _sesion_cache:
        return _sesion_cache
    d = post_seguro(BASE + "dispositivo.ashx", {
        "accion": "registrar", "uid": str(uuid.uuid4()),
        "plataforma": PLATAFORMA, "tipo_dispositivo": TIPO_DISPOSITIVO, "version": VERSION,
    })
    if d.get("resultado") != "correcto" or not d.get("key"):
        sys.exit("Registro rechazado: " + json.dumps(d, ensure_ascii=False)[:400])
    ruta = d.get("ruta")
    base_v2 = (ruta if ruta else BASE).rstrip("/") + "/v2/"
    _sesion_cache = (d["id_dispositivo"], d["key"], base_v2)
    return _sesion_cache


def limpiar_id(val) -> str:
    return re.sub(r"[^a-zA-Z0-9_-]", "", str(val or "")).strip()[:180]


def _jugada_row_id(partido_id: str, orden: int) -> str:
    h = hashlib.sha1(partido_id.encode("utf-8")).hexdigest()[:24]
    return f"jug_{h}_{orden:04d}"


def normalizar(txt: str) -> str:
    if not txt:
        return ""
    s = unicodedata.normalize("NFD", str(txt))
    s = "".join(c for c in s if unicodedata.category(c) != "Mn")
    return re.sub(r"[^A-Z0-9]+", " ", s.upper()).strip()


def _tiene_marcador_b(nombre: str) -> bool:
    if not nombre:
        return False
    return bool(re.search(r'(?:["\'\-\(\s]|^)B(?:["\'\-\)\s]|$)', str(nombre).upper().strip()))


def _sin_marcador_b(nombre: str) -> str:
    s = normalizar(nombre)
    s = re.sub(r'(?:^|\s)B(?:\s|$)', ' ', s)
    return re.sub(r'\s+', ' ', s).strip()


def equipos_coinciden(nombre_a: str, nombre_b: str) -> bool:
    if not nombre_a or not nombre_b:
        return False
    if _tiene_marcador_b(nombre_a) != _tiene_marcador_b(nombre_b):
        return False

    na = _sin_marcador_b(nombre_a).replace("NEWELL S", "NEWELLS")
    nb = _sin_marcador_b(nombre_b).replace("NEWELL S", "NEWELLS")
    if not na or not nb:
        return False
    if na == nb:
        return True
    if re.search(rf"(?:^|\s){re.escape(na)}(?:$|\s)", nb) or re.search(rf"(?:^|\s){re.escape(nb)}(?:$|\s)", na):
        return True
    stop = {"CLUB", "ATLETICO", "SPORTIVO", "DEPORTIVO", "SOCIAL", "Y", "DE", "DEL", "LA", "EL", "ROSARIO", "BBC", "MUNICIPALIDAD", "M", "MUNIC"}
    ta = {w for w in na.split() if w not in stop and len(w) > 1}
    tb = {w for w in nb.split() if w not in stop and len(w) > 1}
    if not ta or not tb:
        return na == nb
    return ta == tb or (len(ta) >= 2 and ta.issubset(tb)) or (len(tb) >= 2 and tb.issubset(ta))


def _to_int(v, default=0) -> int:
    try:
        if v in (None, "", "-"):
            return default
        return int(float(str(v).replace(",", ".").strip()))
    except Exception:
        return default


def _bool(v) -> bool:
    return str(v).strip().lower() in ("1", "true", "si", "s", "x")


def _es_tiempo_cero(val) -> bool:
    t = str(val or "").strip()
    return t in ("", "00:00", "0:00", "00:00:00", "0", "-")


def _formatear_tiempo_jugado(low: dict) -> str:
    raw = None
    for k in (
        "tiempojugado", "tiempo_jugado", "minutosjugados", "minutos_jugados",
        "minutos", "tiempo", "min", "segundosjugados", "segundos_jugados", "segundos",
    ):
        val = low.get(k)
        if val not in (None, "", "-", "null", "None"):
            raw = str(val).strip()
            break

    if not raw:
        return "00:00"

    if ":" in raw:
        partes = [re.sub(r"\D", "", p) for p in raw.split(":")]
        partes = [p for p in partes if p != ""]
        if len(partes) >= 3:
            mins = int(partes[0]) * 60 + int(partes[1])
            segs = int(partes[2])
            return f"{mins:02d}:{segs:02d}"
        if len(partes) == 2:
            mins = int(partes[0])
            segs = int(partes[1])
            return f"{mins:02d}:{segs:02d}"

    num_str = raw.replace(",", ".").strip()
    try:
        val_num = float(num_str)
        if val_num <= 0:
            return "00:00"
        if "." in num_str and val_num <= 60:
            mins = int(val_num)
            segs = int(round((val_num - mins) * 60))
            if segs == 60:
                mins += 1
                segs = 0
            return f"{mins:02d}:{segs:02d}"
        ent = int(round(val_num))
        if ent > 60:
            mins, segs = divmod(ent, 60)
            return f"{mins:02d}:{segs:02d}"
        return f"{ent:02d}:00"
    except Exception:
        return "00:00"


def _extraer_hora_de_dict(d: dict) -> str:
    if not isinstance(d, dict):
        return ""
    low = {k.lower(): v for k, v in d.items()}
    for k in ("hora", "horapartido", "hora_partido", "horainicio", "hora_inicio", "horario", "horaencuentro"):
        m = re.search(r"(\d{1,2}):(\d{2})", str(low.get(k) or "").strip())
        if m:
            return f"{int(m.group(1)):02d}:{m.group(2)}"
    return ""


def _parse_fecha_iso(fecha_raw, hora_raw="") -> str:
    txt = str(fecha_raw or "").strip()
    hora_txt = str(hora_raw or "").strip()
    y, mo, d = None, None, None
    h, mi = None, None

    m = re.search(r"(\d{4})[-/](\d{1,2})[-/](\d{1,2})", txt)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
    else:
        m = re.search(r"(\d{1,2})[-/](\d{1,2})[-/](\d{4})", txt)
        if m:
            d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))

    mh_fecha = re.search(r"(?:[T\s])(\d{1,2}):(\d{2})", txt)
    if mh_fecha:
        hf, mif = int(mh_fecha.group(1)), int(mh_fecha.group(2))
        if not (hf == 0 and mif == 0 and hora_txt):
            h, mi = hf, mif

    if h is None and hora_txt:
        mh = re.search(r"(\d{1,2}):(\d{2})", hora_txt)
        if mh:
            h, mi = int(mh.group(1)), int(mh.group(2))

    if y is None:
        now = datetime.now(AR_TZ)
        y, mo, d = now.year, now.month, now.day
    if h is None:
        h, mi = 21, 0
    return f"{y:04d}-{mo:02d}-{d:02d}T{h:02d}:{mi:02d}:00-03:00"


def _fechas_distintas(fecha_db_raw, fecha_nueva_iso: str) -> bool:
    """Compara si dos fechas/horas ISO representan un instante distinto."""
    s_db = str(fecha_db_raw or "").strip()
    if not s_db:
        return True
    try:
        dt_db = datetime.fromisoformat(s_db.replace("Z", "+00:00"))
        dt_new = datetime.fromisoformat(fecha_nueva_iso.replace("Z", "+00:00"))
        return abs((dt_db - dt_new).total_seconds()) >= 60
    except Exception:
        return s_db[:16] != fecha_nueva_iso[:16]


def _ya_arranco_por_fecha(fecha_iso: str) -> bool:
    """Devuelve True si la fecha/hora programada del partido ya llegó o pasó (y no es de hace más de 6h sin datos)."""
    if not fecha_iso:
        return False
    try:
        dt_partido = datetime.fromisoformat(str(fecha_iso).replace("Z", "+00:00"))
        if dt_partido.tzinfo is None:
            dt_partido = dt_partido.replace(tzinfo=AR_TZ)
        ahora = datetime.now(AR_TZ)
        transcurrido = (ahora - dt_partido).total_seconds()
        return 0 <= transcurrido <= 6 * 3600
    except Exception:
        return False


def _fecha_orden(p: dict):
    f = str(p.get("Fecha") or "")
    hora = str(p.get("Hora") or "")
    m = re.search(r"(\d{4})[-/](\d{1,2})[-/](\d{1,2})", f)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
    else:
        m = re.search(r"(\d{1,2})[-/](\d{1,2})[-/](\d{4})", f)
        if not m:
            return (9999, 0, 0, 0, 0)
        d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
    mh = re.search(r"(?:[T\s])(\d{1,2}):(\d{2})", f) or re.search(r"(\d{1,2}):(\d{2})", hora)
    h, mi = (int(mh.group(1)), int(mh.group(2))) if mh else (0, 0)
    return (y, mo, d, h, mi)


# ==============================================================================
# PFSY
# ==============================================================================
def calcular_pfsy(st: dict) -> float:
    errados = st["tiro1fallado"] + st["tiro2fallado"] + st["tiro3fallado"]
    total = (
        st["puntos"] * 1.0
        + st["canasta3p"] * 1.0
        + st["rebotedefensivo"] * 1.0
        + st["reboteofensivo"] * 1.5
        + st["asistencias"] * 1.5
        + st["recuperaciones"] * 1.5
        + st["taponescometidos"] * 1.5
        + st["faltasrecibidas"] * 0.5
        - errados * 0.5
        - st["perdidas"] * 1.5
        - st["taponesrecibidos"] * 0.5
        - st["faltascometidas"] * 0.5
    )
    return round(total, 1)


# ==============================================================================
# API CABB
# ==============================================================================
def probar_variantes(base_v2, id_disp, key, id_partido):
    combinado = {}
    intentos = [
        ("envivo/estadisticas.ashx", {"id_partido": id_partido}),
        ("envivo/partido.ashx", {"id_partido": id_partido}),
        ("envivo/estadisticas.ashx", {"idpartido": id_partido}),
        ("envivo/partido.ashx", {"idpartido": id_partido}),
        ("partidos.ashx", {"accion": "detalle", "id_partido": id_partido}),
    ]
    for ep, extra in intentos:
        try:
            d = post_seguro(base_v2 + ep, {"id_dispositivo": id_disp, "key": key, **extra})
            if DEBUG:
                print(f"      [DEBUG] {ep} {extra} -> resultado={d.get('resultado') if isinstance(d, dict) else type(d)} error={d.get('error') if isinstance(d, dict) else ''}")
            if isinstance(d, dict) and d.get("resultado") == "correcto" and d.get("error") != "sin datos":
                combinado.update(d)
                if "estadisticas" in combinado and "partido" in combinado:
                    break
        except SystemExit:
            raise
        except Exception as e:
            if DEBUG:
                print(f"      [DEBUG] {ep} -> {e}")
    return combinado or None


def _g(d, *names, default=""):
    for n in names:
        if isinstance(d, dict) and d.get(n) not in (None, ""):
            return d[n]
    return default


def _recolectar_partidos_flex(obj, out=None):
    out = [] if out is None else out
    if isinstance(obj, dict):
        low = {k.lower(): k for k in obj}
        if "idpartido" in low and any("local" in k for k in low):
            out.append(obj)
        else:
            for v in obj.values():
                _recolectar_partidos_flex(v, out)
    elif isinstance(obj, list):
        for it in obj:
            _recolectar_partidos_flex(it, out)
    return out


def _normalizar_flex(p: dict) -> dict:
    low = {k.lower(): v for k, v in p.items()}

    def pick(*cands):
        for c in cands:
            if low.get(c) not in (None, ""):
                return low[c]
        return ""

    loc = pick("nombreequipolocal", "equipolocal", "local", "nombrelocal")
    vis = pick("nombreequipovisitante", "equipovisitante", "visitante", "nombrevisitante")
    res = p.get("Resultados") if isinstance(p.get("Resultados"), dict) else {}
    if not res:
        rl = pick("resultadolocal", "puntoslocal", "puntos_local", "tanteolocal")
        rv = pick("resultadovisitante", "puntosvisitante", "puntos_visitante", "tanteovisitante")
        res = {"ResultadoLocal": rl, "ResultadoVisitante": rv} if (rl != "" or rv != "") else {}
    return {
        "IdPartido": str(pick("idpartido")).strip(),
        "IdEquipoLocal": str(pick("idequipolocal", "idlocal")).strip(),
        "IdEquipoVisitante": str(pick("idequipovisitante", "idvisitante")).strip(),
        "NombreEquipoLocal": str(loc).strip(),
        "NombreEquipoVisitante": str(vis).strip(),
        "Estado": str(pick("estado")).strip(),
        "Fecha": str(pick("fecha", "fechapartido", "fechahora", "fecha_partido")).strip(),
        "Hora": _extraer_hora_de_dict(p),
        "Competicion": str(pick("competicion")).strip(),
        "Resultados": res,
    }


def _obtener_fixture_por_categoria(base_v2, id_disp, key, filtro_torneo):
    clave_cache = normalizar(filtro_torneo or "")
    if clave_cache in _fixture_api_cache:
        return _fixture_api_cache[clave_cache]

    base = {"id_dispositivo": id_disp, "key": key}
    catalogo = {}
    objetivo = clave_cache

    cats = {}
    for texto in dict.fromkeys([filtro_torneo or "", " ".join((filtro_torneo or "").split()[:2])]):
        if not texto:
            continue
        skip = 0
        for _ in range(6):
            try:
                d = post_seguro(base_v2 + "busqueda.ashx", {**base, "accion": "buscarCategoria", "texto": texto, "skip": skip})
            except Exception:
                break
            lista = d.get("categorias") or []
            if not lista:
                break
            for c in lista:
                cid = _g(c, "Id", "IdCategoriaCompeticion", "id")
                if cid:
                    cats[str(cid)] = c
            skip += len(lista)
        if cats:
            break

    def nombre_cat(c):
        return " ".join(str(v) for v in c.values() if isinstance(v, str))

    elegidas = [(cid, c) for cid, c in cats.items() if objetivo and objetivo in normalizar(nombre_cat(c))]
    if not elegidas:
        elegidas = list(cats.items())

    for cid, _ in elegidas:
        try:
            fg = post_seguro(base_v2 + "categoria.ashx", {**base, "accion": "fasesGrupos", "id_categoria_competicion": cid})
        except Exception:
            continue
        combos = []
        for fa in (fg.get("listaFasesGrupo") or []):
            idf = str(_g(fa, "IdFase", "idFase", "Id"))
            playoff = str(_g(fa, "TipoFase", "tipoFase")) == "PLAYOFF"
            grupos = [str(_g(g, "IdGrupo", "idGrupo", "Id")) for g in (fa.get("Grupos") or fa.get("grupos") or [])] or [""]
            rondas = [str(_g(r, "IdRonda", "idRonda", "Id")) for r in (fa.get("Rondas") or fa.get("rondas") or [])] or [""]
            for g in grupos:
                for r in rondas:
                    combos.append((idf, "" if playoff else g, r))
        if not combos:
            combos.append((str(fg.get("faseActual") or ""), str(fg.get("grupoActual") or ""), str(fg.get("rondaActual") or "")))
        for idf, g, r in dict.fromkeys(combos):
            for fi, ff in (("undefined 00:00", "undefined 23:59"), ("2026-01-01 00:00", "2026-12-31 23:59")):
                payload = {**base, "accion": "horariosJornadas", "id_categoria_competicion": cid,
                           "id_fase": idf, "id_grupo": g, "id_ronda": r, "fecha_inicial": fi, "fecha_final": ff}
                try:
                    d = post_seguro(base_v2 + "categoria.ashx", payload)
                except Exception:
                    continue
                items = _recolectar_partidos_flex(d)
                for raw in items:
                    np = _normalizar_flex(raw)
                    if np["IdPartido"]:
                        catalogo[np["IdPartido"]] = np
                if items:
                    break

    resultado = list(catalogo.values())
    if resultado and clave_cache:
        _fixture_api_cache[clave_cache] = resultado
    return resultado


def _obtener_fixture_por_equipos(base_v2, id_disp, key, equipos_db: list) -> list:
    catalogo = {}
    base = {"id_dispositivo": id_disp, "key": key}
    for eq in equipos_db:
        eid = str(eq.get("id") or "").strip()
        eid_num = re.sub(r"\D", "", eid)
        if not eid_num:
            continue
        try:
            f = post_seguro(base_v2 + "equipo.ashx", {**base, "accion": "fasesGrupos", "id_equipo": eid_num})
        except Exception:
            continue
        combos = []
        for fa in (f.get("listaFasesGrupo") or []):
            idf = str(fa.get("IdFase", fa.get("idFase", "")) or "")
            playoff = (fa.get("TipoFase") or "") == "PLAYOFF"
            grupos = [str(g.get("IdGrupo", g.get("idGrupo", "")) or "") for g in (fa.get("Grupos") or [])] or [""]
            rondas = [str(r.get("IdRonda", r.get("idRonda", "")) or "") for r in (fa.get("Rondas") or [])] or [""]
            for g in grupos:
                for r in rondas:
                    combos.append((idf, "" if playoff else g, r))
        for idf, g, r in combos:
            payload = {"accion": "horariosJornadas", "id_equipo": eid_num, "id_fase": idf, "id_grupo": g, "id_ronda": r,
                       "fecha_inicial": "2026-01-01 00:00", "fecha_final": "2026-12-31 23:59"}
            try:
                d = post_seguro(base_v2 + "equipo.ashx", {**base, **payload})
                for raw in _recolectar_partidos_flex(d):
                    np = _normalizar_flex(raw)
                    if np["IdPartido"]:
                        catalogo[np["IdPartido"]] = np
            except Exception:
                pass
    return list(catalogo.values())


# ==============================================================================
# EXTRACCIÓN Y SUBIDA A SUPABASE
# ==============================================================================
_CLAVES_JUGADA = {"accion_tipo", "accion", "tipo_accion", "id_accion", "idaccion", "tanteo_local", "marcador_local", "id_jugada", "idjugada"}
_CLAVES_EXCLUSION_BOXSCORE = {"tiempojugado", "tiempo_jugado", "rebotedefensivo", "reboteofensivo", "asistencias", "taponescometidos", "quintetotitular"}


def _buscar_jugadas(o, out=None):
    out = [] if out is None else out
    if isinstance(o, list):
        if o and all(isinstance(x, dict) for x in o):
            claves_union = set().union(*({k.lower() for k in x} for x in o))
            es_boxscore = bool(_CLAVES_EXCLUSION_BOXSCORE & claves_union)
            es_jugada = bool(_CLAVES_JUGADA & claves_union)
            if es_jugada and not es_boxscore:
                out.extend(o)
                return out
        for v in o:
            _buscar_jugadas(v, out)
    elif isinstance(o, dict):
        for v in o.values():
            _buscar_jugadas(v, out)
    return out


def _parse_segundos_restantes(low: dict) -> float | None:
    for k in ("tiempo_partido", "tiempopartido", "tiempo", "reloj", "cronometro", "minuto", "minutos", "segundos", "tiempo_jugada", "tiempojugada"):
        v = low.get(k)
        if v in (None, "", "-"):
            continue
        s = str(v).replace(",", ".").strip()
        if ":" in s:
            try:
                ps = [float(re.sub(r"[^\d.]", "", x) or 0) for x in s.split(":")]
            except Exception:
                ps = []
            if len(ps) == 2:
                return ps[0] * 60 + ps[1]
            if len(ps) == 3:
                return ps[0] * 3600 + ps[1] * 60 + ps[2]
        try:
            return float(s)
        except Exception:
            pass
    for k, v in low.items():
        if isinstance(v, str) and re.match(r"^\s*\d{1,2}:\d{2}(\.\d+)?\s*$", v):
            ps = v.strip().split(":")
            return float(int(ps[0]) * 60 + float(ps[1]))
    return None


def _extraer_marcador_jugada(low: dict) -> tuple[int | None, int | None]:
    loc = vis = None
    for k in ("marcador_local", "tanteo_local", "tanteolocal", "puntos_local", "puntoslocal", "local"):
        if low.get(k) not in (None, "") and str(low.get(k)).strip().isdigit():
            loc = int(low[k])
            break
    for k in ("marcador_visitante", "tanteo_visitante", "tanteovisitante", "puntos_visitante", "puntosvisitante", "visitante"):
        if low.get(k) not in (None, "") and str(low.get(k)).strip().isdigit():
            vis = int(low[k])
            break

    if loc is None or vis is None:
        for k in ("marcador", "tanteo", "resultado"):
            val = str(low.get(k) or "").strip()
            m = re.match(r"^(\d+)\s*[-:]\s*(\d+)$", val)
            if m:
                loc, vis = int(m.group(1)), int(m.group(2))
                break

    return loc, vis


_ORD_PERIODO = {"PRIMER": 1, "PRIMERO": 1, "SEGUNDO": 2, "TERCER": 3, "TERCERO": 3, "CUARTO": 4, "QUINTO": 5}


def _periodo_jugada(low: dict) -> int:
    claves = [k for k in ("periodo", "cuarto", "parte", "id_periodo", "idperiodo", "num_periodo")]
    claves += [k for k in low if k not in claves and any(x in k for x in ("period", "cuarto", "quarter", "parte"))]
    for k in claves:
        v = low.get(k)
        if v in (None, ""):
            continue
        m = re.search(r"\d+", str(v))
        if m and int(m.group(0)) > 0:
            return int(m.group(0))
        for w, n in _ORD_PERIODO.items():
            if w in str(v).upper():
                return n
        if re.search(r"PRORROGA|EXTRA|\bTE\b|OT", str(v).upper()):
            return 5
    return 1


def _ordenar_jugadas_cronologico(jugadas_raw: list[dict]) -> list[dict]:
    if not jugadas_raw:
        return []

    def clave_orden(item_con_idx: tuple[int, dict]):
        idx, j = item_con_idx
        low = {k.lower(): v for k, v in j.items()}
        per = _periodo_jugada(low)
        auto_id = _to_int(low.get("autoincremental_id") or low.get("id_jugada") or low.get("idjugada"), 0)
        seg = _parse_segundos_restantes(low)
        reloj_desc = -seg if seg is not None else 0.0
        ml, mv = _extraer_marcador_jugada(low)
        suma_marc = (ml + mv) if (ml is not None and mv is not None) else -1
        if auto_id > 0:
            return (per, auto_id, reloj_desc, idx)
        return (per, 0, reloj_desc, suma_marc, idx)

    return [j for _, j in sorted(enumerate(jugadas_raw), key=clave_orden)]


_CLAVES_FILA_JUG = {
    "dorsal", "tiempojugado", "tiempo_jugado", "minutos",
    "canasta2p", "canasta3p", "rebotedefensivo", "asistencias",
}


def _extraer_listas_jugadores(datos: dict) -> tuple[list, list]:
    halladas = []

    def rec(o, path):
        if isinstance(o, list):
            if o and all(isinstance(x, dict) for x in o) and any(
                _CLAVES_FILA_JUG & {k.lower() for k in x} for x in o
            ):
                halladas.append((path, o))
            else:
                for it in o:
                    rec(it, path)
        elif isinstance(o, dict):
            for k, v in o.items():
                rec(v, path + "/" + str(k).lower())

    rec(datos, "")
    loc, vis = None, None
    for path, l in halladas:
        if "visit" in path and vis is None:
            vis = l
        elif "local" in path and loc is None:
            loc = l
    resto = [l for _, l in halladas if l is not loc and l is not vis]
    if loc is None and resto:
        loc = resto.pop(0)
    if vis is None and resto:
        vis = resto.pop(0)
    return loc or [], vis or []


_IDX_JUG = {}
_IDX_JUG_POR_ID = {}
_EXISTENTES = set()


def _split_nombre(n):
    t = re.sub(r"\s+", " ", str(n or "")).strip()
    if "," in t:
        ap, no = t.split(",", 1)
        return no.strip(), ap.strip()
    p = t.split(" ")
    return (" ".join(p[:-1]), p[-1]) if len(p) > 1 else (t, "")


def _clave_nombre(n) -> frozenset:
    return frozenset(normalizar(n).split())


def _leer_todo(sb, tabla, cols="*", eq_col=None, eq_val=None):
    out, i = [], 0
    while True:
        def _fetch():
            q = sb.table(tabla).select(cols)
            if eq_col and eq_val is not None:
                q = q.eq(eq_col, eq_val)
            return q.range(i, i + 999).execute().data or []

        r = _sb_retry(_fetch)
        out += r
        if len(r) < 1000:
            return out
        i += 1000


def _construir_indice_jugadores(rows):
    _IDX_JUG.clear()
    _IDX_JUG_POR_ID.clear()
    _EXISTENTES.clear()
    for r in rows:
        jid = str(r["id"])
        eq_id = str(r.get("equipo_id") or "")
        _EXISTENTES.add(jid)
        _IDX_JUG_POR_ID[jid] = (jid, eq_id)

        nom_raw = str(r.get("nombre") or "").strip()
        ape_raw = str(r.get("apellido") or "").strip()
        if "," in nom_raw and not ape_raw:
            no_sp, ap_sp = _split_nombre(nom_raw)
            k = _clave_nombre(f"{no_sp} {ap_sp}")
        else:
            k = _clave_nombre(f"{nom_raw} {ape_raw}")

        if k:
            _IDX_JUG.setdefault(k, []).append((jid, eq_id))


def _id_jugador(nombre, eq_id, id_api=""):
    if id_api and id_api in _IDX_JUG_POR_ID:
        return id_api

    no_sp, ap_sp = _split_nombre(nombre)
    k = _clave_nombre(f"{no_sp} {ap_sp}")
    cands = _IDX_JUG.get(k) or []
    for jid, eid in cands:
        if eid == eq_id:
            return jid
    if cands:
        return cands[0][0]

    slug_raw = limpiar_id(normalizar(nombre).replace(" ", "_"))
    slug_norm = limpiar_id(normalizar(f"{ap_sp} {no_sp}").replace(" ", "_"))
    for cand_id in (slug_raw, slug_norm):
        if cand_id and cand_id in _IDX_JUG_POR_ID:
            return cand_id

    jid = id_api or slug_raw
    if jid:
        _IDX_JUG_POR_ID[jid] = (jid, eq_id)
        if k:
            _IDX_JUG.setdefault(k, []).append((jid, eq_id))
    return jid


def _jugador_de_jugada(low, jugadores_map, hint):
    jid_api = limpiar_id(next((low[k] for k in ("id_jugador", "idjugador", "jugador_id", "idpersona", "id_persona") if low.get(k) not in (None, "")), ""))
    nombre = ""
    for k, v in low.items():
        if isinstance(v, str) and v.strip() and not v.strip().isdigit() and not k.startswith("id") \
                and "equipo" not in k and re.search(r"(jugador|nombre|persona|player)", k):
            nombre = v.strip()
            break
    dorsal = str(next((low[k] for k in ("dorsal", "numero", "camiseta") if low.get(k) not in (None, "")), "")).strip()
    dorsal_clean = dorsal.lstrip("0") or "0" if dorsal and dorsal != "-1" else ""

    if jid_api and jid_api != "-1":
        for jid, info in jugadores_map.items():
            if jid == jid_api or info.get("api_id") == jid_api:
                return jid, info

    if dorsal_clean and hint:
        for jid, info in jugadores_map.items():
            d_info = str(info.get("dorsal") or "").strip()
            d_info_clean = d_info.lstrip("0") or "0" if d_info else ""
            if info["equipo_id"] == hint and d_info_clean == dorsal_clean:
                return jid, info

    if nombre:
        kn = _clave_nombre(nombre)
        for jid, info in jugadores_map.items():
            if _clave_nombre(info["nombre"]) == kn:
                return jid, info

        tokens = normalizar(nombre).split()
        if len(tokens) >= 2 and hint:
            iniciales = {t for t in tokens if len(t) == 1}
            apellidos = {t for t in tokens if len(t) > 1}
            if iniciales and apellidos:
                for jid, info in jugadores_map.items():
                    if info["equipo_id"] != hint:
                        continue
                    t_map = normalizar(info["nombre"]).split()
                    if apellidos.issubset(set(t_map)) and any(w[0] in iniciales for w in t_map if w not in apellidos):
                        return jid, info

    for v in low.values():
        if isinstance(v, str) and len(v) > 5:
            tv = set(normalizar(v).split())
            for jid, info in jugadores_map.items():
                kn = _clave_nombre(info["nombre"])
                if len(kn) >= 2 and kn <= tv:
                    return jid, info
    return None, nombre


def _slug_equipo(nombre: str) -> str:
    norm = normalizar(nombre).lower()
    slug = limpiar_id(re.sub(r"\s+", "_", norm))
    return ALIAS_SLUGS_EQUIPOS.get(slug, slug)


def _resolver_equipo_id(nombre: str, id_api: str, equipos_torneo: list, prefijo_id: str = "") -> str:
    slug_nombre = _slug_equipo(nombre)
    if slug_nombre:
        for eq in equipos_torneo:
            if str(eq["id"]) == slug_nombre:
                return slug_nombre
    for eq in equipos_torneo:
        eid = str(eq["id"])
        if not eid.startswith("pa_") and equipos_coinciden(nombre, eq.get("nombre", "")):
            return eid
    return slug_nombre


def _nombre_apellido_coma(nombre_raw: str) -> str:
    txt = re.sub(r"\s+", " ", str(nombre_raw or "")).strip().upper()
    if not txt or "," in txt:
        return txt
    partes = txt.split(" ")
    if len(partes) >= 2:
        return f"{partes[-1]}, {' '.join(partes[:-1])}"
    return txt


_warn_jug = [False]
_debug_jugada_impresa = [False]


def _obtener_todas_las_jugadas_api(base_v2, id_disp, key, partido_id_api, datos):
    fuentes = []
    if datos:
        fuentes.append(datos)

    endpoints = [
        ("envivo/jugadas.ashx", "id_partido"),
        ("envivo/jugadas.ashx", "idpartido"),
        ("envivo/playbyplay.ashx", "id_partido"),
        ("envivo/partido.ashx", "id_partido"),
    ]

    for ep, param_id in endpoints:
        base_payload = {"id_dispositivo": id_disp, "key": key, param_id: partido_id_api}
        halladas_en_ep = False

        skip = 0
        firmas_pagina_prev = None
        for _ in range(30):
            try:
                res = post_seguro(base_v2 + ep, {**base_payload, "skip": skip})
            except SystemExit:
                raise
            except Exception:
                break
            if not isinstance(res, dict) or res.get("resultado") != "correcto":
                break
            j_pag = _buscar_jugadas(res)
            if not j_pag:
                break
            firmas_actual = tuple(str(x.get("id_jugada") or x.get("idjugada") or x) for x in j_pag)
            if firmas_actual == firmas_pagina_prev:
                break
            firmas_pagina_prev = firmas_actual
            fuentes.append(res)
            halladas_en_ep = True
            if len(j_pag) < 20:
                break
            skip += len(j_pag)

        if halladas_en_ep and skip == 0:
            for per in range(1, 7):
                for param_per in ("periodo", "id_periodo", "cuarto"):
                    try:
                        res_p = post_seguro(base_v2 + ep, {**base_payload, param_per: per})
                        if isinstance(res_p, dict) and res_p.get("resultado") == "correcto" and _buscar_jugadas(res_p):
                            fuentes.append(res_p)
                            break
                    except SystemExit:
                        raise
                    except Exception:
                        pass
            break

    jugadas_unicas = []
    vistos_id = set()
    vistos_firma = set()

    for d in fuentes:
        for j in _buscar_jugadas(d):
            low = {k.lower(): v for k, v in j.items()}
            id_jug = str(low.get("id_jugada") or low.get("idjugada") or low.get("id") or "").strip()

            if id_jug and id_jug != "0":
                if id_jug in vistos_id:
                    continue
                vistos_id.add(id_jug)
                jugadas_unicas.append(j)
                continue

            seg_norm = str(_parse_segundos_restantes(low) or "")
            firma = (
                str(_periodo_jugada(low)),
                seg_norm,
                normalizar(str(low.get("accion_tipo") or low.get("accion") or "")),
                str(_extraer_marcador_jugada(low)),
                str(low.get("id_jugador") or low.get("idjugador") or low.get("dorsal") or low.get("jugador") or ""),
            )
            if firma not in vistos_firma:
                vistos_firma.add(firma)
                jugadas_unicas.append(j)

    return jugadas_unicas


def procesar_jugadas_anotacion(sb: Client, base_v2, id_disp, key, partido_id_api, partido_id_db, local_id, visit_id, datos, jugadores_map, forzar=False, id_local_api="", id_visit_api=""):
    jugadas_raw = datos.get("_jugadas_live") if isinstance(datos, dict) and "_jugadas_live" in datos else None
    if jugadas_raw is None:
        jugadas_raw = _obtener_todas_las_jugadas_api(base_v2, id_disp, key, partido_id_api, datos)
    if not jugadas_raw:
        return 0

    jugadas_ordenadas = _ordenar_jugadas_cronologico(jugadas_raw)

    filas_jugadas = []
    prev_loc = 0
    prev_vis = 0
    marc_loc = 0
    marc_vis = 0
    orden = 0

    mapa_pts_accion = {
        "CANASTA-1P": 1, "CANASTA1P": 1, "TIRO-LIBRE-ANOTADO": 1,
        "CANASTA-2P": 2, "CANASTA2P": 2,
        "CANASTA-3P": 3, "CANASTA3P": 3,
    }

    for j in jugadas_ordenadas:
        low = {k.lower(): v for k, v in j.items()}
        accion_tipo = str(low.get("accion_tipo") or low.get("accion") or low.get("tipo_accion") or "").upper().strip()

        pts = mapa_pts_accion.get(accion_tipo)
        cur_loc, cur_vis = _extraer_marcador_jugada(low)

        if pts is None:
            if any(neg in accion_tipo for neg in ("FALLAD", "ERRAD", "NO ANOT", "REBOTE", "FALTA", "PERDIDA", "ROBO", "TAPON", "CAMBIO", "TIEMPO", "INICIO", "FINAL", "FLECHA", "TECNICA", "ANTIDEPORTIVA")):
                if cur_loc is not None and cur_vis is not None and (cur_loc > 0 or cur_vis > 0):
                    prev_loc, prev_vis = cur_loc, cur_vis
                continue
            if cur_loc is not None and cur_vis is not None:
                dl = cur_loc - prev_loc
                dv = cur_vis - prev_vis
                if dl in (1, 2, 3) and dv == 0:
                    pts = dl
                elif dv in (1, 2, 3) and dl == 0:
                    pts = dv
            if pts is None:
                continue

        hint = None
        eq_api = str(low.get("equipo_id") or "").strip()
        if cur_loc is not None and cur_vis is not None and (cur_loc > 0 or cur_vis > 0):
            if cur_loc - prev_loc == pts and cur_vis == prev_vis:
                hint = local_id
                if eq_api and eq_api != "-1" and not id_local_api:
                    id_local_api = eq_api
            elif cur_vis - prev_vis == pts and cur_loc == prev_loc:
                hint = visit_id
                if eq_api and eq_api != "-1" and not id_visit_api:
                    id_visit_api = eq_api

        if not hint and eq_api and eq_api != "-1":
            if id_local_api and eq_api == str(id_local_api):
                hint = local_id
            elif id_visit_api and eq_api == str(id_visit_api):
                hint = visit_id

        low_con_comp = dict(low)
        if not low_con_comp.get("id_jugador") and low_con_comp.get("componente_id") not in (None, "", "-1"):
            low_con_comp["id_jugador"] = low_con_comp["componente_id"]

        jid_raw, j_info = _jugador_de_jugada(low_con_comp, jugadores_map, hint)

        if not jid_raw and not hint:
            dorsal_j = str(low.get("dorsal") or "").strip()
            dorsal_j_clean = dorsal_j.lstrip("0") or "0" if dorsal_j and dorsal_j != "-1" else ""
            if dorsal_j_clean:
                cands_dorsal = [
                    (jid, info) for jid, info in jugadores_map.items()
                    if (str(info.get("dorsal") or "").strip().lstrip("0") or "0") == dorsal_j_clean
                ]
                if len(cands_dorsal) == 1:
                    jid_raw, j_info = cands_dorsal[0]
                    if eq_api and eq_api != "-1":
                        if j_info["equipo_id"] == local_id:
                            id_local_api = eq_api
                        elif j_info["equipo_id"] == visit_id:
                            id_visit_api = eq_api

        if not jid_raw:
            jid_raw = ""
            if not _warn_jug[0]:
                _warn_jug[0] = True
                print(f"   ⚠️  Jugada sin jugador reconocido: {json.dumps(j, ensure_ascii=False)[:400]}")

        eq_id = j_info["equipo_id"] if jid_raw else (hint or local_id)

        if cur_loc is not None and cur_vis is not None and (cur_loc > 0 or cur_vis > 0):
            prev_loc, prev_vis = cur_loc, cur_vis

        if eq_id == local_id:
            marc_loc += pts
        elif eq_id == visit_id:
            marc_vis += pts

        nombre_jug = j_info["nombre"] if jid_raw else (j_info or "JUGADOR")
        nombre_jug = _nombre_apellido_coma(nombre_jug)

        seg_jug = _parse_segundos_restantes(low)
        if seg_jug is not None:
            m_jug, s_jug = divmod(int(seg_jug), 60)
            minuto_jug = f"{m_jug:02d}:{s_jug:02d}"
        else:
            minuto_jug = None

        orden += 1
        filas_jugadas.append({
            "id": _jugada_row_id(partido_id_db, orden),
            "partido_id": partido_id_db,
            "orden": orden,
            "equipo_id": eq_id,
            "jugador_id": jid_raw,
            "jugador_nombre": nombre_jug,
            "puntos_sumados": pts,
            "marcador_local": marc_loc,
            "marcador_visitante": marc_vis,
            "periodo": _periodo_jugada(low),
            "minuto": minuto_jug,
        })

    if not filas_jugadas:
        return 0

    if not _debug_jugada_impresa[0]:
        _debug_jugada_impresa[0] = True
        muestra = [f"#{f['orden']} [Q{f['periodo']} {f.get('minuto')}] +{f['puntos_sumados']} {f['jugador_nombre']} ({f['marcador_local']}-{f['marcador_visitante']})" for f in filas_jugadas[:3]]
        ult = filas_jugadas[-1]
        print(f"   🔍 [PRIMERAS 3]: {' | '.join(muestra)}")
        print(f"   🔍 [ÚLTIMA]: #{ult['orden']} [Q{ult['periodo']} {ult.get('minuto')}] +{ult['puntos_sumados']} {ult['jugador_nombre']} ({ult['marcador_local']}-{ult['marcador_visitante']})")

    firma_jug = (len(filas_jugadas), marc_loc, marc_vis)
    if not forzar:
        if _jugadas_count_cache.get(partido_id_db) == firma_jug:
            return 0

        existentes_res = _sb_retry(
            lambda: sb.table("partidos_jugadas").select("id", count="exact").eq("partido_id", partido_id_db).execute()
        )
        if (existentes_res.count or 0) == len(filas_jugadas):
            _jugadas_count_cache[partido_id_db] = firma_jug
            return 0

    _sb_retry(lambda: sb.table("partidos_jugadas").delete().eq("partido_id", partido_id_db).execute())
    for i in range(0, len(filas_jugadas), 500):
        chunk = filas_jugadas[i:i + 500]
        _sb_retry(lambda c=chunk: sb.table("partidos_jugadas").upsert(c).execute())

    _jugadas_count_cache[partido_id_db] = firma_jug
    return len(filas_jugadas)


def _buscar_partido_existente(id_api: str, jornada_num: int, loc_id: str, vis_id: str, pts_loc: int, pts_vis: int, partidos_db_map: dict, loc_nombre: str = "", vis_nombre: str = "", equipos_por_id: dict | None = None):
    if id_api in partidos_db_map:
        return partidos_db_map[id_api]
    for prow in partidos_db_map.values():
        p_loc_id = str(prow.get("local_id") or "")
        p_vis_id = str(prow.get("visitante_id") or "")
        mismo_cruce_id = (p_loc_id == loc_id and p_vis_id == vis_id)
        mismo_cruce_nom = False
        if not mismo_cruce_id and equipos_por_id and loc_nombre and vis_nombre:
            p_loc_nom = equipos_por_id.get(p_loc_id, p_loc_id)
            p_vis_nom = equipos_por_id.get(p_vis_id, p_vis_id)
            mismo_cruce_nom = equipos_coinciden(loc_nombre, p_loc_nom) and equipos_coinciden(vis_nombre, p_vis_nom)

        if mismo_cruce_id or mismo_cruce_nom:
            if _to_int(prow.get("jornada"), 0) == jornada_num:
                return prow
            if pts_loc > 0 and pts_vis > 0 and _to_int(prow.get("puntos_local"), -1) == pts_loc and _to_int(prow.get("puntos_visitante"), -1) == pts_vis:
                return prow
    return None


def _detectar_estado_y_cuarto(est_meta: str, datos: dict | None, pts_loc: int, pts_vis: int, tiene_stats: bool, fecha_iso: str = "") -> str:
    textos_estado = [normalizar(est_meta)]
    finalizado_flag = False
    en_vivo_flag = False
    periodo_actual = 0

    if isinstance(datos, dict):
        for bloque in (datos, datos.get("partido") or {}, datos.get("estadisticas") or {}):
            if not isinstance(bloque, dict):
                continue
            low = {k.lower(): v for k, v in bloque.items()}
            for k in ("estado", "estadopartido", "estado_partido", "situacion", "fase_partido"):
                val = low.get(k)
                if val not in (None, ""):
                    textos_estado.append(normalizar(str(val)))
            for kp in ("periodo", "cuarto", "periodoactual", "periodo_actual", "cuartoactual", "cuarto_actual"):
                pv = _to_int(low.get(kp), 0)
                if pv > periodo_actual:
                    periodo_actual = pv
            if _bool(low.get("finalizado")) or _bool(low.get("terminado")) or _bool(low.get("cerrado")):
                finalizado_flag = True
            if _bool(low.get("envivo")) or _bool(low.get("en_vivo")) or _bool(low.get("encurso")) or _bool(low.get("en_curso")):
                en_vivo_flag = True

        for j in _buscar_jugadas(datos):
            low_j = {k.lower(): v for k, v in j.items()}
            pv = _to_int(low_j.get("periodo") or low_j.get("cuarto"), 0)
            if pv > periodo_actual:
                periodo_actual = pv

    combinado = " ".join(t for t in textos_estado if t)

    if finalizado_flag or any(k in combinado for k in ("FINAL", "JUGAD", "CERRAD", "TERMIN", "CONCLUID")):
        return "terminado"

    if (
        en_vivo_flag
        or any(k in combinado for k in ("VIVO", "CURSO", "JUGANDO", "CUARTO", "DESCANSO", "PRORROGA", "1C", "2C", "3C", "4C", "TE"))
        or tiene_stats
        or pts_loc > 0
        or pts_vis > 0
        or _ya_arranco_por_fecha(fecha_iso)
    ):
        if periodo_actual == 0:
            for c_num in (5, 4, 3, 2, 1):
                if f"{c_num}C" in combinado or f"CUARTO {c_num}" in combinado:
                    periodo_actual = c_num
                    break
            if periodo_actual == 0 and ("PRORROGA" in combinado or "TE" in combinado):
                periodo_actual = 5
        return f"en_curso_{periodo_actual}" if periodo_actual > 0 else "en_curso"

    return "programado"


def _reloj_partido(datos):
    if not isinstance(datos, dict):
        return None
    for b in (datos, datos.get("partido") or {}, datos.get("estadisticas") or {}):
        if isinstance(b, dict):
            low = {k.lower(): v for k, v in b.items()}
            for k in ("reloj", "cronometro", "tiempojuego", "tiempo_juego", "tiemporestante", "tiempo_restante", "minuto"):
                t = str(low.get(k) or "").strip()
                if re.match(r"^\d{1,2}:\d{2}$", t):
                    return t
    mejor = None
    for j in _buscar_jugadas(datos):
        low = {k.lower(): v for k, v in j.items()}
        seg = _parse_segundos_restantes(low)
        if seg is None:
            continue
        c = (_periodo_jugada(low), -seg)
        if mejor is None or c > mejor:
            mejor = c
    if mejor is None:
        return None
    m, sg = divmod(int(-mejor[1]), 60)
    return f"{m:02d}:{sg:02d}"


def _buscar_dts(o, ruta="", out=None):
    out = [] if out is None else out
    if isinstance(o, dict):
        for k, v in o.items():
            kl = str(k).lower()
            if isinstance(v, (str, int)) and v not in ("", 0) and re.search(r"tecnico|entrenador|coach|director|^dt|_dt|dt_|^dt$", kl):
                if not re.search(r"^id|_id$|^id_", kl):
                    out.append((f"{ruta}{k}", v))
            elif isinstance(v, (dict, list)):
                _buscar_dts(v, f"{ruta}{k}.", out)
    elif isinstance(o, list):
        for v in o:
            _buscar_dts(v, ruta, out)
    return out


def _extraer_dts(datos):
    """Devuelve (dt_local, dt_visitante); None si no se encuentra."""
    hallados = [
        (k, str(v).strip())
        for k, v in _buscar_dts(datos)
        if isinstance(v, str) and v.strip() and not re.search(r"asist|ayud", k.lower())
    ]
    loc = vis = None
    sin_lado = []
    for k, v in hallados:
        kl = k.lower()
        if "local" in kl and loc is None:
            loc = v
        elif "visit" in kl and vis is None:
            vis = v
        else:
            sin_lado.append(v)
    for v in sin_lado:
        if loc is None:
            loc = v
        elif vis is None and v != loc:
            vis = v
    return loc, vis


def _notificar_partido_edge(sb: Client, evento: str, partido_row: dict):
    """Registra en partidos_notificaciones (para no duplicar) y dispara la Edge Function."""
    pid = str(partido_row.get("id") or "").strip()
    if not pid:
        return
    try:
        ya_enviada = _sb_retry(
            lambda: sb.table("partidos_notificaciones")
            .select("partido_id")
            .eq("partido_id", pid)
            .eq("tipo", evento)
            .execute()
            .data or []
        )
        if ya_enviada:
            return

        _sb_retry(
            lambda: sb.table("partidos_notificaciones").upsert({
                "partido_id": pid,
                "tipo": evento,
            }).execute()
        )

        url_fn = f"{SUPABASE_URL}/functions/v1/notificar-partidos"
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {SUPABASE_SECRET_KEY}",
        }
        get_session().post(
            url_fn,
            headers=headers,
            json={"evento": evento, "partido": partido_row},
            timeout=(5, 10),
        )
        print(f"   🔔 Notificación '{evento}' enviada para {pid}")
    except Exception as e:
        print(f"   ⚠️  No se pudo enviar notificación '{evento}' ({pid}): {e}")


def _promover_programados_iniciados(sb: Client, filtro_liga: str | None = None):
    """Pasa a 'en_curso' cualquier partido en Supabase en estado 'programado' cuya fecha/hora ya haya llegado."""
    try:
        def _query():
            q = sb.table("partidos").select("*").eq("estado", "programado")
            if filtro_liga:
                q = q.eq("torneo", filtro_liga)
            return q.execute().data or []

        programados = _sb_retry(_query)
        for p in programados:
            if _ya_arranco_por_fecha(str(p.get("fecha") or "")):
                pid = str(p["id"])
                _sb_retry(
                    lambda pid_w=pid: sb.table("partidos")
                    .update({"estado": "en_curso"})
                    .eq("id", pid_w)
                    .eq("estado", "programado")
                    .execute()
                )
                print(f"   🟢 Partido {pid} ({p.get('local_id')} vs {p.get('visitante_id')}) pasado de 'programado' a 'en_curso' por horario.")
    except Exception as e:
        print(f"   ⚠️  Error promoviendo partidos programados a en_curso: {e}")


def guardar_partido_en_supabase(
    sb: Client, base_v2, id_disp, key, p_meta, jornada_num,
    equipos_torneo, partidos_db_map, stats_por_partido,
    torneo_slug="superliga", prefijo_id="", forzar=False
):
    id_partido_api = limpiar_id(p_meta.get("IdPartido"))
    if not id_partido_api:
        return

    equipos_por_id = {str(e["id"]): str(e.get("nombre") or e["id"]) for e in equipos_torneo}
    loc_nombre = str(p_meta.get("NombreEquipoLocal") or "").strip()
    vis_nombre = str(p_meta.get("NombreEquipoVisitante") or "").strip()
    loc_id = _resolver_equipo_id(loc_nombre, str(p_meta.get("IdEquipoLocal") or ""), equipos_torneo, prefijo_id)
    vis_id = _resolver_equipo_id(vis_nombre, str(p_meta.get("IdEquipoVisitante") or ""), equipos_torneo, prefijo_id)

    res = p_meta.get("Resultados") if isinstance(p_meta.get("Resultados"), dict) else {}
    pts_loc = _to_int(res.get("ResultadoLocal"), 0)
    pts_vis = _to_int(res.get("ResultadoVisitante"), 0)
    est_raw = str(p_meta.get("Estado") or "").strip()
    hora_meta = str(p_meta.get("Hora") or "").strip()

    ya_en_db = _buscar_partido_existente(
        id_partido_api, jornada_num, loc_id, vis_id, pts_loc, pts_vis,
        partidos_db_map, loc_nombre, vis_nombre, equipos_por_id
    )
    partido_existe = ya_en_db is not None
    id_partido_db = str(ya_en_db["id"]) if partido_existe else id_partido_api
    estado_previo = str(ya_en_db.get("estado") or "").lower() if partido_existe else ""

    filas_existentes_db = stats_por_partido.get(id_partido_db, []) if partido_existe else []
    tiene_stats_en_db = len(filas_existentes_db) > 0
    filas_con_cero = [
        r for r in filas_existentes_db
        if _es_tiempo_cero(r.get("tiempo_jugado")) and not str(r.get("jugador_id") or "").startswith("dt_")
    ]

    esta_en_curso_previo = estado_previo.startswith("en_curso") or estado_previo.startswith("en curso")
    necesita_stats_nuevos = not partido_existe or not tiene_stats_en_db
    necesita_fix_minutos = tiene_stats_en_db and len(filas_con_cero) > 0
    necesita_dt = (
        tiene_stats_en_db
        and id_partido_db not in _dt_intentados
        and not any(str(r.get("jugador_id") or "").startswith("dt_") for r in filas_existentes_db)
    )
    necesita_jugadas = forzar or esta_en_curso_previo or not partido_existe or not ya_en_db.get("_jugadas_completas")

    if partido_existe and estado_previo == "terminado" and not necesita_stats_nuevos and not necesita_fix_minutos and not necesita_jugadas and not necesita_dt:
        print(f"   ⏭️  [{torneo_slug.upper()} J{jornada_num}] {loc_nombre} vs {vis_nombre} -> Ya agregado")
        return

    datos = probar_variantes(base_v2, id_disp, key, id_partido_api)
    if not datos:
        print(f"   ⚠️  [{torneo_slug.upper()} J{jornada_num}] {loc_nombre} vs {vis_nombre}: la API no devolvió datos para id={id_partido_api}")

    hora_acta = ""
    fecha_acta = ""

    if datos:
        part_info = datos.get("partido") or {}
        est_info = datos.get("estadisticas") or {}
        loc_nombre = loc_nombre or str(part_info.get("local") or est_info.get("equipolocal") or "").strip()
        vis_nombre = vis_nombre or str(part_info.get("visitante") or est_info.get("equipovisitante") or "").strip()
        loc_id = _resolver_equipo_id(loc_nombre, str(part_info.get("idlocal") or ""), equipos_torneo, prefijo_id)
        vis_id = _resolver_equipo_id(vis_nombre, str(part_info.get("idvisitante") or ""), equipos_torneo, prefijo_id)

        hora_acta = _extraer_hora_de_dict(part_info) or _extraer_hora_de_dict(est_info) or _extraer_hora_de_dict(datos)
        fecha_acta = str(
            part_info.get("fechapartido") or part_info.get("fecha")
            or est_info.get("fechapartido") or est_info.get("fecha") or ""
        ).strip()

        for k_pl in ("puntoslocal", "puntos_local", "resultadolocal"):
            if part_info.get(k_pl) not in (None, "") or est_info.get(k_pl) not in (None, ""):
                pts_loc = _to_int(part_info.get(k_pl) or est_info.get(k_pl), pts_loc)
        for k_pv in ("puntosvisitante", "puntos_visitante", "resultadovisitante"):
            if part_info.get(k_pv) not in (None, "") or est_info.get(k_pv) not in (None, ""):
                pts_vis = _to_int(part_info.get(k_pv) or est_info.get(k_pv), pts_vis)

    for eid, enom in ((loc_id, loc_nombre), (vis_id, vis_nombre)):
        if eid and not any(str(e["id"]) == eid for e in equipos_torneo):
            abrev = "".join(w[0] for w in normalizar(enom).split()[:3]) or eid[:3].upper()
            nuevo_eq = {
                "id": eid,
                "nombre": enom or eid,
                "abreviacion": abrev,
                "torneo": torneo_slug,
            }
            _sb_retry(lambda eq=nuevo_eq: sb.table("equipos").upsert(eq).execute())
            equipos_torneo.append(nuevo_eq)

    jugadores_upserts = {}
    stats_upserts = []
    jugadores_map = {}
    suma_pts_loc = 0
    suma_pts_vis = 0

    if datos:
        filas_loc, filas_vis = _extraer_listas_jugadores(datos)
        for es_local, filas, eq_id in ((True, filas_loc, loc_id), (False, filas_vis, vis_id)):
            for f in filas:
                if not isinstance(f, dict):
                    continue
                low = {k.lower(): v for k, v in f.items()}
                nombre_completo = str(
                    low.get("nombre") or low.get("jugador") or low.get("nombrejugador")
                    or low.get("apellidoynombre") or low.get("apellidonombre") or ""
                ).strip()
                if normalizar(nombre_completo) in ("TOTAL", "TOTALES", "EQUIPO", "BANCO"):
                    continue
                api_id = limpiar_id(low.get("idjugador") or low.get("id_jugador") or low.get("id"))
                jid = _id_jugador(nombre_completo, eq_id, api_id)
                if not jid:
                    continue
                nombre_completo = nombre_completo or jid
                dorsal = str(low.get("dorsal") or low.get("numero") or "").strip()

                if jid not in _EXISTENTES:
                    nom, ape = _split_nombre(nombre_completo)
                    jugadores_upserts[jid] = {"id": jid, "nombre": nom, "apellido": ape, "equipo_id": eq_id}
                jugadores_map[jid] = {"nombre": nombre_completo, "equipo_id": eq_id, "dorsal": dorsal, "api_id": api_id}

                c1 = _to_int(low.get("canasta1p") or low.get("t1c"))
                t1 = _to_int(low.get("tiro1p") or low.get("t1i"), c1)
                f1 = _to_int(low.get("tiro1fallado"), max(0, t1 - c1))

                c2 = _to_int(low.get("canasta2p") or low.get("t2c"))
                t2 = _to_int(low.get("tiro2p") or low.get("t2i"), c2)
                f2 = _to_int(low.get("tiro2fallado"), max(0, t2 - c2))

                c3 = _to_int(low.get("canasta3p") or low.get("t3c"))
                t3 = _to_int(low.get("tiro3p") or low.get("t3i"), c3)
                f3 = _to_int(low.get("tiro3fallado"), max(0, t3 - c3))

                pts_j = _to_int(low.get("puntos"), c1 + c2 * 2 + c3 * 3)
                if es_local:
                    suma_pts_loc += pts_j
                else:
                    suma_pts_vis += pts_j

                tiempo_fmt = _formatear_tiempo_jugado(low)

                st_dict = {
                    "id": f"{id_partido_db}_{jid}",
                    "partido_id": id_partido_db,
                    "jugador_id": jid,
                    "jornada": jornada_num,
                    "dorsal": dorsal,
                    "tiempo_jugado": tiempo_fmt,
                    "puntos": pts_j,
                    "capitan": _bool(low.get("capitan")),
                    "quintetotitular": _bool(low.get("quintetotitular") or low.get("titular")),
                    "canasta1p": c1, "tiro1p": t1, "tiro1fallado": f1,
                    "canasta2p": c2, "tiro2p": t2, "tiro2fallado": f2,
                    "canasta3p": c3, "tiro3p": t3, "tiro3fallado": f3,
                    "rebotedefensivo": _to_int(low.get("rebotedefensivo") or low.get("rd")),
                    "reboteofensivo": _to_int(low.get("reboteofensivo") or low.get("ro")),
                    "asistencias": _to_int(low.get("asistencias") or low.get("ast")),
                    "recuperaciones": _to_int(low.get("recuperaciones") or low.get("rec")),
                    "perdidas": _to_int(low.get("perdidas") or low.get("per")),
                    "taponescometidos": _to_int(low.get("taponescometidos") or low.get("tc")),
                    "taponesrecibidos": _to_int(low.get("taponesrecibidos") or low.get("tr")),
                    "faltascometidas": _to_int(low.get("faltascometidas") or low.get("fc")),
                    "faltasrecibidas": _to_int(low.get("faltasrecibidas") or low.get("fr")),
                }
                st_dict["rebotes"] = st_dict["rebotedefensivo"] + st_dict["reboteofensivo"]
                st_dict["pfsy"] = calcular_pfsy(st_dict)
                stats_upserts.append(st_dict)

    pts_loc = max(pts_loc, suma_pts_loc)
    pts_vis = max(pts_vis, suma_pts_vis)

    if datos and (necesita_jugadas or esta_en_curso_previo or pts_loc > 0 or pts_vis > 0):
        jugadas_live = _obtener_todas_las_jugadas_api(base_v2, id_disp, key, id_partido_api, datos)
        if jugadas_live:
            datos["_jugadas_live"] = jugadas_live

    fecha_iso = _parse_fecha_iso(fecha_acta or p_meta.get("Fecha"), hora_acta or hora_meta)
    estado_db = _detectar_estado_y_cuarto(est_raw, datos, pts_loc, pts_vis, bool(stats_upserts), fecha_iso=fecha_iso)
    es_en_curso = estado_db.startswith("en_curso")

    # Agregar directores técnicos (posicion = "DT") con pfsy = diferencia (máx. 15) si gana su equipo al terminar
    if datos and stats_upserts:
        dt_loc, dt_vis = _extraer_dts(datos)
        dif = pts_loc - pts_vis
        for dt_nombre, dt_eq, dt_pfsy in (
            (dt_loc, loc_id, min(dif, 15) if estado_db == "terminado" and dif > 0 else 0),
            (dt_vis, vis_id, min(-dif, 15) if estado_db == "terminado" and dif < 0 else 0),
        ):
            if not dt_nombre or not dt_eq:
                continue
            dt_id = "dt_" + limpiar_id(normalizar(dt_nombre).replace(" ", "_"))
            if dt_id not in _EXISTENTES:
                nom, ape = _split_nombre(dt_nombre)
                jugadores_upserts[dt_id] = {
                    "id": dt_id,
                    "nombre": nom,
                    "apellido": ape,
                    "equipo_id": dt_eq,
                    "posicion": "DT",
                }
            cero = {k: 0 for k in (
                "puntos", "canasta1p", "tiro1p", "tiro1fallado", "canasta2p", "tiro2p", "tiro2fallado",
                "canasta3p", "tiro3p", "tiro3fallado", "rebotedefensivo", "reboteofensivo", "rebotes",
                "asistencias", "recuperaciones", "perdidas", "taponescometidos", "taponesrecibidos",
                "faltascometidas", "faltasrecibidas",
            )}
            stats_upserts.append({
                "id": f"{id_partido_db}_{dt_id}",
                "partido_id": id_partido_db,
                "jugador_id": dt_id,
                "jornada": jornada_num,
                "dorsal": "",
                "tiempo_jugado": "00:00",
                "capitan": False,
                "quintetotitular": False,
                **cero,
                "pfsy": dt_pfsy,
            })

    cuarto_val = int(estado_db.rsplit("_", 1)[-1]) if es_en_curso and estado_db[-1].isdigit() else None
    minuto_val = _reloj_partido(datos) if es_en_curso else None

    partido_row = {
        "id": id_partido_db,
        "jornada": jornada_num,
        "local_id": loc_id,
        "visitante_id": vis_id,
        "puntos_local": pts_loc,
        "puntos_visitante": pts_vis,
        "estado": estado_db,
        "fecha": fecha_iso,
        "torneo": torneo_slug,
        "cuarto": cuarto_val,
        "minuto": minuto_val,
    }

    fecha_cambio = partido_existe and _fechas_distintas(ya_en_db.get("fecha"), fecha_iso)

    if not partido_existe:
        _sb_retry(lambda: sb.table("partidos").insert(partido_row).execute())
    elif estado_previo != "terminado":
        cambio_partido = (
            _to_int(ya_en_db.get("puntos_local"), -1) != pts_loc
            or _to_int(ya_en_db.get("puntos_visitante"), -1) != pts_vis
            or str(ya_en_db.get("estado") or "") != estado_db
            or ya_en_db.get("cuarto") != cuarto_val
            or ya_en_db.get("minuto") != minuto_val
            or fecha_cambio
        )
        if cambio_partido:
            _sb_retry(lambda: sb.table("partidos").update({
                "puntos_local": pts_loc,
                "puntos_visitante": pts_vis,
                "estado": estado_db,
                "fecha": fecha_iso,
                "torneo": torneo_slug,
                "minuto": minuto_val,
                "cuarto": cuarto_val,
            }).eq("id", id_partido_db).execute())

    # Disparar notificación push cuando el partido pasa a 'terminado'
    if partido_existe and estado_previo != "terminado" and estado_db == "terminado":
        _notificar_partido_edge(sb, "final", partido_row)

    if datos and not stats_upserts:
        print(f"   ⚠️  [{torneo_slug.upper()} J{jornada_num}] {loc_nombre} vs {vis_nombre}: acta sin jugadores reconocidos. Claves: {list(datos.keys())[:15]}")

    if not datos or not stats_upserts:
        partido_row["_jugadas_completas"] = False
        partidos_db_map[id_partido_db] = partido_row
        if not partido_existe:
            print(f"   📅 [{torneo_slug.upper()} J{jornada_num}] {loc_nombre} vs {vis_nombre} ({fecha_iso[:16]}) -> '{estado_db}'")
        elif fecha_cambio:
            print(f"   🗓️  [{torneo_slug.upper()} J{jornada_num}] {loc_nombre} vs {vis_nombre} -> Fecha actualizada a {fecha_iso[:16]}")
        elif es_en_curso and tiene_stats_en_db:
            print(f"   🔴 [{torneo_slug.upper()} J{jornada_num}] {loc_nombre} {pts_loc}-{pts_vis} {vis_nombre} -> '{estado_db}' ({len(filas_existentes_db)} stats en DB, sin actualizar)")
        elif es_en_curso:
            print(f"   🔴 [{torneo_slug.upper()} J{jornada_num}] {loc_nombre} {pts_loc}-{pts_vis} {vis_nombre} -> '{estado_db}'")
        else:
            print(f"   ⏭️  [{torneo_slug.upper()} J{jornada_num}] {loc_nombre} vs {vis_nombre} -> Sin acta finalizada aún")
        return

    acciones_hechas = []
    if fecha_cambio:
        acciones_hechas.append(f"fecha {fecha_iso[:16]}")

    _dt_intentados.add(id_partido_db)
    if necesita_dt and not (necesita_stats_nuevos or es_en_curso or esta_en_curso_previo):
        try:
            dt_rows = [x for x in stats_upserts if x["jugador_id"].startswith("dt_")]
            nuevos = list(jugadores_upserts.values())
            if nuevos:
                _sb_retry(lambda: sb.table("jugadores").upsert(nuevos).execute())
                _EXISTENTES.update(v["id"] for v in nuevos)
            if dt_rows:
                _sb_retry(lambda: sb.table("jugadores_jornadas").upsert(dt_rows).execute())
                acciones_hechas.append(f"{len(dt_rows)} DT")
        except Exception as e:
            print(f"   ❌ Error guardando DT: {e}")

    if necesita_stats_nuevos or es_en_curso or esta_en_curso_previo:
        try:
            hash_actual = hashlib.md5(json.dumps(stats_upserts, sort_keys=True).encode("utf-8")).hexdigest()
            if necesita_stats_nuevos or _ultimo_hash_stats.get(id_partido_db) != hash_actual:
                nuevos = list(jugadores_upserts.values())
                if nuevos:
                    _sb_retry(lambda: sb.table("jugadores").upsert(nuevos).execute())
                    _EXISTENTES.update(v["id"] for v in nuevos)
                if necesita_stats_nuevos:
                    _sb_retry(lambda: sb.table("jugadores_jornadas").insert(stats_upserts).execute())
                else:
                    _sb_retry(lambda: sb.table("jugadores_jornadas").upsert(stats_upserts).execute())
                _ultimo_hash_stats[id_partido_db] = hash_actual
                stats_por_partido[id_partido_db] = stats_upserts
                acciones_hechas.append(f"{len(stats_upserts)} stats")
        except Exception as e:
            print(f"   ❌ Error guardando jugadores/stats: {e}")
            return

    elif necesita_fix_minutos:
        try:
            actualizados_min = 0
            for db_row in filas_con_cero:
                db_row_id = str(db_row.get("id") or "")
                db_jid = str(db_row.get("jugador_id") or "")
                db_dorsal = str(db_row.get("dorsal") or "").strip()
                db_pts = _to_int(db_row.get("puntos"), -1)

                match_st = None
                for st in stats_upserts:
                    if st["id"] == db_row_id or st["jugador_id"] == db_jid:
                        match_st = st
                        break
                if match_st is None and db_dorsal:
                    for st in stats_upserts:
                        if st["dorsal"] == db_dorsal and st["puntos"] == db_pts:
                            match_st = st
                            break

                if match_st and match_st["tiempo_jugado"] != "00:00":
                    _sb_retry(lambda rid=db_row_id, tj=match_st["tiempo_jugado"]: sb.table("jugadores_jornadas").update({
                        "tiempo_jugado": tj
                    }).eq("id", rid).execute())
                    db_row["tiempo_jugado"] = match_st["tiempo_jugado"]
                    actualizados_min += 1

            if actualizados_min > 0:
                acciones_hechas.append(f"{actualizados_min} tiempo_jugado actualizados")
        except Exception as e:
            print(f"   ❌ Error actualizando tiempo_jugado: {e}")

    id_loc_api = str(p_meta.get("IdEquipoLocal") or (datos.get("partido") or {}).get("idlocal") or (datos.get("estadisticas") or {}).get("idequipolocal") or "").strip()
    id_vis_api = str(p_meta.get("IdEquipoVisitante") or (datos.get("partido") or {}).get("idvisitante") or (datos.get("estadisticas") or {}).get("idequipovisitante") or "").strip()

    cant_jugadas = 0
    if necesita_jugadas or es_en_curso:
        try:
            cant_jugadas = procesar_jugadas_anotacion(
                sb=sb, base_v2=base_v2, id_disp=id_disp, key=key,
                partido_id_api=id_partido_api, partido_id_db=id_partido_db,
                local_id=loc_id, visit_id=vis_id, datos=datos, jugadores_map=jugadores_map,
                forzar=forzar, id_local_api=id_loc_api, id_visit_api=id_vis_api,
            )
            if cant_jugadas > 0:
                acciones_hechas.append(f"{cant_jugadas} jugadas")
        except Exception as e:
            print(f"   ❌ Error guardando jugadas: {e}")
            cant_jugadas = 0

    partido_row["_jugadas_completas"] = (estado_db == "terminado") and ((cant_jugadas > 0) if necesita_jugadas else True)
    partidos_db_map[id_partido_db] = partido_row

    etiqueta_estado = "🔴 EN CURSO" if es_en_curso else "✔️  Agregado"
    reloj_txt = f" [{cuarto_val}C {minuto_val}]" if (es_en_curso and (cuarto_val or minuto_val)) else ""
    if not partido_existe or es_en_curso:
        detalle = " + ".join(acciones_hechas) if acciones_hechas else "sin cambios"
        print(f"   {etiqueta_estado} [{torneo_slug.upper()} J{jornada_num}] {loc_nombre} {pts_loc}-{pts_vis} {vis_nombre} -> '{estado_db}'{reloj_txt} ({detalle})")
    elif acciones_hechas:
        print(f"   🔧 [{torneo_slug.upper()} J{jornada_num}] {loc_nombre} {pts_loc}-{pts_vis} {vis_nombre} -> '{estado_db}' ({' + '.join(acciones_hechas)})")
    else:
        print(f"   ⏭️  [{torneo_slug.upper()} J{jornada_num}] {loc_nombre} {pts_loc}-{pts_vis} {vis_nombre} -> Ya agregado")


# ==============================================================================
# LECTURA DE CRUCES EMBEBIDOS POR TORNEO
# ==============================================================================
def _expandir_abrev(nombre: str, mapa_abrev: dict) -> str:
    clave = normalizar(nombre)
    if clave in mapa_abrev:
        return mapa_abrev[clave]

    m = re.match(r"^([A-Z0-9]+)\s+B$", clave)
    if m and m.group(1) in mapa_abrev:
        base_nom = mapa_abrev[m.group(1)]
        return base_nom if _tiene_marcador_b(base_nom) else f"{base_nom} b"

    return nombre


def _extraer_cruces_torneo(fuente: dict, equipos_torneo: list | None = None) -> list:
    mapa_abrev = {normalizar(k): v for k, v in ABREVIACIONES_EQUIPOS.items()}
    for eq in (equipos_torneo or []):
        ab = normalizar(str(eq.get("abreviacion") or ""))
        nom = str(eq.get("nombre") or "").strip()
        if ab and nom:
            mapa_abrev[ab] = nom

    mapa = fuente.get("jornadas") if isinstance(fuente.get("jornadas"), dict) else fuente
    cruces = []
    for jor_key in sorted(mapa.keys(), key=lambda x: int(re.sub(r"\D", "", str(x)) or 0)):
        jor_num = int(re.sub(r"\D", "", str(jor_key)) or 1)
        lista = mapa[jor_key]
        if not isinstance(lista, list):
            continue
        for entry in lista:
            loc, vis, pid = "", "", None
            if isinstance(entry, str):
                sin_fecha = re.sub(r"\s*-\s*\d{1,4}[/-]\d{1,2}[/-]\d{1,4}$", "", entry).strip()
                partes = re.split(r"\s+vs\.?\s+", sin_fecha, flags=re.IGNORECASE)
                if len(partes) == 2:
                    loc = _expandir_abrev(partes[0].strip(), mapa_abrev)
                    vis = _expandir_abrev(partes[1].strip(), mapa_abrev)
            elif isinstance(entry, dict):
                loc = _expandir_abrev(str(entry.get("local") or "").strip(), mapa_abrev)
                vis = _expandir_abrev(str(entry.get("visitante") or "").strip(), mapa_abrev)
                pid = entry.get("id_partido") or entry.get("IdPartido")
            if loc and vis:
                cruces.append({"jornada": jor_num, "local": loc, "visitante": vis, "id_partido": pid})

    grupos = {}
    for c in cruces:
        grupos.setdefault((normalizar(c["local"]), normalizar(c["visitante"])), []).append(c)
    for lista_par in grupos.values():
        lista_par.sort(key=lambda x: x["jornada"])
        for idx, c in enumerate(lista_par):
            c["ocurrencia"] = idx

    return sorted(cruces, key=lambda x: x["jornada"])


# ==============================================================================
# MODO EN VIVO (CONSULTA SUPABASE CADA 30S SOLO PARA PARTIDOS EN CURSO)
# ==============================================================================
def _partidos_activos_en_supabase(sb: Client, filtro_liga: str | None = None) -> list:
    def _query():
        q = sb.table("partidos").select("*").ilike("estado", "en_curso%")
        if filtro_liga:
            q = q.eq("torneo", filtro_liga)
        return q.execute().data or []

    return _sb_retry(_query)


def _resolver_id_api(p: dict, jor: int, fixture_api: list, equipos_por_id: dict, cruces: list):
    pid = str(p["id"])
    if any(x["IdPartido"] == pid for x in fixture_api):
        return pid

    loc = equipos_por_id.get(str(p.get("local_id") or ""), "")
    vis = equipos_por_id.get(str(p.get("visitante_id") or ""), "")

    cands = [
        x for x in fixture_api
        if equipos_coinciden(loc, x["NombreEquipoLocal"])
        and equipos_coinciden(vis, x["NombreEquipoVisitante"])
    ]
    if not cands:
        return None
    cands.sort(key=_fecha_orden)

    occ = 0
    for c in cruces:
        if c["jornada"] == jor and equipos_coinciden(loc, c["local"]) and equipos_coinciden(vis, c["visitante"]):
            occ = c.get("ocurrencia", 0)
            break
    return cands[occ]["IdPartido"] if occ < len(cands) else None


def sincronizar_en_vivo(sb: Client, esperar_si_vacio: bool = False, filtro_liga: str | None = None):
    todos_equipos_db = _leer_todo(sb, "equipos")
    equipos_por_torneo = {}
    equipos_por_id = {}
    for e in todos_equipos_db:
        tor = str(e.get("torneo") or "superliga").strip()
        equipos_por_torneo.setdefault(tor, []).append(e)
        equipos_por_id[str(e["id"])] = str(e.get("nombre") or e["id"])

    _construir_indice_jugadores(_leer_todo(sb, "jugadores", "id,nombre,apellido,equipo_id"))
    id_disp, key, base_v2 = acceso()

    fixtures_cache = {}
    cruces_cache = {}
    cache_id_api = {}

    ligas_a_cargar = [filtro_liga] if filtro_liga else list(TORNEOS_CONFIG.keys())
    for slug in ligas_a_cargar:
        cfg = TORNEOS_CONFIG[slug]
        print(f"🔎 Cargando fixture de {slug.upper()}...")
        fx = _obtener_fixture_por_categoria(base_v2, id_disp, key, cfg["nombre_api"])
        if not fx and equipos_por_torneo.get(slug):
            fx = _obtener_fixture_por_equipos(base_v2, id_disp, key, equipos_por_torneo[slug])
        fixtures_cache[slug] = fx
        cruces_cache[slug] = _extraer_cruces_torneo(cfg["jornadas_data"], equipos_por_torneo.get(slug, []))
        print(f"   📦 {slug.upper()}: {len(fx)} partidos en API")

    print(f"📡 Modo EN VIVO activo (chequeando Supabase cada {INTERVALO_VIVO_SEG}s)...")

    while True:
        try:
            # Revisar también si algún partido programado arranca en los próximos 30 minutos
            try:
                _sb_retry(lambda: sb.rpc("chequear_partidos_proximos_30m", {}).execute())
            except Exception:
                pass

            # Pasar a 'en_curso' partidos 'programado' cuya fecha/hora ya arrancó
            _promover_programados_iniciados(sb, filtro_liga)

            activos = _partidos_activos_en_supabase(sb, filtro_liga)
            hora_log = datetime.now().strftime("%H:%M:%S")

            if not activos:
                if not esperar_si_vacio:
                    print(f"[{hora_log}] ⏹️  No hay partidos en curso en Supabase. Finalizando modo en vivo.")
                    break
                print(f"[{hora_log}] 💤 Sin partidos en curso en Supabase. Reintentando en {INTERVALO_VIVO_SEG}s...")
                time.sleep(INTERVALO_VIVO_SEG)
                continue

            print(f"\n[{hora_log}] 🔴 {len(activos)} partido(s) en seguimiento:")
            partidos_ids_activos = [str(p["id"]) for p in activos]

            stats_rows = _sb_retry(
                lambda: sb.table("jugadores_jornadas").select(
                    "id,partido_id,jugador_id,jornada,dorsal,puntos,tiempo_jugado"
                ).in_("partido_id", partidos_ids_activos).execute().data or []
            )

            stats_por_partido = {}
            for r in stats_rows:
                pid = str(r.get("partido_id") or "")
                if pid:
                    stats_por_partido.setdefault(pid, []).append(r)

            partidos_db_map = {}
            for p in activos:
                pid = str(p["id"])
                p["_jugadas_completas"] = False
                partidos_db_map[pid] = p

            for p in activos:
                pid = str(p["id"])
                tor_slug = str(p.get("torneo") or "superliga").strip()
                cfg = TORNEOS_CONFIG.get(tor_slug, TORNEOS_CONFIG["superliga"])
                jor = _to_int(p.get("jornada"), 1)
                loc_id = str(p.get("local_id") or "")
                vis_id = str(p.get("visitante_id") or "")
                loc_nom = equipos_por_id.get(loc_id, loc_id)
                vis_nom = equipos_por_id.get(vis_id, vis_id)

                if pid not in cache_id_api:
                    fx = fixtures_cache.get(tor_slug, [])
                    cr = cruces_cache.get(tor_slug, [])
                    cache_id_api[pid] = _resolver_id_api(p, jor, fx, equipos_por_id, cr) or pid
                    if cache_id_api[pid] != pid:
                        print(f"   🔗 [{tor_slug.upper()} J{jor}] {loc_nom} vs {vis_nom}: id Supabase {pid} -> id API {cache_id_api[pid]}")
                id_api = cache_id_api[pid]

                p_meta = {
                    "IdPartido": id_api,
                    "IdEquipoLocal": loc_id,
                    "IdEquipoVisitante": vis_id,
                    "NombreEquipoLocal": loc_nom,
                    "NombreEquipoVisitante": vis_nom,
                    "Estado": str(p.get("estado") or ""),
                    "Fecha": str(p.get("fecha") or ""),
                    "Resultados": {
                        "ResultadoLocal": _to_int(p.get("puntos_local"), 0),
                        "ResultadoVisitante": _to_int(p.get("puntos_visitante"), 0),
                    },
                }

                guardar_partido_en_supabase(
                    sb=sb, base_v2=base_v2, id_disp=id_disp, key=key,
                    p_meta=p_meta, jornada_num=jor,
                    equipos_torneo=equipos_por_torneo.setdefault(tor_slug, []),
                    partidos_db_map=partidos_db_map,
                    stats_por_partido=stats_por_partido,
                    torneo_slug=tor_slug,
                    prefijo_id=cfg["prefijo_id"],
                    forzar=False,
                )
                time.sleep(0.35)

            time.sleep(INTERVALO_VIVO_SEG)

        except KeyboardInterrupt:
            print("\n🛑 Modo en vivo detenido por el usuario.")
            break
        except Exception as e:
            hora_log = datetime.now().strftime("%H:%M:%S")
            print(f"[{hora_log}] ⚠️ Error temporal ({type(e).__name__}). Reintentando en {INTERVALO_VIVO_SEG}s...")
            time.sleep(INTERVALO_VIVO_SEG)


# ==============================================================================
# FLUJO PRINCIPAL POR TORNEO
# ==============================================================================
def sincronizar_torneo_completo(sb: Client, base_v2, id_disp, key, torneo_slug: str, forzar: bool = False):
    cfg = TORNEOS_CONFIG[torneo_slug]
    nombre_api = cfg["nombre_api"]
    prefijo_id = cfg["prefijo_id"]

    print(f"\n{'='*60}")
    print(f"🏀 SINCRONIZANDO TORNEO: {torneo_slug.upper()} ({nombre_api})")
    print(f"{'='*60}")

    equipos_torneo = _leer_todo(sb, "equipos", "*", eq_col="torneo", eq_val=torneo_slug)
    cruces = _extraer_cruces_torneo(cfg["jornadas_data"], equipos_torneo)
    if not cruces:
        print(f"⚠️ No hay cruces cargados en JORNADAS_{torneo_slug.upper()}.")
        return

    partidos_db_rows = _leer_todo(sb, "partidos", "*", eq_col="torneo", eq_val=torneo_slug)
    partidos_db_map = {str(r["id"]): r for r in partidos_db_rows}

    stats_rows = _leer_todo(sb, "jugadores_jornadas", "id,partido_id,jugador_id,dorsal,puntos,tiempo_jugado")
    stats_por_partido = {}
    for r in stats_rows:
        pid = str(r.get("partido_id") or "")
        if pid in partidos_db_map:
            stats_por_partido.setdefault(pid, []).append(r)

    jugadas_rows = _leer_todo(sb, "partidos_jugadas", "id,partido_id,puntos_sumados")
    jugadas_por_partido = {}
    for r in jugadas_rows:
        pid = str(r.get("partido_id") or "")
        if pid not in partidos_db_map:
            continue
        info = jugadas_por_partido.setdefault(pid, {"count": 0, "pts": 0, "ids": set()})
        info["count"] += 1
        info["pts"] += _to_int(r.get("puntos_sumados"), 0)
        info["ids"].add(str(r.get("id") or ""))

    for pid_key, prow in partidos_db_map.items():
        jinfo = jugadas_por_partido.get(pid_key)
        total_pts_partido = _to_int(prow.get("puntos_local"), 0) + _to_int(prow.get("puntos_visitante"), 0)
        prow["_jugadas_completas"] = bool(
            jinfo
            and jinfo["count"] > 0
            and len(jinfo["ids"]) == jinfo["count"]
            and (total_pts_partido == 0 or jinfo["pts"] >= total_pts_partido * 0.90)
        )

    print(f"📋 Cruces configurados: {len(cruces)} | Partidos en Supabase ({torneo_slug}): {len(partidos_db_map)} (con stats: {len(stats_por_partido)})")
    fixture_api = _obtener_fixture_por_categoria(base_v2, id_disp, key, nombre_api)
    if not fixture_api and equipos_torneo:
        fixture_api = _obtener_fixture_por_equipos(base_v2, id_disp, key, equipos_torneo)

    print(f"📦 Partidos únicos obtenidos de la API: {len(fixture_api)}")
    objetivo_torneo = normalizar(nombre_api)

    for c in cruces:
        jor = c["jornada"]
        loc, vis = c["local"], c["visitante"]
        occ = c.get("ocurrencia", 0)

        if c.get("id_partido"):
            guardar_partido_en_supabase(
                sb, base_v2, id_disp, key,
                {"IdPartido": c["id_partido"], "NombreEquipoLocal": loc, "NombreEquipoVisitante": vis},
                jor, equipos_torneo, partidos_db_map, stats_por_partido,
                torneo_slug=torneo_slug, prefijo_id=prefijo_id, forzar=forzar,
            )
            continue

        candidatos = [
            p for p in fixture_api
            if equipos_coinciden(loc, p["NombreEquipoLocal"])
            and equipos_coinciden(vis, p["NombreEquipoVisitante"])
        ]
        if objetivo_torneo and len(candidatos) > 1:
            del_torneo = [p for p in candidatos if objetivo_torneo in normalizar(p.get("Competicion", ""))]
            if del_torneo:
                candidatos = del_torneo

        if not candidatos:
            print(f"   ❓ [{torneo_slug.upper()} J{jor}] {loc} vs {vis} -> No encontrado en la API")
            continue

        candidatos_ordenados = sorted(candidatos, key=_fecha_orden)
        if occ >= len(candidatos_ordenados):
            print(f"   ⏳ [{torneo_slug.upper()} J{jor}] {loc} vs {vis} -> Cruce #{occ + 1} aún no publicado en la API")
            continue

        time.sleep(0.25)
        guardar_partido_en_supabase(
            sb, base_v2, id_disp, key, candidatos_ordenados[occ], jor,
            equipos_torneo, partidos_db_map, stats_por_partido,
            torneo_slug=torneo_slug, prefijo_id=prefijo_id, forzar=forzar,
        )


def main():
    forzar = "--forzar" in sys.argv
    modo_vivo = "--vivo" in sys.argv
    esperar = "--esperar" in sys.argv
    liga_arg = None

    args = [a for a in sys.argv[1:] if a not in ("--forzar", "--vivo", "--esperar")]

    if "--liga" in args:
        idx = args.index("--liga")
        if idx + 1 < len(args):
            liga_arg = args[idx + 1].lower().strip()
            args = args[:idx] + args[idx + 2:]

    if liga_arg and liga_arg != "todas" and liga_arg not in TORNEOS_CONFIG:
        sys.exit(f"❌ Torneo inválido '{liga_arg}'. Opciones válidas: {', '.join(TORNEOS_CONFIG.keys())}, todas")

    sb = get_supabase()
    filtro_vivo = None if (not liga_arg or liga_arg == "todas") else liga_arg

    # 1. Si se pasó --vivo explícitamente, corre solo el bucle en vivo
    if modo_vivo:
        sincronizar_en_vivo(sb, esperar_si_vacio=esperar, filtro_liga=filtro_vivo)
        return

    # 2. Si se pasó un ID de partido puntual por argumento
    if args:
        _construir_indice_jugadores(_leer_todo(sb, "jugadores", "id,nombre,apellido,equipo_id"))
        id_disp, key, base_v2 = acceso()
        tor_slug = liga_arg if (liga_arg and liga_arg in TORNEOS_CONFIG) else "superliga"
        cfg = TORNEOS_CONFIG[tor_slug]
        equipos_torneo = _leer_todo(sb, "equipos", "*", eq_col="torneo", eq_val=tor_slug)
        partidos_db_rows = _leer_todo(sb, "partidos", "*", eq_col="torneo", eq_val=tor_slug)
        partidos_db_map = {str(r["id"]): r for r in partidos_db_rows}
        guardar_partido_en_supabase(
            sb, base_v2, id_disp, key, {"IdPartido": args[0]}, 1,
            equipos_torneo, partidos_db_map, {},
            torneo_slug=tor_slug, prefijo_id=cfg["prefijo_id"], forzar=True,
        )
        return

    # 3. Flujo normal: PRIMERO chequea y sigue los partidos en vivo (promoviendo programados ya iniciados)
    print("📡 Verificando partidos en vivo antes de la sincronización general...")
    sincronizar_en_vivo(sb, esperar_si_vacio=False, filtro_liga=filtro_vivo)

    # 4. LUEGO ejecuta la sincronización completa de los torneos
    _construir_indice_jugadores(_leer_todo(sb, "jugadores", "id,nombre,apellido,equipo_id"))
    id_disp, key, base_v2 = acceso()

    torneos_a_correr = list(TORNEOS_CONFIG.keys()) if liga_arg in (None, "todas") else [liga_arg]
    for t_slug in torneos_a_correr:
        sincronizar_torneo_completo(sb, base_v2, id_disp, key, t_slug, forzar=forzar)

    try:
        _sb_retry(lambda: sb.rpc("chequear_partidos_proximos_30m", {}).execute())
    except Exception:
        pass

    print("\n✅ Sincronización completa con Supabase.")


if __name__ == "__main__":
    main()
