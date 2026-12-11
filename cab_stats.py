#!/usr/bin/env python3
"""
Sincroniza partidos, jugadores, estadísticas PFSY y jugadas de anotación en Supabase.
Soporta múltiples torneos ('superliga' y 'primera_a') con ambos calendarios embebidos
en el código (admite tanto nombres completos como abreviaciones en los cruces).

  pip install supabase requests

  Antes de correrlo (PowerShell):
    $env:SUPABASE_SECRET_KEY="tu_clave"

  python cab_stats.py                    # Detecta vivo/próximos 30m automáticamente o sincroniza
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
from datetime import datetime, timedelta, timezone
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from supabase import create_client, Client

SUPABASE_URL = "https://azcaadnopzthgwnqwolt.supabase.co"
SUPABASE_SECRET_KEY = os.environ.get("SUPABASE_SECRET_KEY", "")

ABREVIACIONES_EQUIPOS = {
    "ALB": "alba argentina",
    "ALU": "alumni",
    "ATA": "atalaya",
    "ASC": "atlantic sportsmen club",
    "CAL": "calzada",
    "CAO": "caova",
    "ECH": "echesortu",
    "TAL": "el tala",
    "CAF": "fisherton",
    "GER": "gimnasia y esgrima rosario",
    "GRB": 'gimnasia y esgrima rosario "b"',
    "LIB": "libertad rosario",
    "LRE": "los rosarinos estudiantil",
    "MAC": "maciel",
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
        "ALB vs MAC", "GRB vs PAG", "TAS vs PSM", "ECH vs RED", "USR vs LRE",
        "NOB vs SAL", "SPF vs TRP", "STE vs CAF", "CAL vs LIB"
    ],
    "2": [
        "RED vs TAS", "LRE vs ECH", "SAL vs USR", "TRP vs NOB",
        "CAF vs SPF", "LIB vs STE", "PSM vs PAG", "CAL vs GRB","MAC vs ALB"
    ],
    "3": [
        "STE vs CAL", "SPF vs LIB", "NOB vs CAF", "USR vs TRP",
        "ECH vs SAL", "TAS vs LRE", "PAG vs RED", "GRB vs PSM","MAC vs ALB"
    ],
    "4": [
        "SAL vs TAS", "TRP vs ECH", "CAF vs USR", "LIB vs NOB",
        "CAL vs SPF", "RED vs PSM", "LRE vs PAG", "STE vs GRB","ALB vs MAC"
    ],
    "5": [
        "SPF vs STE", "NOB vs CAL", "USR vs LIB", "ECH vs CAF",
        "TAS vs TRP", "PAG vs SAL", "PSM vs LRE", "GRB vs RED","MAC vs ALB"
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
TZ_AR = timezone(timedelta(hours=-3))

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
        s.hea
