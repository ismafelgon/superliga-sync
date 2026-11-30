#!/usr/bin/env python3
"""
Sincroniza partidos, jugadores, estadísticas PFSY y jugadas de anotación en Supabase.
- NUNCA duplica partidos ni filas en jugadores_jornadas.
- Modo en vivo (--vivo): consulta en Supabase qué partidos están en curso y actualiza
  únicamente esos partidos cada 30 segundos.

  pip install supabase requests
  python cab_stats.py                  # Sincronización completa
  python cab_stats.py --vivo           # Bucle cada 30s solo para partidos en curso
  python cab_stats.py --vivo --esperar # Sigue vigilando aunque aún no haya empezado ninguno
  python cab_stats.py --forzar
  python cab_stats.py 123456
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

JORNADAS_DATA = {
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
}

BASE = "https://appaficioncabb.indalweb.net/"
DEBUG = os.environ.get("DEBUG") == "1"
PLATAFORMA = "android"
TIPO_DISPOSITIVO = "movil"
VERSION = "010000"
TIMEOUT = (6, 20)
INTERVALO_VIVO_SEG = 30

_thread_local = threading.local()
_sesion_cache = None


def get_supabase() -> Client:
    return create_client(SUPABASE_URL, SUPABASE_SECRET_KEY)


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


def es_equipo_b(p: dict) -> bool:
    if not isinstance(p, dict):
        return False
    for campo in ("NombreEquipoLocal", "NombreEquipoVisitante", "local", "visitante", "equipolocal", "equipovisitante"):
        nombre = str(p.get(campo) or "").upper()
        if nombre and re.search(r'(?:["\'\-\(\s]|^)B(?:["\'\-\)\s]|$)', nombre):
            return True
    return False


def equipos_coinciden(nombre_a: str, nombre_b: str) -> bool:
    na, nb = normalizar(nombre_a), normalizar(nombre_b)
    if not na or not nb:
        return False
    if na == nb:
        return True
    if re.search(rf"(?:^|\s){re.escape(na)}(?:$|\s)", nb) or re.search(rf"(?:^|\s){re.escape(nb)}(?:$|\s)", na):
        return True
    stop = {"CLUB", "ATLETICO", "SPORTIVO", "DEPORTIVO", "SOCIAL", "Y", "DE", "DEL", "LA", "EL", "ROSARIO", "BBC"}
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
    """Normaliza los minutos jugados a formato MM:SS desde segundos, decimal o texto."""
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
        now = datetime.now()
        y, mo, d = now.year, now.month, now.day
    if h is None:
        h, mi = 21, 0
    return f"{y:04d}-{mo:02d}-{d:02d}T{h:02d}:{mi:02d}:00-03:00"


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
    intentos = [
        ("envivo/estadisticas.ashx", {"id_partido": id_partido}),
        ("envivo/estadisticas.ashx", {"idpartido": id_partido}),
        ("envivo/partido.ashx", {"id_partido": id_partido}),
        ("envivo/partido.ashx", {"idpartido": id_partido}),
        ("partidos.ashx", {"accion": "detalle", "id_partido": id_partido}),
    ]
    for ep, extra in intentos:
        try:
            d = post_seguro(base_v2 + ep, {"id_dispositivo": id_disp, "key": key, **extra})
            if isinstance(d, dict) and d.get("resultado") == "correcto" and d.get("error") != "sin datos":
                return d
        except SystemExit:
            raise
        except Exception as e:
            if DEBUG:
                print(f"      [DEBUG] {ep} -> {e}")
    return None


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
    base = {"id_dispositivo": id_disp, "key": key}
    catalogo = {}
    objetivo = normalizar(filtro_torneo or "")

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
    return list(catalogo.values())


def _obtener_fixture_por_equipos(base_v2, id_disp, key, equipos_db: list) -> list:
    catalogo = {}
    base = {"id_dispositivo": id_disp, "key": key}
    for eq in equipos_db:
        eid = str(eq.get("id") or "").strip()
        if not eid or not eid.isdigit():
            continue
        try:
            f = post_seguro(base_v2 + "equipo.ashx", {**base, "accion": "fasesGrupos", "id_equipo": eid})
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
            payload = {"accion": "horariosJornadas", "id_equipo": eid, "id_fase": idf, "id_grupo": g, "id_ronda": r,
                       "fecha_inicial": "2026-01-01 00:00", "fecha_final": "2026-12-31 23:59"}
            try:
                d = post_seguro(base_v2 + "equipo.ashx", {**base, **payload})
                for raw in _recolectar_partidos_flex(d):
                    np = _normalizar_flex(raw)
                    if np["IdPartido"] and not es_equipo_b(np):
                        catalogo[np["IdPartido"]] = np
            except Exception:
                pass
    return list(catalogo.values())


# ==============================================================================
# EXTRACCIÓN Y SUBIDA A SUPABASE
# ==============================================================================
_CLAVES_JUGADA = {"accion_tipo", "accion", "tipo_accion", "id_accion", "idaccion", "puntos", "tanteo_local", "marcador_local"}


def _buscar_jugadas(o, out=None):
    out = [] if out is None else out
    if isinstance(o, list):
        if o and all(isinstance(x, dict) for x in o) and any(
            _CLAVES_JUGADA & {k.lower() for k in x} for x in o
        ):
            out.extend(o)
        else:
            for v in o:
                _buscar_jugadas(v, out)
    elif isinstance(o, dict):
        for v in o.values():
            _buscar_jugadas(v, out)
    return out


def _orden_jugada(j):
    low = {k.lower(): v for k, v in j.items()}

    def num_val(*ks):
        for k in ks:
            v = low.get(k)
            if v not in (None, ""):
                s = str(v).replace(",", ".").strip()
                if ":" in s:
                    ps = [re.sub(r"\D", "", x) for x in s.split(":")]
                    ps = [int(x) for x in ps if x != ""]
                    if len(ps) == 2:
                        return -(ps[0] * 60 + ps[1])
                try:
                    return float(s)
                except Exception:
                    pass
        return 0.0

    id_sec = num_val("id_jugada", "idjugada", "orden", "secuencia", "id")
    per = num_val("periodo", "cuarto", "parte")
    seg = num_val("segundos", "tiempo", "minuto", "minutos")
    m_loc, m_vis = _marcador(low)
    suma_marc = _to_int(m_loc, 0) + _to_int(m_vis, 0)
    return (per, suma_marc, id_sec if id_sec > 0 else seg)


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


def _marcador(low: dict):
    loc = vis = None
    for k, v in low.items():
        if v in (None, "") or not re.search(r"(punt|tanteo|marcador|resultado)", k):
            continue
        if "local" in k:
            loc = v
        elif "visit" in k:
            vis = v
    return loc, vis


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


def _leer_todo(sb, tabla, cols="*"):
    out, i = [], 0
    while True:
        r = sb.table(tabla).select(cols).range(i, i + 999).execute().data or []
        out += r
        if len(r) < 1000:
            return out
        i += 1000


def _construir_indice_jugadores(rows):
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

    if jid_api:
        for jid, info in jugadores_map.items():
            if jid == jid_api or info.get("api_id") == jid_api:
                return jid, info

    if dorsal and hint:
        for jid, info in jugadores_map.items():
            if info["equipo_id"] == hint and info.get("dorsal") == dorsal:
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


def _resolver_equipo_id(nombre: str, id_api: str, equipos_db: list) -> str:
    if id_api:
        for eq in equipos_db:
            if str(eq["id"]) == str(id_api):
                return str(eq["id"])
    for eq in equipos_db:
        if equipos_coinciden(nombre, eq.get("nombre", "")):
            return str(eq["id"])
    return limpiar_id(id_api or normalizar(nombre).replace(" ", "_"))


def _nombre_apellido_coma(nombre_raw: str) -> str:
    txt = re.sub(r"\s+", " ", str(nombre_raw or "")).strip().upper()
    if not txt or "," in txt:
        return txt
    partes = txt.split(" ")
    if len(partes) >= 2:
        return f"{partes[-1]}, {' '.join(partes[:-1])}"
    return txt


_warn_jug = [False]


def _obtener_todas_las_jugadas_api(base_v2, id_disp, key, partido_id_api, datos):
    fuentes = []
    if datos:
        fuentes.append(datos)

    endpoints = [
        ("envivo/jugadas.ashx", {"id_partido": partido_id_api}),
        ("envivo/jugadas.ashx", {"idpartido": partido_id_api}),
        ("envivo/partido.ashx", {"id_partido": partido_id_api}),
        ("envivo/partido.ashx", {"idpartido": partido_id_api}),
        ("envivo/playbyplay.ashx", {"id_partido": partido_id_api}),
    ]
    for ep, extra in endpoints:
        try:
            res = post_seguro(base_v2 + ep, {"id_dispositivo": id_disp, "key": key, **extra})
            if isinstance(res, dict) and res.get("resultado") == "correcto":
                fuentes.append(res)
        except SystemExit:
            raise
        except Exception:
            pass

    jugadas_unicas = []
    vistos = set()
    for d in fuentes:
        for j in _buscar_jugadas(d):
            low = {k.lower(): v for k, v in j.items()}
            clave_unica = (
                str(low.get("id_jugada") or low.get("idjugada") or low.get("id") or ""),
                str(low.get("periodo") or low.get("cuarto") or ""),
                str(low.get("segundos") or low.get("tiempo") or low.get("minuto") or ""),
                str(low.get("accion_tipo") or low.get("accion") or ""),
                str(_marcador(low)),
                str(low.get("id_jugador") or low.get("idjugador") or low.get("jugador") or low.get("nombre") or ""),
            )
            if clave_unica not in vistos:
                vistos.add(clave_unica)
                jugadas_unicas.append(j)

    return jugadas_unicas


def procesar_jugadas_anotacion(sb: Client, base_v2, id_disp, key, partido_id_api, partido_id_db, local_id, visit_id, datos, jugadores_map):
    jugadas_raw = _obtener_todas_las_jugadas_api(base_v2, id_disp, key, partido_id_api, datos)
    if not jugadas_raw:
        return 0

    jugadas_raw = sorted(jugadas_raw, key=_orden_jugada)

    filas_jugadas = []
    prev_loc = prev_vis = orden = 0

    for j in jugadas_raw:
        low = {k.lower(): v for k, v in j.items()}
        accion_tipo = str(low.get("accion_tipo") or low.get("accion") or "").upper()

        if any(neg in accion_tipo for neg in ("FALLAD", "ERRAD", "NO ANOT", "REBOTE", "FALTA", "PERDIDA", "ROBO", "TAPON", "CAMBIO", "TIEMPO")):
            m_loc_raw, m_vis_raw = _marcador(low)
            if m_loc_raw is not None and m_vis_raw is not None:
                prev_loc = max(prev_loc, _to_int(m_loc_raw, prev_loc))
                prev_vis = max(prev_vis, _to_int(m_vis_raw, prev_vis))
            continue

        m_loc_raw, m_vis_raw = _marcador(low)
        has_score = m_loc_raw is not None and m_vis_raw is not None
        pts = 0
        if has_score:
            cur_loc = _to_int(m_loc_raw, prev_loc)
            cur_vis = _to_int(m_vis_raw, prev_vis)
            diff_loc = cur_loc - prev_loc
            diff_vis = cur_vis - prev_vis
            if diff_loc > 0 and diff_vis == 0:
                pts = diff_loc
            elif diff_vis > 0 and diff_loc == 0:
                pts = diff_vis
            else:
                pts = max(diff_loc, diff_vis)
        else:
            cur_loc, cur_vis = prev_loc, prev_vis
            if low.get("puntos") not in (None, "", 0, "0"):
                pts = _to_int(low.get("puntos"), 0)
            elif "3" in accion_tipo or "TRIPLE" in accion_tipo:
                pts = 3
            elif "2" in accion_tipo or "DOBLE" in accion_tipo or "MATE" in accion_tipo or "VOLCADA" in accion_tipo:
                pts = 2
            elif "1" in accion_tipo or "LIBRE" in accion_tipo:
                pts = 1

        if pts not in (1, 2, 3):
            if has_score:
                prev_loc = max(prev_loc, cur_loc)
                prev_vis = max(prev_vis, cur_vis)
            continue

        lado = str(low.get("equipo") or low.get("lado") or "").upper()
        id_eq_raw = str(low.get("id_equipo") or low.get("idequipo") or "").strip()
        hint = ""
        if id_eq_raw == local_id or lado in ("L", "LOCAL", "1"):
            hint = local_id
        elif id_eq_raw == visit_id or lado in ("V", "VISITANTE", "2"):
            hint = visit_id
        elif has_score and (cur_loc - prev_loc) == pts:
            hint = local_id
        elif has_score and (cur_vis - prev_vis) == pts:
            hint = visit_id

        jid_raw, j_info = _jugador_de_jugada(low, jugadores_map, hint)
        if not jid_raw:
            jid_raw = ""
            if not _warn_jug[0]:
                _warn_jug[0] = True
                print(f"   ⚠️  Jugada sin jugador reconocido: {json.dumps(j, ensure_ascii=False)[:400]}")
        eq_id = j_info["equipo_id"] if jid_raw else (hint or local_id)

        if not has_score:
            if eq_id == local_id:
                cur_loc += pts
            else:
                cur_vis += pts

        prev_loc, prev_vis = cur_loc, cur_vis

        nombre_jug = j_info["nombre"] if jid_raw else (j_info or "JUGADOR")
        nombre_jug = _nombre_apellido_coma(nombre_jug)

        orden += 1
        filas_jugadas.append({
            "id": _jugada_row_id(partido_id_db, orden),
            "partido_id": partido_id_db,
            "orden": orden,
            "equipo_id": eq_id,
            "jugador_id": jid_raw,
            "jugador_nombre": nombre_jug,
            "puntos_sumados": pts,
            "marcador_local": cur_loc,
            "marcador_visitante": cur_vis,
            "periodo": _to_int(low.get("periodo") or low.get("cuarto") or 1, 1),
        })

    sb.table("partidos_jugadas").delete().eq("partido_id", partido_id_db).execute()
    for i in range(0, len(filas_jugadas), 500):
        sb.table("partidos_jugadas").upsert(filas_jugadas[i:i + 500]).execute()
    return len(filas_jugadas)


def _buscar_partido_existente(id_api: str, jornada_num: int, loc_id: str, vis_id: str, pts_loc: int, pts_vis: int, partidos_db_map: dict):
    if id_api in partidos_db_map:
        return partidos_db_map[id_api]
    for prow in partidos_db_map.values():
        if str(prow.get("local_id") or "") == loc_id and str(prow.get("visitante_id") or "") == vis_id:
            if _to_int(prow.get("jornada"), 0) == jornada_num:
                return prow
            if pts_loc > 0 and pts_vis > 0 and _to_int(prow.get("puntos_local"), -1) == pts_loc and _to_int(prow.get("puntos_visitante"), -1) == pts_vis:
                return prow
    return None


def _detectar_estado_y_cuarto(est_meta: str, datos: dict | None, pts_loc: int, pts_vis: int, tiene_stats: bool) -> str:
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

    if en_vivo_flag or any(k in combinado for k in ("VIVO", "CURSO", "JUGANDO", "CUARTO", "DESCANSO", "PRORROGA", "1C", "2C", "3C", "4C", "TE")) or tiene_stats or pts_loc > 0 or pts_vis > 0:
        if periodo_actual == 0:
            for c_num in (5, 4, 3, 2, 1):
                if f"{c_num}C" in combinado or f"CUARTO {c_num}" in combinado:
                    periodo_actual = c_num
                    break
            if periodo_actual == 0 and ("PRORROGA" in combinado or "TE" in combinado):
                periodo_actual = 5
        return f"en_curso_{periodo_actual}" if periodo_actual > 0 else "en_curso"

    return "programado"


def guardar_partido_en_supabase(sb: Client, base_v2, id_disp, key, p_meta, jornada_num, equipos_db, partidos_db_map, stats_por_partido, forzar=False):
    if es_equipo_b(p_meta):
        return

    id_partido_api = limpiar_id(p_meta.get("IdPartido"))
    if not id_partido_api:
        return

    loc_nombre = str(p_meta.get("NombreEquipoLocal") or "").strip()
    vis_nombre = str(p_meta.get("NombreEquipoVisitante") or "").strip()
    loc_id = _resolver_equipo_id(loc_nombre, str(p_meta.get("IdEquipoLocal") or ""), equipos_db)
    vis_id = _resolver_equipo_id(vis_nombre, str(p_meta.get("IdEquipoVisitante") or ""), equipos_db)

    res = p_meta.get("Resultados") if isinstance(p_meta.get("Resultados"), dict) else {}
    pts_loc = _to_int(res.get("ResultadoLocal"), 0)
    pts_vis = _to_int(res.get("ResultadoVisitante"), 0)
    est_raw = str(p_meta.get("Estado") or "").strip()
    hora_meta = str(p_meta.get("Hora") or "").strip()

    ya_en_db = _buscar_partido_existente(id_partido_api, jornada_num, loc_id, vis_id, pts_loc, pts_vis, partidos_db_map)
    partido_existe = ya_en_db is not None
    id_partido_db = str(ya_en_db["id"]) if partido_existe else id_partido_api
    estado_previo = str(ya_en_db.get("estado") or "").lower() if partido_existe else ""

    filas_existentes_db = stats_por_partido.get(id_partido_db, []) if partido_existe else []
    tiene_stats_en_db = len(filas_existentes_db) > 0
    filas_con_cero = [r for r in filas_existentes_db if _es_tiempo_cero(r.get("tiempo_jugado"))]

    esta_en_curso_previo = estado_previo.startswith("en_curso") or estado_previo.startswith("en curso")
    necesita_stats_nuevos = not partido_existe or not tiene_stats_en_db
    necesita_fix_minutos = tiene_stats_en_db and len(filas_con_cero) > 0
    necesita_jugadas = forzar or esta_en_curso_previo or not partido_existe or not ya_en_db.get("_jugadas_completas")

    if partido_existe and estado_previo == "terminado" and not necesita_stats_nuevos and not necesita_fix_minutos and not necesita_jugadas:
        print(f"   ⏭️  [J{jornada_num}] {loc_nombre} vs {vis_nombre} -> Ya agregado")
        return

    datos = probar_variantes(base_v2, id_disp, key, id_partido_api)

    hora_acta = ""
    fecha_acta = ""

    if datos:
        part_info = datos.get("partido") or {}
        est_info = datos.get("estadisticas") or {}
        loc_nombre = loc_nombre or str(part_info.get("local") or est_info.get("equipolocal") or "").strip()
        vis_nombre = vis_nombre or str(part_info.get("visitante") or est_info.get("equipovisitante") or "").strip()
        loc_id = _resolver_equipo_id(loc_nombre, str(part_info.get("idlocal") or loc_id), equipos_db)
        vis_id = _resolver_equipo_id(vis_nombre, str(part_info.get("idvisitante") or vis_id), equipos_db)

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
        if eid and not any(str(e["id"]) == eid for e in equipos_db):
            abrev = "".join(w[0] for w in normalizar(enom).split()[:3]) or eid[:3].upper()
            nuevo_eq = {"id": eid, "nombre": enom or eid, "abreviacion": abrev}
            sb.table("equipos").upsert(nuevo_eq).execute()
            equipos_db.append(nuevo_eq)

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

    if pts_loc == 0 and suma_pts_loc > 0:
        pts_loc = suma_pts_loc
    if pts_vis == 0 and suma_pts_vis > 0:
        pts_vis = suma_pts_vis

    estado_db = _detectar_estado_y_cuarto(est_raw, datos, pts_loc, pts_vis, bool(stats_upserts))
    es_en_curso = estado_db.startswith("en_curso")
    fecha_iso = _parse_fecha_iso(fecha_acta or p_meta.get("Fecha"), hora_acta or hora_meta)

    partido_row = {
        "id": id_partido_db, "jornada": jornada_num, "local_id": loc_id, "visitante_id": vis_id,
        "puntos_local": pts_loc, "puntos_visitante": pts_vis, "estado": estado_db, "fecha": fecha_iso,
    }

    if not partido_existe:
        sb.table("partidos").insert(partido_row).execute()
    elif estado_previo != "terminado":
        sb.table("partidos").update({
            "puntos_local": pts_loc,
            "puntos_visitante": pts_vis,
            "estado": estado_db,
        }).eq("id", id_partido_db).execute()

    if datos and not stats_upserts:
        print(f"   ⚠️  [J{jornada_num}] {loc_nombre} vs {vis_nombre}: acta sin jugadores reconocidos. Claves: {list(datos.keys())[:15]}")

    if not datos or not stats_upserts:
        partido_row["_jugadas_completas"] = False
        partidos_db_map[id_partido_db] = partido_row
        if not partido_existe:
            print(f"   📅 [J{jornada_num}] {loc_nombre} vs {vis_nombre} ({fecha_iso[:16]}) -> '{estado_db}'")
        elif es_en_curso:
            print(f"   🔴 [J{jornada_num}] {loc_nombre} {pts_loc}-{pts_vis} {vis_nombre} -> '{estado_db}'")
        else:
            print(f"   ⏭️  [J{jornada_num}] {loc_nombre} vs {vis_nombre} -> Sin acta finalizada aún")
        return

    acciones_hechas = []

    if necesita_stats_nuevos or es_en_curso or esta_en_curso_previo:
        try:
            nuevos = list(jugadores_upserts.values())
            if nuevos:
                sb.table("jugadores").upsert(nuevos).execute()
                _EXISTENTES.update(v["id"] for v in nuevos)
            if necesita_stats_nuevos:
                sb.table("jugadores_jornadas").insert(stats_upserts).execute()
            else:
                sb.table("jugadores_jornadas").upsert(stats_upserts).execute()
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
                    sb.table("jugadores_jornadas").update({
                        "tiempo_jugado": match_st["tiempo_jugado"]
                    }).eq("id", db_row_id).execute()
                    db_row["tiempo_jugado"] = match_st["tiempo_jugado"]
                    actualizados_min += 1

            if actualizados_min > 0:
                acciones_hechas.append(f"{actualizados_min} tiempo_jugado actualizados")
        except Exception as e:
            print(f"   ❌ Error actualizando tiempo_jugado: {e}")

    cant_jugadas = 0
    if necesita_jugadas or es_en_curso:
        try:
            cant_jugadas = procesar_jugadas_anotacion(
                sb=sb, base_v2=base_v2, id_disp=id_disp, key=key,
                partido_id_api=id_partido_api, partido_id_db=id_partido_db,
                local_id=loc_id, visit_id=vis_id, datos=datos, jugadores_map=jugadores_map,
            )
            if cant_jugadas > 0:
                acciones_hechas.append(f"{cant_jugadas} jugadas")
        except Exception as e:
            print(f"   ❌ Error guardando jugadas: {e}")
            cant_jugadas = 0

    partido_row["_jugadas_completas"] = (estado_db == "terminado") and ((cant_jugadas > 0) if necesita_jugadas else True)
    partidos_db_map[id_partido_db] = partido_row

    etiqueta_estado = "🔴 EN CURSO" if es_en_curso else "✔️  Agregado"
    if not partido_existe or es_en_curso:
        detalle = " + ".join(acciones_hechas) if acciones_hechas else "sin cambios"
        print(f"   {etiqueta_estado} [J{jornada_num}] {loc_nombre} {pts_loc}-{pts_vis} {vis_nombre} -> '{estado_db}' ({detalle})")
    elif acciones_hechas:
        print(f"   🔧 [J{jornada_num}] {loc_nombre} {pts_loc}-{pts_vis} {vis_nombre} -> '{estado_db}' ({' + '.join(acciones_hechas)})")
    else:
        print(f"   ⏭️  [J{jornada_num}] {loc_nombre} {pts_loc}-{pts_vis} {vis_nombre} -> Ya agregado")


# ==============================================================================
# MODO EN VIVO (CONSULTA SUPABASE CADA 30S SOLO PARA PARTIDOS EN CURSO)
# ==============================================================================
def _partidos_activos_en_supabase(sb: Client) -> list:
    """Devuelve partidos de Supabase con estado 'en_curso*' o 'programado' cuya hora ya comenzó."""
    rows = _leer_todo(sb, "partidos")
    tz_ar = timezone(timedelta(hours=-3))
    ahora = datetime.now(tz_ar)
    activos = []

    for r in rows:
        est = str(r.get("estado") or "").lower().strip()
        if est == "terminado":
            continue
        if est.startswith("en_curso") or est.startswith("en curso"):
            activos.append(r)
            continue
        if est == "programado":
            f_str = str(r.get("fecha") or "").strip()
            if f_str:
                try:
                    dt_partido = datetime.fromisoformat(f_str.replace("Z", "+00:00"))
                    if dt_partido.tzinfo is None:
                        dt_partido = dt_partido.replace(tzinfo=tz_ar)
                    # Ventana: desde 10 min antes hasta 3 horas después de la hora programada
                    if dt_partido - timedelta(minutes=10) <= ahora <= dt_partido + timedelta(hours=3):
                        activos.append(r)
                except Exception:
                    pass
    return activos


def sincronizar_en_vivo(sb: Client, esperar_si_vacio: bool = False):
    equipos_db = _leer_todo(sb, "equipos")
    equipos_por_id = {str(e["id"]): str(e.get("nombre") or e["id"]) for e in equipos_db}
    _construir_indice_jugadores(_leer_todo(sb, "jugadores", "id,nombre,apellido,equipo_id"))
    id_disp, key, base_v2 = acceso()

    print(f"📡 Modo EN VIVO activo (chequeando Supabase cada {INTERVALO_VIVO_SEG}s)...")

    while True:
        activos = _partidos_activos_en_supabase(sb)
        hora_log = datetime.now().strftime("%H:%M:%S")

        if not activos:
            if not esperar_si_vacio:
                print(f"[{hora_log}] ⏹️  No hay partidos en curso en Supabase. Finalizando modo en vivo.")
                break
            print(f"[{hora_log}] 💤 Sin partidos en curso en Supabase. Reintentando en {INTERVALO_VIVO_SEG}s...")
            time.sleep(INTERVALO_VIVO_SEG)
            continue

        print(f"\n[{hora_log}] 🔴 {len(activos)} partido(s) en seguimiento:")
        ids_activos = [str(p["id"]) for p in activos]

        stats_rows = sb.table("jugadores_jornadas").select(
            "id,partido_id,jugador_id,dorsal,puntos,tiempo_jugado"
        ).in_("partido_id", ids_activos).execute().data or []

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
            jor = _to_int(p.get("jornada"), 1)
            loc_id = str(p.get("local_id") or "")
            vis_id = str(p.get("visitante_id") or "")
            loc_nom = equipos_por_id.get(loc_id, loc_id)
            vis_nom = equipos_por_id.get(vis_id, vis_id)

            p_meta = {
                "IdPartido": pid,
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
                equipos_db=equipos_db, partidos_db_map=partidos_db_map,
                stats_por_partido=stats_por_partido, forzar=True,
            )
            time.sleep(0.25)

        time.sleep(INTERVALO_VIVO_SEG)


# ==============================================================================
# FLUJO PRINCIPAL
# ==============================================================================
def _extraer_cruces_embebidos() -> list:
    mapa = JORNADAS_DATA.get("jornadas") if isinstance(JORNADAS_DATA.get("jornadas"), dict) else JORNADAS_DATA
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
                    loc, vis = partes[0].strip(), partes[1].strip()
            elif isinstance(entry, dict):
                loc = str(entry.get("local") or "").strip()
                vis = str(entry.get("visitante") or "").strip()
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


def main():
    torneo = "ARBB MAYORES MASCULINO 2026"
    forzar = "--forzar" in sys.argv
    modo_vivo = "--vivo" in sys.argv
    esperar = "--esperar" in sys.argv
    args = [a for a in sys.argv[1:] if a not in ("--forzar", "--vivo", "--esperar")]

    if "--torneo" in args:
        idx = args.index("--torneo")
        if idx + 1 < len(args):
            torneo = args[idx + 1]
            args = args[:idx] + args[idx + 2:]

    sb = get_supabase()

    if modo_vivo:
        sincronizar_en_vivo(sb, esperar_si_vacio=esperar)
        return

    equipos_db = _leer_todo(sb, "equipos")
    _construir_indice_jugadores(_leer_todo(sb, "jugadores", "id,nombre,apellido,equipo_id"))
    partidos_db_rows = _leer_todo(sb, "partidos")
    partidos_db_map = {str(r["id"]): r for r in partidos_db_rows}

    stats_rows = _leer_todo(sb, "jugadores_jornadas", "id,partido_id,jugador_id,dorsal,puntos,tiempo_jugado")
    stats_por_partido = {}
    for r in stats_rows:
        pid = str(r.get("partido_id") or "")
        if pid:
            stats_por_partido.setdefault(pid, []).append(r)

    jugadas_rows = _leer_todo(sb, "partidos_jugadas", "id,partido_id,puntos_sumados")
    jugadas_por_partido = {}
    for r in jugadas_rows:
        pid = str(r.get("partido_id") or "")
        if not pid:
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

    id_disp, key, base_v2 = acceso()

    if args and args[0].isdigit():
        guardar_partido_en_supabase(sb, base_v2, id_disp, key, {"IdPartido": args[0]}, 1,
                                    equipos_db, partidos_db_map, stats_por_partido, forzar=True)
        return

    cruces = _extraer_cruces_embebidos()
    if not cruces:
        sys.exit("⚠️ JORNADAS_DATA está vacío.")

    print(f"📋 Cruces en JORNADAS_DATA: {len(cruces)} | Partidos en Supabase: {len(partidos_db_map)} (con stats: {len(stats_por_partido)})")
    fixture_api = _obtener_fixture_por_categoria(base_v2, id_disp, key, torneo)
    if not fixture_api:
        fixture_api = _obtener_fixture_por_equipos(base_v2, id_disp, key, equipos_db)

    print(f"📦 Partidos únicos obtenidos de la API: {len(fixture_api)}")
    objetivo_torneo = normalizar(torneo)

    for c in cruces:
        jor = c["jornada"]
        loc, vis = c["local"], c["visitante"]
        occ = c.get("ocurrencia", 0)

        if c.get("id_partido"):
            guardar_partido_en_supabase(
                sb, base_v2, id_disp, key,
                {"IdPartido": c["id_partido"], "NombreEquipoLocal": loc, "NombreEquipoVisitante": vis},
                jor, equipos_db, partidos_db_map, stats_por_partido, forzar=forzar,
            )
            continue

        candidatos = [
            p for p in fixture_api
            if not es_equipo_b(p)
            and equipos_coinciden(loc, p["NombreEquipoLocal"])
            and equipos_coinciden(vis, p["NombreEquipoVisitante"])
        ]
        if objetivo_torneo and len(candidatos) > 1:
            del_torneo = [p for p in candidatos if objetivo_torneo in normalizar(p.get("Competicion", ""))]
            if del_torneo:
                candidatos = del_torneo

        if not candidatos:
            print(f"   ❓ [J{jor}] {loc} vs {vis} -> No encontrado en la API")
            continue

        candidatos_ordenados = sorted(candidatos, key=_fecha_orden)
        if occ >= len(candidatos_ordenados):
            print(f"   ⏳ [J{jor}] {loc} vs {vis} -> Cruce #{occ + 1} aún no publicado en la API")
            continue

        time.sleep(0.25)
        guardar_partido_en_supabase(sb, base_v2, id_disp, key, candidatos_ordenados[occ], jor,
                                    equipos_db, partidos_db_map, stats_por_partido, forzar=forzar)

    print("\n✅ Sincronización completa con Supabase.")


if __name__ == "__main__":
    main()