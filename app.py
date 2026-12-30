import os, io, re, requests, math, time, json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from flask import Flask, jsonify, render_template, request, session, redirect
import hmac, secrets
import crezco
from apscheduler.schedulers.background import BackgroundScheduler
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass
import pandas as pd
import pytz

app  = Flask(__name__)
LIMA = pytz.timezone("America/Lima")

# ══════════════════════════════════════════════════════════════
# ACCESO POR USUARIO Y ROL
# Usuarios en la variable de entorno DASH_USERS (nunca en el código):
#   DASH_USERS = "usuario:clave:rol;usuario2:clave2:rol2"
# Roles: admin (ve todo) · finanzas (solo Adm. de Ventas) · marketing (Marketing, Comercial y Crezco)
# · crezco (solo su sección). USUARIO_EXTRA suma accesos a un usuario puntual.
# SECRET_KEY firma la cookie de sesión: si no se define, las sesiones se
# pierden cada vez que el servidor se reinicia.
# Sin DASH_USERS el login queda desactivado (para desarrollo local).
# ══════════════════════════════════════════════════════════════
app.secret_key = os.getenv("SECRET_KEY") or secrets.token_hex(32)
app.config.update(
    PERMANENT_SESSION_LIFETIME=timedelta(hours=12),
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    SESSION_COOKIE_SECURE=os.getenv("SESSION_COOKIE_SECURE", "1") == "1" and bool(os.getenv("PORT")),
)

# Qué ve cada rol: secciones del menú (ids de nav) y endpoints de datos permitidos.
# None = todo.
ROLES = {
    "admin": {"secciones": None, "apis": None},
    "finanzas": {
        "secciones": ["admventas"],
        "apis": {"/api/status", "/api/ventas", "/api/ingreso_deposito", "/api/flujo_caja",
                 "/api/meta_cobranza", "/api/escritura_publica", "/api/refresh", "/api/me"},
    },
    "marketing": {
        "secciones": ["funnelmkt", "director", "crezco"],   # director = Comercial
        "apis": {"/api/status", "/api/me", "/api/refresh", "/api/funnel", "/api/ventas", "/api/campanas",
                 "/api/prospectos", "/api/desistimientos", "/api/visitas", "/api/inversion", "/api/stock",
                 "/api/meta_ads", "/api/meta_anuncios", "/api/generar_ppt_marketing", "/api/analizar_ia", "/api/chat_ia",
                 "/api/crezco"},
    },
    # Aliado comercial externo: solo su sección y solo los datos de su comunidad.
    "crezco": {"secciones": ["crezco"], "apis": {"/api/status", "/api/me", "/api/crezco"}},
}

# Accesos que se suman a un usuario puntual (además de los de su rol).
# cobranza (Camila) registra el pago de las comisiones de Crezco, ve Comercial
# (director) y puede correr el ETL.
USUARIO_EXTRA = {
    "cobranza": {"secciones": ["crezco", "director"],
                 "apis": {"/api/crezco", "/api/crezco/comision", "/api/crezco/proyeccion",
                          "/api/stock", "/api/visitas", "/api/etl/estado", "/api/etl/correr"},
                 "permisos": {"comisiones", "etl"}},
}

def _cargar_usuarios():
    users = {}
    for item in os.getenv("DASH_USERS", "").split(";"):
        partes = [x.strip() for x in item.split(":")]
        if len(partes) != 3 or not partes[0] or not partes[1]:
            continue
        usuario, clave, rol = partes
        if rol not in ROLES:
            print(f"   [auth] rol desconocido '{rol}' para '{usuario}': se ignora")
            continue
        users[usuario.lower()] = {"clave": clave, "rol": rol}
    return users

USERS = _cargar_usuarios()
AUTH_ON = bool(USERS)
if not AUTH_ON:
    print("   [auth] DASH_USERS vacío: login DESACTIVADO (cualquiera con el link ve todo)")

def _usuario_actual():
    u = session.get("user")
    return u if u in USERS else None

def _accesos(u):
    """(secciones, apis, permisos) del usuario: su rol + USUARIO_EXTRA.
    None en secciones/apis = todo. Permisos: comisiones, eventos."""
    rol = USERS[u]["rol"]
    cfg = ROLES.get(rol) or {}
    secs, apis = cfg.get("secciones"), cfg.get("apis")
    permisos = {"comisiones", "eventos", "etl"} if rol == "admin" else set()
    extra = USUARIO_EXTRA.get(u) or {}
    if secs is not None:
        secs = list(secs) + [x for x in extra.get("secciones", []) if x not in secs]
    if apis is not None:
        apis = set(apis) | set(extra.get("apis", set()))
    permisos |= set(extra.get("permisos", set()))
    return secs, apis, permisos

def _me():
    if not AUTH_ON:
        return {"auth": False, "user": None, "rol": "admin", "secciones": None, "apis": None,
                "permisos": ["comisiones", "eventos", "etl"]}
    u = _usuario_actual()
    if not u:
        return {"auth": True, "user": None, "rol": None, "secciones": [], "apis": [], "permisos": []}
    secs, apis, permisos = _accesos(u)
    return {"auth": True, "user": u, "rol": USERS[u]["rol"], "secciones": secs,
            "apis": sorted(apis) if apis is not None else None, "permisos": sorted(permisos)}

def _puede(permiso):
    if not AUTH_ON:
        return True
    u = _usuario_actual()
    return bool(u) and permiso in _accesos(u)[2]

@app.before_request
def _control_acceso():
    if not AUTH_ON:
        return
    ruta = request.path
    if ruta in ("/login", "/logout", "/favicon.ico") or ruta.startswith("/static/"):
        return
    u = _usuario_actual()
    if not u:
        if ruta.startswith("/api/"):
            return jsonify({"error": "no autenticado"}), 401
        return redirect("/login")
    apis = _accesos(u)[1]
    if apis is not None and ruta.startswith("/api/") and ruta not in apis:
        return jsonify({"error": "sin permiso"}), 403

_login_intentos = {}  # ip -> [timestamps] (freno simple a intentos repetidos)

@app.route("/login", methods=["GET", "POST"])
def login():
    if not AUTH_ON:
        return redirect("/")
    error = ""
    if request.method == "POST":
        ip = request.headers.get("X-Forwarded-For", request.remote_addr or "").split(",")[0].strip()
        ahora = time.time()
        recientes = [t for t in _login_intentos.get(ip, []) if ahora - t < 600]
        if len(recientes) >= 10:
            error = "Demasiados intentos. Espera unos minutos."
        else:
            usuario = (request.form.get("usuario") or "").strip().lower()
            clave = request.form.get("clave") or ""
            info = USERS.get(usuario)
            if info and hmac.compare_digest(info["clave"].encode(), clave.encode()):
                _login_intentos.pop(ip, None)
                session.clear()
                session.permanent = True
                session["user"] = usuario
                return redirect("/")
            recientes.append(ahora)
            _login_intentos[ip] = recientes
            error = "Usuario o contraseña incorrectos."
    return render_template("login.html", error=error, usuario=(request.form.get("usuario") or "").strip()[:60])

@app.route("/logout")
def logout():
    session.clear()
    return redirect("/login" if AUTH_ON else "/")

@app.route("/api/me")
def api_me():
    return jsonify(_me())

def _limpiar_token(v):
    """Un espacio, salto de línea o comilla pegado con el token hace que Meta
    responda "Malformed access token": se quita todo lo que no sea letra o número."""
    return re.sub(r"[^A-Za-z0-9]", "", v or "")

META_ACCESS_TOKEN = _limpiar_token(os.getenv("META_ACCESS_TOKEN", ""))
META_ACCESS_TOKEN_MIRANO_BM = _limpiar_token(os.getenv("META_ACCESS_TOKEN_MIRANO_BM", ""))
META_API_VERSION = "v21.0"
META_ADS_PROJECTS = [
    {"id": "322739664119423",  "label": "HELIO - SANTA BEATRIZ", "token": META_ACCESS_TOKEN},
    {"id": "992112534609798",  "label": "LOMAS DE CARABAYLLO",    "token": META_ACCESS_TOKEN},
    {"id": "1715327522558274", "label": "SUNNY",                  "token": META_ACCESS_TOKEN_MIRANO_BM},
    {"id": "980901671201759",  "label": "DOMINGO ORUE",           "token": META_ACCESS_TOKEN_MIRANO_BM},
    {"id": "474169308224886",  "label": "LITORAL 900",            "token": META_ACCESS_TOKEN},
]
_meta_ads_cache = {}
_meta_ultimo_ok = {}  # (período, cuenta) -> última lectura buena
META_ADS_CACHE_TTL = 300  # 5 min

# Hoja de Meta de Cobranza (Proyecto/Mes/Unidades/Monto Soles/Monto Dólares) —
# la mantiene el usuario a mano, no pasa por el ETL. Se lee en vivo (export CSV
# público de Google Sheets) con un cache corto, para reflejar sus ediciones sin
# esperar al próximo corte del ETL.
META_COBRANZA_SHEET_ID = "1JIEEGPxJvCHvmGvVE6Zp9wBPUVXEF-iXy8FNaWr1PPI"
META_COBRANZA_GID = "620141088"
_meta_cobranza_cache = {"data": [], "ts": 0}
META_COBRANZA_CACHE_TTL = 300  # 5 min
META_LEAD_ACTION_TYPES = ["onsite_conversion.lead_grouped", "lead"]
META_WHATSAPP_ACTION_TYPES = ["onsite_conversion.messaging_conversation_started_7d"]


META_ESTADO_ES = {
    "ACTIVE": "Activa", "PAUSED": "Pausada", "ARCHIVED": "Archivada",
    "DELETED": "Eliminada", "PENDING_REVIEW": "En revisión",
    "DISAPPROVED": "Rechazada", "CAMPAIGN_PAUSED": "Pausada",
    "ADSET_PAUSED": "Pausada", "IN_PROCESS": "En proceso",
    "WITH_ISSUES": "Con problemas",
}


def _extract_meta_action(actions, types):
    for t in types:
        for a in actions:
            if a.get("action_type") == t:
                try:
                    return float(a["value"])
                except (TypeError, ValueError):
                    return 0
    return 0


class MetaError(Exception):
    """Error de Meta con un mensaje apto para mostrar (nunca lleva el token)."""


# Fallas pasajeras de Meta (caída momentánea o límite de consultas): se reintenta
META_ERR_PASAJERO = {1, 2, 4, 17, 32, 341, 613, 80000, 80004}


def _meta_get(url, params):
    """GET a Meta con hasta 3 intentos si la falla es pasajera."""
    for intento in range(3):
        try:
            j = requests.get(url, params=params, timeout=40).json()
        except (requests.RequestException, ValueError) as e:
            # el texto de la excepción trae la URL con el token: no se propaga
            err, pasajero = f"No se pudo conectar con Meta ({type(e).__name__}).", True
        else:
            if "error" not in j:
                return j
            e = j["error"]
            pasajero = e.get("code") in META_ERR_PASAJERO or bool(e.get("is_transient"))
            if e.get("code") == 190:
                err = "Meta rechazó el token de esta cuenta: hay que volver a copiarlo completo en Railway."
            elif e.get("code") in (4, 17, 32, 613, 80000, 80004):
                err = "Meta limitó las consultas por un momento. Vuelve a intentar en unos minutos."
            else:
                err = re.sub(r"EAA[A-Za-z0-9]+", "***", e.get("message") or "Error de Meta")
        if not pasajero or intento == 2:
            raise MetaError(err)
        time.sleep(1.5 * (intento + 1))


def _meta_paginate(url, params):
    out = []
    while True:
        j = _meta_get(url, params)
        out.extend(j.get("data", []))
        next_url = j.get("paging", {}).get("next")
        if not next_url:
            break
        url, params = next_url, {}
    return out


def _meta_row_metrics(row):
    actions = row.get("actions", [])
    spend = float(row.get("spend") or 0)
    leads = _extract_meta_action(actions, META_LEAD_ACTION_TYPES)
    whats = _extract_meta_action(actions, META_WHATSAPP_ACTION_TYPES)
    return spend, leads, whats


def _fetch_meta_account(account_id, since, until, token):
    base = f"https://graph.facebook.com/{META_API_VERSION}/act_{account_id}"
    time_range = json.dumps({"since": since, "until": until})

    camp_insights = _meta_paginate(base + "/insights", {
        "level": "campaign",
        "fields": "campaign_id,campaign_name,spend,actions,impressions,clicks",
        "time_range": time_range, "limit": 200, "access_token": token,
    })
    camp_meta_rows = _meta_paginate(base + "/campaigns", {
        "fields": "id,effective_status,daily_budget,lifetime_budget",
        "limit": 200, "access_token": token,
    })
    camp_meta = {c["id"]: c for c in camp_meta_rows}
    ad_insights = _meta_paginate(base + "/insights", {
        "level": "ad",
        "fields": "ad_id,ad_name,spend,actions",
        "time_range": time_range, "limit": 500, "access_token": token,
    })
    # Conjuntos de anuncios: para cruzarlos con el CRM por utm_campaign / utm_term
    adset_insights = _meta_paginate(base + "/insights", {
        "level": "adset",
        "fields": "adset_id,adset_name,campaign_name,spend,actions,impressions,clicks",
        "time_range": time_range, "limit": 500, "access_token": token,
    })
    try:
        adset_meta = {a["id"]: a for a in _meta_paginate(base + "/adsets", {
            "fields": "id,effective_status,daily_budget", "limit": 500, "access_token": token,
        })}
    except Exception:
        adset_meta = {}

    campaigns = []
    for row in camp_insights:
        spend, leads, whats = _meta_row_metrics(row)
        impresiones = float(row.get("impressions") or 0)
        clicks = float(row.get("clicks") or 0)
        resultados = leads + whats
        meta = camp_meta.get(row.get("campaign_id"), {})
        daily_budget = meta.get("daily_budget")
        campaigns.append({
            "nombre": row.get("campaign_name", ""),
            "estado": meta.get("effective_status", ""),
            "gasto": spend, "leads": leads, "whatsapp": whats, "resultados": resultados,
            "cpl": (spend / resultados) if resultados else None,
            "impresiones": impresiones, "clicks": clicks,
            "cpm": (spend / impresiones * 1000) if impresiones else None,
            "cpc": (spend / clicks) if clicks else None,
            "daily_budget": (float(daily_budget) / 100) if daily_budget else None,
        })

    ads = []
    for row in ad_insights:
        spend, leads, whats = _meta_row_metrics(row)
        resultados = leads + whats
        ads.append({
            "nombre": row.get("ad_name", ""),
            "gasto": spend, "resultados": resultados,
            "cpl": (spend / resultados) if resultados else None,
        })

    daily_rows = _meta_paginate(base + "/insights", {
        "level": "account",
        "fields": "spend,actions",
        "time_increment": "1",
        "time_range": time_range, "limit": 200, "access_token": token,
    })
    daily = []
    for row in sorted(daily_rows, key=lambda r: r.get("date_start", "")):
        spend, leads, whats = _meta_row_metrics(row)
        resultados = leads + whats
        daily.append({
            "fecha": row.get("date_start", ""),
            "gasto": spend, "resultados": resultados,
            "cpl": (spend / resultados) if resultados else None,
        })

    adsets = []
    for row in adset_insights:
        spend, leads, whats = _meta_row_metrics(row)
        resultados = leads + whats
        meta = adset_meta.get(row.get("adset_id"), {})
        adsets.append({
            "nombre": row.get("adset_name", ""),
            "campana": row.get("campaign_name", ""),
            "estado": meta.get("effective_status", ""),
            "gasto": spend, "resultados": resultados,
            "cpl": (spend / resultados) if resultados else None,
        })

    return campaigns, ads, daily, adsets

# ─── SHEET CONFIG ────────────────────────────────────────────
SHEET_ID = "1JIEEGPxJvCHvmGvVE6Zp9wBPUVXEF-iXy8FNaWr1PPI"

TABS = {
    "ventas":      "0",
    "stock":       "1349464723",
    "prospectos":  "1786726820",
    "visitas":     "865520375",
    "meta_ads":    "1427834245",
    "ingreso_deposito": "457505928",
    "inversion":   "515829502",
    "flujo_caja":  "961281144",
    "presupuesto": "485749651",
    "mercado":     "477763204",
    "escritura_publica": "844322575",
}

TARGET_PROJECTS = [
    'SUNNY', 'LITORAL 900',
    'HELIO - SANTA BEATRIZ',
    'LOMAS DE CARABAYLLO 4',
    'LOMAS DE CARABAYLLO 5',
    'DOMINGO ORUE',
]


_ALLOWED_PROJECTS = {p.upper() for p in TARGET_PROJECTS if 'LOMAS' not in p}

def _normalizar_proyectos(registros, lomas_etapa_fija=None):
    """Whitelist de proyectos: renombra Lomas por etapa, descarta todo lo demás.

    lomas_etapa_fija: si se indica (ej. "5"), todo registro de Lomas se asigna a
    esa etapa (prospectos/visitas no distinguen etapa 4 o 5 en el Sheet).
    """
    result = []
    for r in registros:
        proj = str(r.get("Proyecto", "")).upper().strip()
        if "LOMAS DE CARABAYLLO" in proj:
            if lomas_etapa_fija:
                num = lomas_etapa_fija
            else:
                # Buscar número 4 o 5 en el nombre del proyecto o en Etapa
                m = re.search(r'\b(4|5)\b', proj) or re.search(r'\d+', str(r.get("Etapa", "")))
                num = m.group() if m else ""
            if num in ("4", "5"):
                r = dict(r)
                r["Proyecto"] = f"LOMAS DE CARABAYLLO {num}"
                result.append(r)
            # Etapas anteriores (1, 2, 3) o sin etapa identificable: fuera de
            # alcance del dashboard (solo se maneja Lomas 4 y 5) - se descartan
            # en vez de quedar como un 3er proyecto "LOMAS DE CARABAYLLO"
            # genérico ambiguo en las tablas por proyecto.
        elif proj in _ALLOWED_PROJECTS:
            result.append(r)
    return result

# ─── CACHE ───────────────────────────────────────────────────
_cache = {k: [] for k in TABS}
_cache["updated_at"] = None


# ══════════════════════════════════════════════════════════════
# LECTURA DE SHEETS
# ══════════════════════════════════════════════════════════════

def csv_url(gid):
    from time import time
    return (f"https://docs.google.com/spreadsheets/d/{SHEET_ID}"
            f"/export?format=csv&gid={gid}&ts={int(time())}")


def leer_tab(tab_key, intentos=3):
    """Lee una pestaña del Sheet como lista de dicts. Devuelve None si no se
    pudo leer (tras reintentar), para que el cache conserve lo anterior en vez
    de quedar vacío (ej. Ingreso x Depósito vacío = "Cobrado" en 0)."""
    from time import sleep
    for intento in range(1, intentos + 1):
        try:
            url  = csv_url(TABS[tab_key])
            resp = requests.get(url, timeout=60)
            resp.raise_for_status()
            resp.encoding = 'utf-8'
            df   = pd.read_csv(io.StringIO(resp.text), low_memory=False)
            df   = df.fillna("").astype(str)
            records = df.to_dict(orient="records")
            print(f"   -> {tab_key}: {len(records):,} registros")
            return records
        except Exception as e:
            print(f"   !! Error leyendo {tab_key} (intento {intento}/{intentos}): {e}")
            if intento < intentos:
                sleep(2 * intento)
    return None


# ══════════════════════════════════════════════════════════════
# LÓGICA DE NEGOCIO
# ══════════════════════════════════════════════════════════════

def _float(d, *keys):
    for k in keys:
        v = str(d.get(k, "")).replace(",", "").strip()
        try:
            f = float(v)
            if f and math.isfinite(f): return f
        except Exception:
            pass
    return 0.0


def _m2_mercado(d, *keys):
    """Precio por m2 del Estudio de Mercado. Esas columnas vienen en MILES con
    coma decimal y los ceros finales recortados ("6,88" = S/ 6,880; "5,35" =
    5,350; "6,4" = 6,400; "10" = 10,000), no con coma de miles. Quitar la coma
    (como hace _float) solo acierta cuando trae los 3 decimales completos
    ("6,877"); con ceros recortados da un valor 10 o 100 veces menor y baja los
    promedios. Si el valor ya viene entero grande (>= 1000) se respeta tal cual."""
    for k in keys:
        v = str(d.get(k, "")).strip()
        if not v:
            continue
        try:
            f = float(v.replace(",", ".")) if "," in v else float(v)
        except Exception:
            continue
        if not math.isfinite(f) or f <= 0:
            continue
        return f * 1000 if f < 1000 else f
    return 0.0


def _parse_num(s):
    """Parsea valores tipo 'S/. 22,850,449.54', '$ 1,234.56' o '1.60%'."""
    try:
        v = str(s).replace(",", "").replace("S/.", "").replace("S/", "").replace("$", "").replace("%", "").strip()
        f = float(v)
        return f if math.isfinite(f) else 0.0
    except Exception:
        return 0.0


def _int(d, *keys):
    return int(_float(d, *keys))


def _str(d, *keys):
    """Lee campo de string probando múltiples nombres de columna (case-insensitive fallback)."""
    for k in keys:
        v = str(d.get(k, "")).strip()
        if v and v not in ("None", "nan", ""):
            return v
    # fallback: búsqueda case-insensitive
    lower_keys = [k.lower() for k in keys]
    for dk, dv in d.items():
        if str(dk).lower() in lower_keys:
            v = str(dv).strip()
            if v and v not in ("None", "nan", ""):
                return v
    return ""


def _parse_sol(v):
    """Parsea 'S/.4.550,00' o '4,550.00' → float (formato peruano: . miles, , decimal)."""
    s = re.sub(r'[S/\s]', '', str(v)).strip().lstrip('.')
    s = s.replace('.', '').replace(',', '.')
    try:
        return float(s) if s else 0.0
    except Exception:
        return 0.0


def filtrar_proyecto(lst, proyecto, campo="Proyecto"):
    if not proyecto or proyecto == "TODOS":
        return lst
    return [r for r in lst if str(r.get(campo, "")).upper() == proyecto.upper()]


def _parse_coord_pe(v):
    """Corrige Latitud/Longitud de la pestaña TABLEAU: el export de Sheets perdió
    el punto decimal y las mostró como enteros con separador de miles, ej.
    '-120.977.732' en vez de '-12.0977732'. Perú: la parte entera de lat/lon
    siempre tiene 2 dígitos (lat 0-19, lon 68-85), así que se reinserta el
    punto decimal justo después de esos 2 dígitos."""
    s = str(v or "").strip()
    if not s or s.lower() in ("nan", "none"):
        return None
    neg = s.startswith("-")
    digits = re.sub(r"[^0-9]", "", s)
    if len(digits) < 3:
        return None
    try:
        num = float(digits[:2] + "." + digits[2:])
    except ValueError:
        return None
    return -num if neg else num


def calcular_mercado():
    """Agrupa el Estudio de Mercado (pestaña TABLEAU, 1 fila = 1 unidad vendida
    de cualquier inmobiliaria) por Inmobiliaria+Proyecto: 1 punto por proyecto
    para el mapa, con unidades vendidas totales, ticket promedio, precio por
    m2 promedio y rango de metraje."""
    rows = _cache.get("mercado", [])
    grupos = {}
    for r in rows:
        inmob = _str(r, "Inmobiliaria")
        proy  = _str(r, "Nombre de Proyecto")
        if not inmob or not proy:
            continue
        key = (inmob, proy)
        if key not in grupos:
            grupos[key] = {
                "inmobiliaria": inmob,
                "proyecto":     proy,
                "distrito":     _str(r, "Distrito"),
                "sector":       _str(r, "Sector"),
                "direccion":    _str(r, "Dirección"),
                "fase_proyecto": _str(r, "Fase de Proyecto"),
                "fecha_entrega": _parse_fecha_mercado(r.get("Fecha de Entrega")),
                "lat":          _parse_coord_pe(r.get("Latitud")),
                "lng":          _parse_coord_pe(r.get("Longitud")),
                "unidades_vendidas": 0,
                "unidades_totales": 0,
                "cantidad_pisos": 0,
                "_precio_sum":   0.0,
                "_precio_n":     0,
                "_precio_m2_sum": 0.0,
                "_precio_m2_n":   0,
                "_area_min":     None,
                "_area_max":     None,
            }
        g = grupos[key]
        g["unidades_vendidas"] += _int(r, "Cantidad de Unidades Vendidas") or 1
        g["unidades_totales"] = max(g["unidades_totales"], _int(r, "Cantidad de Unidades Totales"))
        g["cantidad_pisos"] = max(g["cantidad_pisos"], _int(r, "Cantidad de Pisos"))
        if not g["fase_proyecto"]:
            g["fase_proyecto"] = _str(r, "Fase de Proyecto")
        if not g["fecha_entrega"]:
            g["fecha_entrega"] = _parse_fecha_mercado(r.get("Fecha de Entrega"))
        precio = _float(r, "Precio de Venta Solarizado Neto")
        if precio:
            g["_precio_sum"] += precio
            g["_precio_n"]   += 1
        precio_m2 = _m2_mercado(r, "Precio por m2 - Venta Solarizado")
        if precio_m2:
            g["_precio_m2_sum"] += precio_m2
            g["_precio_m2_n"]   += 1
        area = _float(r, "Área Total")
        if area:
            g["_area_min"] = area if g["_area_min"] is None else min(g["_area_min"], area)
            g["_area_max"] = area if g["_area_max"] is None else max(g["_area_max"], area)

    out = []
    for g in grupos.values():
        if g["lat"] is None or g["lng"] is None:
            continue
        # El Sheet a veces trae Latitud y Longitud intercambiadas (Lima: lat -12, lng -77)
        if g["lat"] < g["lng"]:
            g["lat"], g["lng"] = g["lng"], g["lat"]
        out.append({
            "inmobiliaria":      g["inmobiliaria"],
            "proyecto":          g["proyecto"],
            "distrito":          g["distrito"],
            "sector":            g["sector"],
            "direccion":         g["direccion"],
            "fase_proyecto":     g["fase_proyecto"],
            "fecha_entrega":     g["fecha_entrega"],
            "cantidad_pisos":    g["cantidad_pisos"],
            "lat":               g["lat"],
            "lng":               g["lng"],
            "unidades_vendidas": g["unidades_vendidas"],
            "unidades_totales":  g["unidades_totales"],
            "precio_promedio":   round(g["_precio_sum"] / g["_precio_n"], 2) if g["_precio_n"] else 0,
            "precio_m2_promedio": round(g["_precio_m2_sum"] / g["_precio_m2_n"], 2) if g["_precio_m2_n"] else 0,
            "area_min":          g["_area_min"],
            "area_max":          g["_area_max"],
        })
    return out


def _parse_fecha_mercado(s):
    """'Fecha de Venta' de TABLEAU viene como '30/05/2026 12:00:00 a. m.'
    (DD/MM/YYYY + hora en español). Solo interesa la fecha -> ISO 'YYYY-MM-DD'."""
    s = str(s or "").strip()
    if not s:
        return None
    fecha_part = s.split(" ")[0].strip()
    try:
        d, m, y = fecha_part.split("/")
        return f"{y}-{m.zfill(2)}-{d.zfill(2)}"
    except ValueError:
        return None


def calcular_mercado_ventas():
    """Filas del Estudio de Mercado (pestaña TABLEAU) con los campos que
    necesitan los cuadros de Ventas: tendencia mensual y distribución por
    dormitorio. Fecha de Venta ya parseada a ISO; precios/áreas ya limpios."""
    rows = _cache.get("mercado", [])
    out = []
    for r in rows:
        proy = _str(r, "Nombre de Proyecto")
        if not proy:
            continue
        fecha_iso = _parse_fecha_mercado(r.get("Fecha de Venta"))
        if not fecha_iso:
            continue
        precio_m2_venta = _m2_mercado(r, "Precio por m2 - Venta Solarizado")
        area_total = _float(r, "Área Total")
        precio_venta = _float(r, "Precio de Venta Solarizado Neto")
        # Al pegar desde Excel a Sheets, el punto decimal a veces se pierde
        # (ej. 917025.7016 queda guardado como 917025702), y como cada celda
        # tiene una cantidad distinta de decimales el factor de inflación no es
        # fijo (a veces x10, a veces x1000...). precio_m2_venta y área sí son
        # confiables, así que si precio_venta no cuadra con esa multiplicación
        # (fuera de un rango razonable), se reconstruye a partir de ellas.
        esperado = precio_m2_venta * area_total
        if esperado > 0 and (precio_venta <= 0 or not (0.5 <= precio_venta / esperado <= 2.0)):
            precio_venta = esperado
        # Si incluso reconstruido queda por debajo de un piso razonable para un
        # inmueble, es que precio_m2_venta (la referencia) también está corrupto
        # (mismo problema de pegado desde Excel) — se descarta la fila entera en
        # vez de arrastrar un precio que sigue estando mal.
        if precio_venta < 150_000:
            continue
        out.append({
            "proyecto":          proy,
            "inmobiliaria":      _str(r, "Inmobiliaria"),
            "distrito":          _str(r, "Distrito"),
            "fecha_venta":       fecha_iso,
            "dormitorios":       _int(r, "Cantidad de Dormitorios"),
            "precio_m2_oferta":  _m2_mercado(r, "Precio por m2 - Oferta Solarizado"),
            "precio_m2_venta":   precio_m2_venta,
            "area_total":        area_total,
            "precio_venta":      precio_venta,
        })
    return out


def calcular_funnel(ventas, prospectos, visitas, stock, proyecto=""):
    """Embudo completo con conversiones y tiempo de respuesta."""
    v  = filtrar_proyecto(ventas,     proyecto)
    p  = filtrar_proyecto(prospectos, proyecto)
    vi = filtrar_proyecto(visitas,    proyecto)
    s  = filtrar_proyecto(stock,      proyecto)

    seps = [r for r in s
            if "separac" in str(r.get("Estado", "")).lower()]

    ventas_conf = [r for r in v
                   if str(r.get("EstadoOC", "")).upper() != "DEVUELTO"
                   and str(r.get("Estado",  "")).upper()
                       not in ["DISPONIBLE", "BLOQUEADO"]]

    monto = sum(_float(r, "PrecioVentaSoles", "PrecioVenta")
                for r in ventas_conf)

    # Tiempo de respuesta mediano (minutos) — acepta nombres ETL y CRM
    tiempos = []
    for r in p:
        try:
            # Si ya tenemos TiempoRespuesta_min calculado, usarlo directamente
            if r.get("TiempoRespuesta_min"):
                try:
                    t = float(str(r["TiempoRespuesta_min"]).replace(",", ""))
                    if t > 0:
                        tiempos.append(t)
                    continue
                except Exception:
                    pass
            f1 = pd.to_datetime(
                r.get("Fecha_Registro_Sistema") or r.get("FechaRegistro") or "",
                dayfirst=True, errors="coerce")
            f2 = pd.to_datetime(
                r.get("FechaProspecto") or r.get("Fecha_PrimeraAccion") or "",
                dayfirst=True, errors="coerce")
            if pd.notna(f1) and pd.notna(f2) and f2 > f1:
                tiempos.append((f2 - f1).total_seconds() / 60)
        except Exception:
            pass
    t_resp = round(sorted(tiempos)[len(tiempos) // 2]) if tiempos else None

    return {
        "prospectos":         len(p),
        "visitas":            len(vi),
        "separaciones":       len(seps),
        "ventas":             len(ventas_conf),
        "monto_soles":        round(monto, 2),
        "t_respuesta_min":    t_resp,
        "conv_prosp_visita":  round(len(vi)  / len(p)   * 100, 1) if p   else 0,
        "conv_visita_sep":    round(len(seps) / len(vi)  * 100, 1) if vi  else 0,
        "conv_sep_venta":     round(len(ventas_conf) / len(seps) * 100, 1) if seps else 0,
        "conv_prosp_venta":   round(len(ventas_conf) / len(p)   * 100, 1) if p   else 0,
    }


def calcular_funnel_por_proyecto():
    """Funnel para cada proyecto + total."""
    resultado = {}
    for proj in TARGET_PROJECTS:
        resultado[proj] = calcular_funnel(
            _cache["ventas"], _cache["prospectos"],
            _cache["visitas"], _cache["stock"], proj
        )
    resultado["TODOS"] = calcular_funnel(
        _cache["ventas"], _cache["prospectos"],
        _cache["visitas"], _cache["stock"]
    )
    return resultado


def calcular_campanas():
    """Agrega campañas digitales + MKT físico + presupuesto."""
    def agg(registros, canal):
        out = []
        for r in registros:
            out.append({
                "canal":       canal,
                "proyecto":    _str(r, "proyecto",    "Proyecto",    "PROYECTO"),
                "campaña":     _str(r, "campaña",     "Campaña",     "Campana",  "campana"),
                "fecha":       _str(r, "fecha",       "Fecha",       "FECHA"),
                "inversion":   _float(r, "inversion", "Inversión",   "Inversion"),
                "leads":       _int(r,   "leads",     "Leads",       "LEADS"),
                "cpl":         _float(r, "cpl",       "CPL",         "Cpl"),
                "ctr":         _float(r, "ctr",       "CTR",         "Ctr"),
                "impresiones": _int(r,   "impresiones","Impresiones","IMPRESIONES"),
            })
        return out

    detalle = agg(_cache["meta_ads"], "Meta Ads")

    # Resumen por canal
    resumen = {}
    for row in detalle:
        c = row["canal"]
        if c not in resumen:
            resumen[c] = {"inversion": 0, "leads": 0, "impresiones": 0}
        resumen[c]["inversion"]   += row["inversion"]
        resumen[c]["leads"]       += row["leads"]
        resumen[c]["impresiones"] += row["impresiones"]

    for c in resumen:
        inv   = resumen[c]["inversion"]
        leads = resumen[c]["leads"]
        resumen[c]["cpl"] = round(inv / leads, 2) if leads else 0

    # Presupuesto vs real por canal/mes
    presup = {}
    for r in _cache["presupuesto"]:
        mes   = _str(r, "mes",   "Mes",   "MES")
        canal = _str(r, "canal", "Canal", "CANAL")
        key   = f"{mes}|{canal}"
        presup[key] = {
            "mes":               mes,
            "proyecto":          _str(r,   "proyecto",          "Proyecto"),
            "canal":             canal,
            "presupuesto":       _float(r, "presupuesto",       "Presupuesto"),
            "meta_leads":        _int(r,   "meta_leads",        "Meta_leads",   "Meta Leads"),
            "meta_cpl":          _float(r, "meta_cpl",          "Meta_CPL",     "Meta CPL"),
            "meta_separaciones": _int(r,   "meta_separaciones", "Meta_sep",     "Meta Sep"),
        }

    # Presupuesto por proyecto — encabezados reales desde fila 5
    presup_proyectos = []
    for r in _cache["presupuesto"]:
        proyecto = _str(r, "Proyectos Venta", "PROYECTO", "Proyecto", "proyecto")
        if not proyecto or proyecto in ("nan", "None"):
            continue
        # Col J: header cambia cada mes ("PPTO EJECUTADO ACTUAL ABR 26", etc.)
        ejecutado_key = None
        for k in r:
            if "EJECUTADO" in str(k).upper():
                ejecutado_key = k
                break
        asignado  = _parse_num(r.get("PPTO MKT ASIGNADO SIN IGV", ""))
        ejecutado = _parse_num(r.get(ejecutado_key, "")) if ejecutado_key else 0.0
        # Litoral y La Molina manejan presupuesto en USD → convertir a soles (×4)
        proy_up = proyecto.upper()
        if "LITORAL" in proy_up or "MOLINA" in proy_up or "SUNNY" in proy_up:
            asignado  *= 4
            ejecutado *= 4
        presup_proyectos.append({
            "proyecto":        proyecto,
            "asignado":        asignado,
            "perfil_pct":      _parse_num(r.get("PPTO PERFIL", "")),
            "ejecutado":       ejecutado,
            "costo_venta_pct": _parse_num(r.get("Costo de Venta Prom.", "")),
        })

    return {
        "detalle":               detalle,
        "resumen":               resumen,
        "presupuesto":           list(presup.values()),
        "presupuesto_proyectos": presup_proyectos,
    }


_MES_NUM = {
    'enero':1,'febrero':2,'marzo':3,'abril':4,'mayo':5,'junio':6,
    'julio':7,'agosto':8,'septiembre':9,'setiembre':9,
    'octubre':10,'noviembre':11,'diciembre':12,
}

def parsear_inversion():
    """Convierte la pestaña inversión (tabla pivote) a lista de {proyecto, canal, mes, monto}."""
    registros = _cache.get("inversion", [])
    if not registros:
        return []
    all_keys = list(registros[0].keys())
    # Detectar columnas de proyecto y canal (pueden ser PROYECTO/CANAL o Unnamed: 0/1)
    proj_key  = next((k for k in all_keys if str(k).upper() in ('PROYECTO', 'UNNAMED: 0')), all_keys[0])
    canal_key = next((k for k in all_keys if str(k).upper() in ('CANAL', 'UNNAMED: 1')), all_keys[1] if len(all_keys)>1 else '')
    mes_cols  = [k for k in all_keys if k not in (proj_key, canal_key)]
    result = []
    for r in registros:
        proyecto = str(r.get(proj_key, '')).strip()
        canal    = str(r.get(canal_key, '')).strip()
        if not proyecto or proyecto.upper() in ('PROYECTO', 'TOTAL', 'TOTALES'):
            continue
        for col in mes_cols:
            monto = _parse_sol(r.get(col, ''))
            if monto > 0:
                result.append({
                    'proyecto': proyecto,
                    'canal':    canal,
                    'mes':      col.strip(),
                    'monto':    monto,
                })
    return result


def calcular_desistimientos():
    """Analiza registros devueltos del CRM."""
    ventas = _cache["ventas"]

    desist = [r for r in ventas
              if str(r.get("EstadoOC", "")).upper() == "DEVUELTO"
              or (str(r.get("FechaDevolucion", "")).strip()
                  not in ["", "None", "nan"])]

    # Por canal origen
    por_canal = {}
    for r in desist:
        canal = str(r.get("ComoSeEntero", "Otro")).strip() or "Otro"
        por_canal[canal] = por_canal.get(canal, 0) + 1

    # Por proyecto
    por_proyecto = {}
    for r in desist:
        proj = str(r.get("Proyecto", "Otro")).strip()
        por_proyecto[proj] = por_proyecto.get(proj, 0) + 1

    # Por mes
    por_mes = {}
    for r in desist:
        fecha_str = str(r.get("FechaDevolucion", "") or r.get("FechaVenta", ""))
        try:
            mes = pd.to_datetime(fecha_str, dayfirst=True,
                                 errors="coerce").strftime("%Y-%m")
            if mes and mes != "NaT":
                por_mes[mes] = por_mes.get(mes, 0) + 1
        except Exception:
            pass

    return {
        "total":        len(desist),
        "por_canal":    por_canal,
        "por_proyecto": por_proyecto,
        "por_mes":      dict(sorted(por_mes.items())),
        "registros":    desist[:300],
    }


def calcular_stock_resumen():
    """Stock disponible, separado, vendido por proyecto y tipología."""
    stock = _cache["stock"]
    resumen = {}
    for r in stock:
        proj  = str(r.get("Proyecto", "")).upper().strip()
        tipo  = str(r.get("TipoInmueble", "")).strip()
        estado= str(r.get("Estado", "")).upper().strip()
        if proj not in resumen:
            resumen[proj] = {}
        if tipo not in resumen[proj]:
            resumen[proj][tipo] = {"disponible": 0, "separado": 0, "vendido": 0, "total": 0}
        resumen[proj][tipo]["total"] += 1
        if "disponib" in estado.lower():
            resumen[proj][tipo]["disponible"] += 1
        elif "separac" in estado.lower():
            resumen[proj][tipo]["separado"] += 1
        elif "vendid" in estado.lower() or "minuta" in estado.lower():
            resumen[proj][tipo]["vendido"] += 1
    return resumen


# ══════════════════════════════════════════════════════════════
# CACHE — actualización
# ══════════════════════════════════════════════════════════════

TABS_CON_PROYECTO = {"ventas", "stock", "prospectos", "visitas", "flujo_caja", "ingreso_deposito", "escritura_publica"}

def _etapa_lomas_escritura(registros, flujo_caja):
    """La hoja Escritura Pública trae Lomas como "LOMAS DE CARABAYLLO" sin
    etapa, y _normalizar_proyectos la descartaría. Se le asigna la etapa (4/5)
    buscando la misma unidad + DNI del titular en Flujo de Caja (ya normalizado)."""
    def _u(v):
        s = str(v or "").strip().upper()
        return re.sub(r"^(\d+)\.0+$", r"\1", s)

    def _d(v):
        return _u(v).lstrip("0")

    por_unidad_dni, por_unidad = {}, {}
    for r in flujo_caja:
        proj = str(r.get("Proyecto", "")).upper()
        if "LOMAS DE CARABAYLLO" not in proj:
            continue
        dni = _d(r.get("NroDocumentoTitular"))
        for i in range(1, 9):
            u = _u(r.get(f"NroInmueble_{i}"))
            if u:
                por_unidad_dni[(u, dni)] = proj
                por_unidad.setdefault(u, set()).add(proj)

    out = []
    for r in registros:
        proj = str(r.get("Proyecto", "")).upper().strip()
        if "LOMAS DE CARABAYLLO" in proj and not re.search(r"\b(4|5)\b", proj):
            dni = _d(r.get("NroDocTitular"))
            unidades = [_u(r.get(f"NroInmueble_{i}")) for i in range(1, 5)]
            unidades = [u for u in unidades if u]
            etapa = next((por_unidad_dni[(u, dni)] for u in unidades if (u, dni) in por_unidad_dni), None)
            if not etapa:  # sin DNI que cruce: solo si la unidad es inequívoca
                cands = set().union(*(por_unidad.get(u, set()) for u in unidades)) if unidades else set()
                etapa = next(iter(cands)) if len(cands) == 1 else None
            if etapa:
                r = dict(r)
                r["Proyecto"] = etapa
        out.append(r)
    return out


MODELO_POR_NUMERO_PROYECTOS = ("HELIO - SANTA BEATRIZ",)


def _modelo_por_numero(cache):
    """En Helio, Evolta trae algunos depas de los pisos 2 y 3 con el número de
    depa en Modelo ("205", "306"…) en vez de su tipología. Se agrupan en su X:
    los dos últimos dígitos del número son el modelo (205 → X05, 310 → X10),
    igual que en el resto del edificio. El valor original queda en Modelo_Origen."""
    n = 0
    for key, campo_nro in (("stock", "NroInmuebleActual"), ("ventas", "NroInmueble"), ("ventas_devueltas", "NroInmueble")):
        for r in cache.get(key) or []:
            if str(r.get("Proyecto", "")).upper().strip() not in MODELO_POR_NUMERO_PROYECTOS:
                continue
            mod = re.sub(r"\.0+$", "", str(r.get("Modelo", "")).strip())
            if re.fullmatch(r"\d{3,4}", mod):
                r["Modelo_Origen"] = mod
                r["Modelo"] = "X" + mod[-2:]
                n += 1
    print(f"   -> Modelos numéricos agrupados en su X: {n} filas")


def leer_tab_header(tab_key, header_row):
    """Lee una pestaña usando una fila específica como encabezado (0-indexed)."""
    try:
        url  = csv_url(TABS[tab_key])
        resp = requests.get(url, timeout=30)
        resp.raise_for_status()
        resp.encoding = 'utf-8'
        df   = pd.read_csv(io.StringIO(resp.text), header=header_row, low_memory=False)
        df   = df.fillna("").astype(str)
        records = df.to_dict(orient="records")
        print(f"   -> {tab_key} (header={header_row+1}): {len(records):,} registros")
        return records
    except Exception as e:
        print(f"   !! Error leyendo {tab_key}: {e}")
        return []


def actualizar_cache():
    global _cache
    ts = datetime.now(LIMA).strftime("%H:%M:%S")
    print(f"\n[{ts}] Actualizando cache desde Google Sheets...")
    for key in TABS:
        if key == "presupuesto":
            # Encabezados en fila 5 (0-indexed = 4), datos desde fila 6
            raw = leer_tab_header(key, header_row=4)
        else:
            raw = leer_tab(key)
            if raw is None:
                # No se pudo leer: se mantiene lo que ya había en cache.
                print(f"   !! {key}: se conserva el cache anterior ({len(_cache.get(key) or []):,} registros)")
                continue
        if key == "escritura_publica":
            raw = _etapa_lomas_escritura(raw, _cache.get("flujo_caja") or [])
        if key in TABS_CON_PROYECTO:
            # Prospectos y visitas no traen etapa de Lomas: todo es etapa 5
            fija = "5" if key in ("prospectos", "visitas") else None
            filas = _normalizar_proyectos(raw, lomas_etapa_fija=fija)
            if key == "ventas":
                # Las devueltas no entran a _cache["ventas"] (cobranza, funnel, etc.); se guardan
                # aparte para la Tabla Cruce. Se separan ANTES de publicar: si no, quien abra el
                # dashboard mientras se leen las demás pestañas vería las devueltas como ventas.
                _oc = lambda r: str(r.get("EstadoOC", "")).strip()
                _cache["ventas_devueltas"] = [r for r in filas if _oc(r) == "Devuelto"]
                filas = [r for r in filas if _oc(r) == "Activo"]
            _cache[key] = filas
        else:
            _cache[key] = raw
    # El canal (ComoSeEntero) de ventas y separaciones es el que trae Evolta en sus reportes,
    # sin reglas propias (16/12/2026: la regla del "último registro de prospecto" se quitó porque
    # no coincidía con la ficha del contacto en Evolta, p. ej. Helio 2105).
    _modelo_por_numero(_cache)
    # FechaVisita es el campo canónico confirmado en el Google Sheets de visitas
    _cache["updated_at"] = datetime.now(LIMA).strftime("%d/%m/%Y %H:%M")
    print(f"   -> Cache OK · {_cache['updated_at']}")


# ══════════════════════════════════════════════════════════════
# ENDPOINTS
# ══════════════════════════════════════════════════════════════

@app.route("/")
def index():
    return render_template("index.html", me=_me())


@app.route("/api/status")
def api_status():
    return jsonify({
        **{k: len(_cache[k]) for k in TABS},
        "updated_at": _cache["updated_at"]
    })


@app.route("/api/funnel")
def api_funnel():
    proyecto = request.args.get("proyecto", "").upper()
    if proyecto and proyecto != "TODOS":
        data = {proyecto: calcular_funnel(
            _cache["ventas"], _cache["prospectos"],
            _cache["visitas"], _cache["stock"], proyecto
        )}
    else:
        data = calcular_funnel_por_proyecto()
    return jsonify({"data": data, "updated_at": _cache["updated_at"]})


@app.route("/api/ventas")
def api_ventas():
    proyecto = request.args.get("proyecto", "").upper()
    año      = request.args.get("año", "")
    mes      = request.args.get("mes", "")

    ventas = _cache["ventas"]
    stock  = _cache["stock"]

    ventas = filtrar_proyecto(ventas, proyecto)
    stock  = filtrar_proyecto(stock,  proyecto)

    if año:
        ventas = [r for r in ventas if str(r.get("AÑO", "")) == año]
    if mes:
        ventas = [r for r in ventas
                  if str(r.get("FechaVenta", "")).startswith(mes)
                  or str(r.get("FechaEntrega_Minuta","")).startswith(mes)]

    seps = [r for r in stock
            if "separac" in str(r.get("Estado", "")).lower()]

    return jsonify({
        "ventas":       ventas,
        "ventas_devueltas": filtrar_proyecto(_cache.get("ventas_devueltas", []), proyecto),
        "separaciones": seps,
        "updated_at":   _cache["updated_at"]
    })


@app.route("/api/stock")
def api_stock():
    proyecto = request.args.get("proyecto", "").upper()
    return jsonify({
        "data":    filtrar_proyecto(_cache["stock"], proyecto),
        "resumen": calcular_stock_resumen(),
        "updated_at": _cache["updated_at"]
    })


@app.route("/api/prospectos")
def api_prospectos():
    proyecto = request.args.get("proyecto", "").upper()
    return jsonify({
        "data": filtrar_proyecto(_cache["prospectos"], proyecto),
        "updated_at": _cache["updated_at"]
    })


@app.route("/api/visitas")
def api_visitas():
    proyecto = request.args.get("proyecto", "").upper()
    return jsonify({
        "data": filtrar_proyecto(_cache["visitas"], proyecto),
        "updated_at": _cache["updated_at"]
    })


@app.route("/api/campanas")
def api_campanas():
    return jsonify({
        "data": calcular_campanas(),
        "updated_at": _cache["updated_at"]
    })


@app.route("/api/inversion")
def api_inversion():
    return jsonify({
        "data": parsear_inversion(),
        "updated_at": _cache["updated_at"]
    })


@app.route("/api/desistimientos")
def api_desistimientos():
    return jsonify({
        "data": calcular_desistimientos(),
        "updated_at": _cache["updated_at"]
    })


@app.route("/api/ingreso_deposito")
def api_ingreso_deposito():
    proyecto = request.args.get("proyecto", "").upper()
    return jsonify({
        "data": filtrar_proyecto(_cache["ingreso_deposito"], proyecto),
        "updated_at": _cache["updated_at"]
    })


@app.route("/api/flujo_caja")
def api_flujo_caja():
    proyecto = request.args.get("proyecto", "").upper()
    return jsonify({
        "data": filtrar_proyecto(_cache["flujo_caja"], proyecto),
        "updated_at": _cache["updated_at"]
    })


@app.route("/api/crezco")
def api_crezco():
    d = crezco.armar(_cache)
    d["permisos"] = {"comisiones": _puede("comisiones"), "eventos": _puede("eventos")}
    if not d["permisos"]["eventos"]:
        # Las listas de invitados se ven completas solo para quien sube los eventos
        for ev in d["eventos"]:
            ev.pop("lista_invitados", None)
    return jsonify(d)

@app.route("/api/crezco/evento", methods=["POST"])
def api_crezco_evento():
    if not _puede("eventos"):
        return jsonify({"error": "sin permiso"}), 403
    f = request.form
    try:
        inv = crezco.leer_lista(request.files["invitados"]) if request.files.get("invitados") else None
        asi = crezco.leer_lista(request.files["asistentes"]) if request.files.get("asistentes") else None
    except Exception as e:
        return jsonify({"error": f"No se pudo leer el archivo: {e}"}), 400
    if not f.get("id") and inv is None and asi is None:
        return jsonify({"error": "Sube al menos la lista de invitados o la de asistentes"}), 400
    ev = crezco.guardar_evento(f.get("nombre", ""), f.get("fecha", ""), inv, asi, f.get("id") or None)
    return jsonify({"ok": True, "id": ev["id"], "invitados": len(ev["invitados"]), "asistentes": len(ev["asistentes"])})

@app.route("/api/crezco/evento/<evento_id>", methods=["DELETE"])
def api_crezco_evento_borrar(evento_id):
    if not _puede("eventos"):
        return jsonify({"error": "sin permiso"}), 403
    return jsonify({"ok": crezco.borrar_evento(evento_id)})

@app.route("/api/crezco/comision", methods=["POST"])
def api_crezco_comision():
    if not _puede("comisiones"):
        return jsonify({"error": "sin permiso"}), 403
    b = request.get_json(silent=True) or {}
    if not b.get("id"):
        return jsonify({"error": "falta id"}), 400
    c = crezco.guardar_comision(b["id"], b.get("estado"), b.get("mes_pago"), b.get("fecha_pago"),
                                b.get("nota"), _usuario_actual() or "")
    return jsonify({"ok": True, "comision": c})

@app.route("/api/crezco/proyeccion", methods=["POST"])
def api_crezco_proyeccion():
    if not _puede("comisiones"):
        return jsonify({"error": "sin permiso"}), 403
    b = request.get_json(silent=True) or {}
    if not b.get("id"):
        return jsonify({"error": "falta id"}), 400
    x = crezco.guardar_proyeccion(b["id"], b.get("mes") or "", _usuario_actual() or "")
    return jsonify({"ok": True, "proyeccion": x})

@app.route("/api/escritura_publica")
def api_escritura_publica():
    proyecto = request.args.get("proyecto", "").upper()
    return jsonify({
        "data": filtrar_proyecto(_cache["escritura_publica"], proyecto),
        "updated_at": _cache["updated_at"]
    })


@app.route("/api/mercado")
def api_mercado():
    return jsonify({
        "data": calcular_mercado(),
        "updated_at": _cache["updated_at"]
    })


@app.route("/api/mercado_ventas")
def api_mercado_ventas():
    return jsonify({
        "data": calcular_mercado_ventas(),
        "updated_at": _cache["updated_at"]
    })


@app.route("/api/meta_ads")
def api_meta_ads():
    if not META_ACCESS_TOKEN and not META_ACCESS_TOKEN_MIRANO_BM:
        return jsonify({"error": "META_ACCESS_TOKEN no configurado"}), 500
    desde = request.args.get("desde", "")
    hasta = request.args.get("hasta", "")
    if not desde or not hasta:
        hasta_dt = datetime.now(LIMA)
        desde_dt = hasta_dt - timedelta(days=30)
        desde = desde or desde_dt.strftime("%Y-%m-%d")
        hasta = hasta or hasta_dt.strftime("%Y-%m-%d")
    cache_key = f"{desde}_{hasta}"
    cached = _meta_ads_cache.get(cache_key)
    if cached and (time.time() - cached["ts"]) < META_ADS_CACHE_TTL:
        return jsonify(cached["data"])
    result = []
    # las cuentas se leen a la vez (una por una tardaba ~30 s)
    ex = ThreadPoolExecutor(max_workers=len(META_ADS_PROJECTS))
    lecturas = {p["id"]: ex.submit(_fetch_meta_account, p["id"], desde, hasta, p["token"])
                for p in META_ADS_PROJECTS if p["token"]}
    ex.shutdown(wait=False)
    for proj in META_ADS_PROJECTS:
        try:
            if not proj["token"]:
                raise MetaError("Falta el token de esta cuenta en Railway.")
            campaigns, ads, daily, adsets = lecturas[proj["id"]].result()
            gasto       = sum(c["gasto"] for c in campaigns)
            leads       = sum(c["leads"] for c in campaigns)
            whatsapp    = sum(c["whatsapp"] for c in campaigns)
            impresiones = sum(c["impresiones"] for c in campaigns)
            clicks      = sum(c["clicks"] for c in campaigns)
            total = leads + whatsapp
            cpl = (gasto / total) if total else None
            cpm = (gasto / impresiones * 1000) if impresiones else None
            cpc = (gasto / clicks) if clicks else None
            presupuesto_dia = sum(
                c["daily_budget"] for c in campaigns
                if c["daily_budget"] and c["estado"] == "ACTIVE"
            )

            campanas_out = sorted([{
                "nombre": c["nombre"],
                "estado": META_ESTADO_ES.get(c["estado"], c["estado"] or "—"),
                "gasto": round(c["gasto"], 2),
                "resultados": int(c["resultados"]),
                "cpl": round(c["cpl"], 2) if c["cpl"] is not None else None,
                "cpm": round(c["cpm"], 2) if c["cpm"] is not None else None,
                "cpc": round(c["cpc"], 2) if c["cpc"] is not None else None,
            } for c in campaigns if c["gasto"] > 0], key=lambda x: x["gasto"], reverse=True)

            # Top 5 anuncios: mejor CPL entre los que tienen resultados y gasto relevante
            top_candidatos = [a for a in ads if a["resultados"] > 0 and a["gasto"] >= 5]
            top_ads = sorted(top_candidatos, key=lambda a: a["cpl"])[:5]

            # A revisar: gasto relevante sin resultados, o CPL muy por encima del promedio del proyecto
            def _riesgo_key(a):
                if a["resultados"] == 0:
                    return (0, -a["gasto"])
                return (1, -a["cpl"])
            revisar_candidatos = [
                a for a in ads if a["gasto"] >= 10 and
                (a["resultados"] == 0 or (cpl and a["cpl"] > cpl * 1.3))
            ]
            ads_revisar = sorted(revisar_candidatos, key=_riesgo_key)[:5]

            result.append({
                "label": proj["label"], "account_id": proj["id"],
                "gasto": round(gasto, 2), "leads_formulario": int(leads),
                "leads_whatsapp": int(whatsapp), "total_resultados": int(total),
                "cpl": round(cpl, 2) if cpl is not None else None,
                "impresiones": int(impresiones), "clicks": int(clicks),
                "cpm": round(cpm, 2) if cpm is not None else None,
                "cpc": round(cpc, 2) if cpc is not None else None,
                "presupuesto_dia": round(presupuesto_dia, 2) if presupuesto_dia else None,
                "campanas": campanas_out,
                "top_ads": [{
                    "nombre": a["nombre"], "cpl": round(a["cpl"], 2),
                    "resultados": int(a["resultados"]), "gasto": round(a["gasto"], 2),
                } for a in top_ads],
                "ads_revisar": [{
                    "nombre": a["nombre"],
                    "cpl": round(a["cpl"], 2) if a["cpl"] is not None else None,
                    "resultados": int(a["resultados"]), "gasto": round(a["gasto"], 2),
                } for a in ads_revisar],
                "conjuntos": sorted([{
                    "nombre": a["nombre"], "campana": a["campana"],
                    "estado": META_ESTADO_ES.get(a["estado"], a["estado"] or "—"),
                    "gasto": round(a["gasto"], 2), "resultados": int(a["resultados"]),
                    "cpl": round(a["cpl"], 2) if a["cpl"] is not None else None,
                } for a in adsets if a["gasto"] > 0 or a["resultados"] > 0], key=lambda x: x["gasto"], reverse=True),
                "evolucion_diaria": [{
                    "fecha": d["fecha"], "gasto": round(d["gasto"], 2),
                    "resultados": int(d["resultados"]),
                    "cpl": round(d["cpl"], 2) if d["cpl"] is not None else None,
                } for d in daily],
            })
        except Exception as e:
            if not isinstance(e, MetaError):
                print(f"   [meta] {proj['label']}: {type(e).__name__}")
            msg = str(e) if isinstance(e, MetaError) else "No se pudieron leer los datos de Meta."
            # si ya se había leído bien este mismo período, se muestra eso en vez del error
            previo = _meta_ultimo_ok.get((cache_key, proj["id"]))
            result.append({**previo, "aviso": msg} if previo else
                          {"label": proj["label"], "account_id": proj["id"], "error": msg})
        else:
            _meta_ultimo_ok[(cache_key, proj["id"])] = result[-1]
    payload = {"desde": desde, "hasta": hasta, "data": result}
    # con alguna cuenta en error no se guarda: la próxima visita vuelve a intentar
    if not any(r.get("error") or r.get("aviso") for r in result):
        _meta_ads_cache[cache_key] = {"data": payload, "ts": time.time()}
    return jsonify(payload)


# ── Anuncios de Meta con imagen y segmentación ──────────────────────────────
# El navegador los cruza con Evolta (utm_content = nombre del anuncio) para saber
# qué anuncio trajo cada visita, separación y venta.
_meta_anuncios_cache = {}
META_ANUNCIOS_TTL = 1800  # 30 min (los enlaces de las imágenes de Meta vencen)


def _segmentacion_txt(t):
    """Resumen en una línea de la segmentación de un conjunto de anuncios."""
    if not t:
        return ""
    out = []
    if t.get("age_min") or t.get("age_max"):
        out.append(f"{t.get('age_min', 18)} a {t.get('age_max', 65)} años")
    geo = t.get("geo_locations") or {}
    lugares = [f"{c.get('name')} {c.get('radius')} km" if c.get("radius") else str(c.get("name"))
               for c in geo.get("cities") or []]
    zonas = [str(z.get("name")) for k in ("subcities", "neighborhoods", "regions") for z in geo.get(k) or []]
    if zonas:
        lugares.append(", ".join(zonas[:3]) + (f" y {len(zonas) - 3} más" if len(zonas) > 3 else ""))
    if geo.get("zips"):
        lugares.append(f"{len(geo['zips'])} códigos postales")
    if geo.get("custom_locations"):
        lugares.append(f"{len(geo['custom_locations'])} zonas marcadas en el mapa")
    if not lugares and geo.get("countries"):
        lugares = ["Perú" if c == "PE" else c for c in geo["countries"]]
    if lugares:
        out.append(" + ".join(lugares))
    if t.get("custom_audiences"):
        # "Similar (3%) - lista.csv" -> personas parecidas a la lista de clientes
        simil = [m.group(1) for a in t["custom_audiences"]
                 if (m := re.search(r"(?:similar|lookalike)\D*(\d+\s?%)", str(a.get("name") or ""), re.I))]
        out.append(f"personas parecidas a clientes (similar {', '.join(dict.fromkeys(simil))})" if simil else
                   "público: " + ", ".join(str(a.get("name") or "") for a in t["custom_audiences"][:2]))
    ints = [i.get("name") for f in t.get("flexible_spec") or [] for i in f.get("interests") or []]
    if ints:
        out.append("intereses: " + ", ".join(dict.fromkeys(str(i).split(" (")[0] for i in ints[:3])))
    if (t.get("targeting_automation") or {}).get("advantage_audience"):
        out.append("Meta puede ampliar el público")
    return " · ".join(out)


def _fetch_meta_anuncios(proj, desde, hasta):
    base = f"https://graph.facebook.com/{META_API_VERSION}/act_{proj['id']}"
    token = proj["token"]
    # Quien separó este mes pudo dejar sus datos meses antes: se traen también los
    # anuncios que salieron en los 6 meses previos.
    ini = (datetime.strptime(desde, "%Y-%m-%d") - timedelta(days=180)).strftime("%Y-%m-%d")
    ads = _meta_paginate(base + "/ads", {
        "fields": "id,name,created_time,effective_status,campaign{name},adset{name,targeting},"
                  "creative.thumbnail_width(480).thumbnail_height(480){thumbnail_url,object_type,title,body}",
        "filtering": json.dumps([{"field": "ad.impressions", "operator": "GREATER_THAN", "value": 0}]),
        "time_range": json.dumps({"since": ini, "until": hasta}), "limit": 50, "access_token": token,
    })
    gasto = {}
    for row in _meta_paginate(base + "/insights", {
        "level": "ad", "fields": "ad_id,spend,actions",
        "time_range": json.dumps({"since": desde, "until": hasta}), "limit": 500, "access_token": token,
    }):
        spend, leads, whats = _meta_row_metrics(row)
        gasto[row.get("ad_id")] = (spend, int(leads + whats))
    out = []
    for a in ads:
        cr = a.get("creative") or {}
        g, r = gasto.get(a.get("id"), (0, 0))
        out.append({
            "cuenta": proj["label"], "nombre": a.get("name", ""),
            "campana": (a.get("campaign") or {}).get("name", ""),
            "conjunto": (a.get("adset") or {}).get("name", ""),
            "segmentacion": _segmentacion_txt((a.get("adset") or {}).get("targeting")),
            "estado": META_ESTADO_ES.get(a.get("effective_status"), a.get("effective_status") or "—"),
            "desde": (a.get("created_time") or "")[:10], "imagen": cr.get("thumbnail_url") or "",
            "video": cr.get("object_type") == "VIDEO",
            "texto": (cr.get("body") or cr.get("title") or "").strip()[:160],
            "gasto": round(g, 2), "resultados": r,
        })
    return out


@app.route("/api/meta_anuncios")
def api_meta_anuncios():
    hoy = datetime.now(LIMA)
    desde = request.args.get("desde") or (hoy - timedelta(days=30)).strftime("%Y-%m-%d")
    hasta = request.args.get("hasta") or hoy.strftime("%Y-%m-%d")
    if not all(re.fullmatch(r"\d{4}-\d{2}-\d{2}", f) for f in (desde, hasta)):
        return jsonify({"error": "Fechas no válidas"}), 400
    key = f"{desde}_{hasta}"
    c = _meta_anuncios_cache.get(key)
    if c and time.time() - c["ts"] < META_ANUNCIOS_TTL:
        return jsonify(c["data"])
    anuncios, errores = [], {}

    def _leer(proj):
        if not proj["token"]:
            return [], "Falta el token de esta cuenta."
        try:
            return _fetch_meta_anuncios(proj, desde, hasta), None
        except MetaError as e:
            return [], str(e)
        except Exception as e:
            print(f"   [meta] anuncios {proj['label']}: {type(e).__name__}")
            return [], "No se pudieron leer los anuncios de Meta."

    with ThreadPoolExecutor(max_workers=len(META_ADS_PROJECTS)) as ex:  # las cuentas, a la vez
        for proj, (ads, err) in zip(META_ADS_PROJECTS, ex.map(_leer, META_ADS_PROJECTS)):
            anuncios += ads
            if err:
                errores[proj["label"]] = err
    data = {"desde": desde, "hasta": hasta, "anuncios": anuncios, "errores": errores}
    if not errores:
        for k in [k for k, v in _meta_anuncios_cache.items() if time.time() - v["ts"] >= META_ANUNCIOS_TTL]:
            _meta_anuncios_cache.pop(k, None)
        _meta_anuncios_cache[key] = {"data": data, "ts": time.time()}
    return jsonify(data)


@app.route("/api/meta_cobranza")
def api_meta_cobranza():
    import csv
    try:
        if (time.time() - _meta_cobranza_cache["ts"]) >= META_COBRANZA_CACHE_TTL:
            url = (
                f"https://docs.google.com/spreadsheets/d/{META_COBRANZA_SHEET_ID}"
                f"/export?format=csv&gid={META_COBRANZA_GID}"
            )
            resp = requests.get(url, timeout=15)
            resp.raise_for_status()
            reader = csv.DictReader(resp.content.decode("utf-8-sig").splitlines())
            filas = list(reader)
            # El export de Sheets pone comas de miles en montos grandes (ej.
            # "3,695,738.93"), lo que rompe un parseFloat directo en el frontend.
            for f in filas:
                for col in ("UNIDADES", "MONTO SOLES", "MONTO DOLARES"):
                    if col in f and f[col]:
                        f[col] = f[col].replace(",", "")
            _meta_cobranza_cache["data"] = filas
            _meta_cobranza_cache["ts"] = time.time()
        return jsonify({"data": _meta_cobranza_cache["data"]})
    except Exception as e:
        # Si Google Sheets falla, se sigue sirviendo el último dato bueno en cache
        # en vez de romper la pestaña de Cobranza.
        return jsonify({"data": _meta_cobranza_cache["data"], "error": str(e)})


# Pricing: el plan de tramos, metas y tramo por obra se manejan desde el
# dashboard (pricing_config.py, archivo JSON). Ventas y stock siguen saliendo
# del Sheet. Para guardar cambios se pide la clave PRICING_ADMIN_KEY si está
# definida en el entorno.
PRICING_ADMIN_KEY = os.getenv("PRICING_ADMIN_KEY", "")


@app.route("/api/pricing")
def api_pricing():
    import pricing_config
    from pricing import calcular_pricing
    proyecto = (request.args.get("proyecto") or "DOMINGO ORUE").upper()
    cfg = pricing_config.cargar(proyecto)
    if not cfg:
        return jsonify({"error": f"{proyecto} todavía no tiene plan de tramos"}), 400
    res = calcular_pricing(proyecto, _cache["ventas"], _cache["stock"], pricing_config.a_plan(cfg),
                           hoy=datetime.now(LIMA).date(), params=pricing_config.a_params(cfg))
    res["updated_at"] = _cache["updated_at"]
    return jsonify(res)


@app.route("/api/pricing/config", methods=["GET", "POST"])
def api_pricing_config():
    import pricing_config
    proyecto = (request.args.get("proyecto") or "DOMINGO ORUE").upper()
    if request.method == "GET":
        cfg = pricing_config.cargar(proyecto)
        if not cfg:
            return jsonify({"error": f"{proyecto} todavía no tiene plan de tramos"}), 404
        return jsonify({"config": cfg, "requiere_clave": bool(PRICING_ADMIN_KEY),
                        "persistente": bool(os.getenv("PRICING_CONFIG_PATH"))})
    if PRICING_ADMIN_KEY and request.headers.get("X-Pricing-Key", "") != PRICING_ADMIN_KEY:
        return jsonify({"error": "Clave incorrecta"}), 401
    cfg, err = pricing_config.guardar(proyecto, request.get_json(silent=True) or {})
    if err:
        return jsonify({"error": err}), 400
    return jsonify({"ok": True, "config": cfg})


@app.route("/api/refresh", methods=["POST"])
def api_refresh():
    _meta_ads_cache.clear()
    _meta_anuncios_cache.clear()
    actualizar_cache()
    return jsonify({"ok": True, "updated_at": _cache["updated_at"]})


# ── Correr el ETL (GitHub Actions) desde el dashboard ─────────────────────────
# Necesita en Railway: GITHUB_ETL_TOKEN = token de GitHub con permiso
# "Actions: Read and write" sobre el repo. Solo usuarios con permiso "etl" (admin y cobranza).
ETL_REPO = os.getenv("GITHUB_ETL_REPO", "drevillapadova/Padova_Multirol")
ETL_WORKFLOW = "etl.yml"


def _gh(metodo, ruta, **kw):
    token = os.getenv("GITHUB_ETL_TOKEN", "")
    if not token:
        raise RuntimeError("Falta configurar GITHUB_ETL_TOKEN en Railway.")
    return requests.request(metodo, f"https://api.github.com/repos/{ETL_REPO}{ruta}", timeout=20,
                            headers={"Authorization": f"Bearer {token}",
                                     "Accept": "application/vnd.github+json",
                                     "X-GitHub-Api-Version": "2022-11-28"}, **kw)


def _etl_ultima_corrida():
    r = _gh("GET", f"/actions/workflows/{ETL_WORKFLOW}/runs?per_page=1")
    r.raise_for_status()
    runs = r.json().get("workflow_runs") or []
    if not runs:
        return None
    x = runs[0]
    return {"status": x.get("status"), "conclusion": x.get("conclusion"), "evento": x.get("event"),
            "inicio": x.get("run_started_at") or x.get("created_at"), "fin": x.get("updated_at"),
            "url": x.get("html_url"), "id": x.get("id")}


@app.route("/api/etl/estado")
def api_etl_estado():
    if not _puede("etl"):
        return jsonify({"error": "sin permiso"}), 403
    try:
        return jsonify({"ok": True, "corrida": _etl_ultima_corrida()})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/etl/correr", methods=["POST"])
def api_etl_correr():
    if not _puede("etl"):
        return jsonify({"error": "sin permiso"}), 403
    try:
        ult = _etl_ultima_corrida()
        if ult and ult["status"] in ("queued", "in_progress", "waiting", "pending", "requested"):
            return jsonify({"error": "El ETL ya está corriendo. Espera a que termine.", "corrida": ult}), 409
        r = _gh("POST", f"/actions/workflows/{ETL_WORKFLOW}/dispatches", json={"ref": "main"})
        if r.status_code != 204:
            return jsonify({"error": f"GitHub respondió {r.status_code}: {r.text[:200]}"}), 502
        print(f"   [etl] corrida manual pedida por {_usuario_actual() or 'local'}")
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


def _extraer_texto(msg):
    # Con Sonnet 5 (y en general con thinking activo) content[0] suele ser un
    # ThinkingBlock, no el TextBlock con la respuesta final — hay que buscarlo.
    for block in msg.content:
        if block.type == "text":
            return block.text
    return ""


@app.route("/api/analizar_ia", methods=["POST"])
def api_analizar_ia():
    bloqueo = _limite_ia()
    if bloqueo:
        return bloqueo
    try:
        import anthropic
        data = request.get_json(force=True)
        panel     = data.get("panel","director")
        periodo_a = data.get("periodo_a","")
        periodo_b = data.get("periodo_b")
        ventas_a  = data.get("ventas_a",0)
        ventas_b  = data.get("ventas_b")
        monto_a   = data.get("monto_a",0)
        proyecto  = data.get("proyecto","Todos")

        if panel == "funnel":
            datos_actual   = data.get("datos_actual")
            datos_anterior = data.get("datos_anterior")

            # Compatibilidad con payloads antiguos (sin datos_actual estructurado)
            if not datos_actual:
                datos_actual = {
                    "leads_totales": data.get("leads_total", 0),
                    "leads_con_dni": data.get("leads_dni", 0),
                    "leads_digitales": data.get("leads_digital", 0),
                    "contactados": data.get("prospectos", 0),
                    "visitas": data.get("visitas", 0),
                    "separaciones": data.get("separaciones", 0),
                    "ventas": data.get("ventas", 0),
                    "tiempo_respuesta_mediana_min": data.get("tiempo_respuesta_median"),
                    "canal_lider": data.get("canal_top", "—"),
                    "asesor_destacado": data.get("asesor_top", "—"),
                }

            tiene_comparacion = bool(periodo_b) and bool(datos_anterior)

            datos_actual_json = json.dumps(datos_actual, ensure_ascii=False, indent=2)
            bloque_anterior = (
                f"\n\nDATOS DEL PERÍODO ANTERIOR ({periodo_b}):\n"
                f"{json.dumps(datos_anterior, ensure_ascii=False, indent=2)}"
                if tiene_comparacion else ""
            )
            comparacion_txt = (
                f", comparado con el período anterior {periodo_b}"
                if tiene_comparacion else
                " (no hay período de comparación activo: basa la severidad de las alertas en "
                "benchmarks razonables del sector inmobiliario, ej. dropout >80% en una etapa es crítico)"
            )

            prompt = f"""Eres un consultor senior de marketing y ventas inmobiliario. Te paso el panorama completo de Marketing del período {periodo_a} para el proyecto {proyecto}{comparacion_txt}:

DATOS DEL PERÍODO ACTUAL ({periodo_a}):
{datos_actual_json}{bloque_anterior}

Genera el análisis en este formato exacto:

## 🚨 ALERTAS CRÍTICAS
Lista cada problema real (no genérico) con:
- Qué está pasando (con el número exacto)
- Por qué es grave (impacto en el negocio)
- Severidad: 🔴 Crítico / 🟡 Atención / 🟢 Monitorear
Ordena de más a menos grave. Si no hay comparación previa, basa la severidad en benchmarks razonables del sector inmobiliario (ej. dropout >80% en una etapa es crítico).

## 📈 QUÉ MEJORÓ O FUNCIONA BIEN
Solo lo que tenga evidencia numérica clara, con el dato que lo respalda.

## 🔍 DIAGNÓSTICO CRUZADO
Conecta al menos 2 pestañas distintas para explicar una causa-efecto (ej: canal X trae volumen pero Y% es de baja calidad, o gasto en campaña Z subió pero CPL empeoró).

## ✅ PLAN DE ACCIÓN
Máximo 3 acciones, cada una con:
- Qué hacer específicamente (no genérico tipo 'mejorar seguimiento')
- Quién debería ejecutarlo si el dato lo permite (ej. asesor, canal)
- Impacto esperado si se corrige

Sé directo, usa los números reales, nunca inventes causas sin dato que las respalde. Si falta información para confirmar una hipótesis, dilo explícitamente en vez de asumir. Cada fila de datos (ej. un mes en evolucion_mensual, o una entrada de por_proyecto) tiene varios campos numéricos seguidos (leads, visitas, separaciones, ventas): antes de citar un número, verifica el NOMBRE exacto del campo — nunca lo asumas por su posición en la fila. Máximo 350 palabras total."""
        else:
            comp_txt = ""
            if periodo_b and ventas_b is not None:
                delta = ventas_a - ventas_b
                comp_txt = f"\nComparación: Período B ({periodo_b}): {ventas_b} ventas. Δ = {'+' if delta>=0 else ''}{delta} unidades."
            prompt = f"""Eres analista comercial inmobiliario. Analiza los siguientes datos del dashboard y entrega un resumen ejecutivo conciso en español.

Panel: {panel.upper()}
Proyecto: {proyecto}
Período A: {periodo_a} → {ventas_a} ventas · S/ {monto_a:,}{comp_txt}

Entrega:
1. Observación principal (1-2 oraciones)
2. Punto positivo destacado
3. Riesgo o alerta (si aplica)
4. Recomendación concreta

Sé directo y práctico. Máximo 150 palabras."""

        client = anthropic.Anthropic(api_key=os.getenv("ANTHROPIC_API_KEY",""))
        create_kwargs = dict(
            # El panel funnel maneja JSON denso (varios campos numéricos por fila,
            # ej. leads/visitas/separaciones/ventas) donde Haiku puede confundir
            # columnas adyacentes; Sonnet es más confiable citando el campo correcto.
            model="claude-sonnet-5" if panel == "funnel" else "claude-haiku-4-5",
            # Sonnet 5 corre "adaptive thinking" prendido por defecto si no se manda
            # thinking (a diferencia de generaciones previas) y esos tokens de
            # pensamiento salen del mismo max_tokens — con 1600 el análisis se
            # cortaba a mitad de camino porque el thinking se comía casi todo el
            # presupuesto. Se sube a 4000 para dejarle espacio real a la respuesta
            # visible (pedimos máx. 350 palabras en el prompt, ~500-600 tokens).
            max_tokens=4000 if panel == "funnel" else 1000,
            messages=[{"role":"user","content":prompt}]
        )
        if panel == "funnel":
            create_kwargs["output_config"] = {"effort": "medium"}
        msg = client.messages.create(**create_kwargs)
        return jsonify({"analisis": _extraer_texto(msg)})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


# ── Límite de uso de la IA por usuario ─────────────────────────────────────
# Cada consulta a la IA (chat, análisis, PPT) cuesta en la API de Anthropic.
# Para que nadie dispare la factura, cada usuario (o IP si no hay login) tiene un
# tope por hora y por día. En memoria: hay un solo worker de gunicorn.
IA_MAX_HORA = 30
IA_MAX_DIA = 150
IA_MAX_PREGUNTA = 2000  # caracteres por pregunta del chat
_ia_uso = {}  # quien -> [timestamps]


def _limite_ia():
    """None si puede usar la IA; si no, la respuesta 429 con el motivo."""
    quien = _usuario_actual() or request.headers.get("X-Forwarded-For", request.remote_addr or "").split(",")[0].strip()
    ahora = time.time()
    usos = [t for t in _ia_uso.get(quien, []) if ahora - t < 86400]
    en_hora = sum(1 for t in usos if ahora - t < 3600)
    if en_hora >= IA_MAX_HORA:
        espera = int((3600 - (ahora - min(t for t in usos if ahora - t < 3600))) // 60) + 1
        _ia_uso[quien] = usos
        return jsonify({"error": f"Llegaste al límite de {IA_MAX_HORA} consultas a la IA por hora. Vuelve a intentar en {espera} min."}), 429
    if len(usos) >= IA_MAX_DIA:
        _ia_uso[quien] = usos
        return jsonify({"error": f"Llegaste al límite de {IA_MAX_DIA} consultas a la IA por día. Vuelve a intentar mañana."}), 429
    usos.append(ahora)
    _ia_uso[quien] = usos
    return None


@app.route("/api/generar_ppt_marketing", methods=["POST"])
def api_generar_ppt_marketing():
    bloqueo = _limite_ia()
    if bloqueo:
        return bloqueo
    try:
        import anthropic
        from ppt_marketing import generar_ppt

        data = request.get_json(force=True)
        periodo_label = data.get("periodoLabel", "")
        tiene_comparacion = bool(data.get("tieneComparacion"))
        proyectos = data.get("proyectos") or []
        if not proyectos:
            return jsonify({"error": "No hay proyectos con leads en ese período"}), 400

        resumen = [{
            "proyecto": p.get("nombre"),
            "leads_semana": p.get("leadsA"),
            "leads_periodo_comparacion": p.get("leadsB"),
            "pct_cambio_leads": p.get("pctCambio"),
            "visitas_semana": p.get("visitasA"),
            "canales": p.get("canales", []),
        } for p in proyectos]

        prompt = f"""Eres consultor senior de marketing inmobiliario. Te paso datos de la semana ({periodo_label}) de varios proyectos, con el desglose de leads y visitas por canal:

{json.dumps(resumen, ensure_ascii=False, indent=2)}

Para CADA proyecto, escribe un párrafo de análisis de 3-4 oraciones en español, estilo consultor senior, directo y sin relleno, citando SIEMPRE números exactos del JSON (leads totales, % que representa el canal principal sobre el total, visitas generadas por ese canal, y si el volumen de leads subió o bajó vs. el período de comparación cuando exista). No repitas la misma estructura de frase en todos los proyectos. No uses viñetas, un solo párrafo corrido por proyecto.

Responde ÚNICAMENTE con un JSON válido (sin texto extra, sin markdown, sin \\`\\`\\`), con esta forma exacta:
{{"analisis": {{"NOMBRE_DEL_PROYECTO_TAL_CUAL_EN_EL_JSON_DE_ARRIBA": "párrafo del proyecto"}}}}"""

        client = anthropic.Anthropic(api_key=os.getenv("ANTHROPIC_API_KEY", ""))
        msg = client.messages.create(
            model="claude-sonnet-5",
            max_tokens=4000,
            output_config={"effort": "medium"},
            messages=[{"role": "user", "content": prompt}],
        )
        texto = _extraer_texto(msg)
        analisis_map = {}
        try:
            m = re.search(r"\{.*\}", texto, re.S)
            if m:
                analisis_map = json.loads(m.group(0)).get("analisis", {})
        except Exception:
            analisis_map = {}

        for p in proyectos:
            p["analisis"] = analisis_map.get(p.get("nombre"), "")

        buf = generar_ppt(periodo_label, tiene_comparacion, proyectos)
        from flask import send_file
        return send_file(
            buf,
            as_attachment=True,
            download_name="Reunion_Semanal_Marketing.pptx",
            mimetype="application/vnd.openxmlformats-officedocument.presentationml.presentation",
        )
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/chat_ia", methods=["POST"])
def api_chat_ia():
    bloqueo = _limite_ia()
    if bloqueo:
        return bloqueo
    try:
        import anthropic
        data       = request.get_json(force=True)
        proyecto   = data.get("proyecto", "Todos")
        periodo_a  = data.get("periodo_a", "")
        periodo_b  = data.get("periodo_b")
        datos_actual   = data.get("datos_actual")
        datos_anterior = data.get("datos_anterior")
        analisis_previo          = data.get("analisis_previo")
        analisis_previo_periodo  = data.get("analisis_previo_periodo")
        history  = data.get("history", [])
        question = str(data.get("question", ""))[:IA_MAX_PREGUNTA]

        # Compatibilidad con el formato viejo (contexto en texto plano)
        context_legacy = data.get("context", "")
        if not datos_actual and context_legacy:
            datos_actual = {"resumen": context_legacy}

        tiene_comparacion = bool(periodo_b) and bool(datos_anterior)

        datos_actual_json = json.dumps(datos_actual or {}, ensure_ascii=False, indent=2)
        bloque_anterior = (
            f"\n\nDATOS DEL PERÍODO ANTERIOR ({periodo_b}):\n"
            f"{json.dumps(datos_anterior, ensure_ascii=False, indent=2)}"
            if tiene_comparacion else ""
        )
        bloque_analisis_previo = (
            f"\n\nANÁLISIS PREVIO GENERADO EN ESTA SESIÓN (período: {analisis_previo_periodo or periodo_a}):\n"
            f"{analisis_previo}"
            if analisis_previo else ""
        )

        system = f"""Eres el mismo consultor senior de marketing y ventas inmobiliario. Responde la pregunta del usuario usando SOLO los datos reales del contexto que tienes (las 5 pestañas + comparación si existe). Si el usuario pregunta algo que los datos no pueden responder, dilo explícitamente en vez de inventar. Da respuestas concretas con números, no genéricas. Si es relevante, sugiere una acción concreta al final. Responde en español, directo, sin relleno.

Antes de citar una cifra, ubica exactamente en qué nivel del JSON está (agregado de "Todos los proyectos" vs. una entrada específica dentro de por_proyecto) y usa ese número tal cual — nunca mezcles el agregado de todos los proyectos con el de un proyecto puntual, y nunca repitas un número distinto al que diste antes para la misma pregunta sin explicar por qué cambió.

Cada fila de datos (ej. un mes en evolucion_mensual) tiene varios campos numéricos seguidos (leads, visitas, separaciones, ventas): antes de responder, verifica el NOMBRE exacto del campo que te preguntan y usa su valor — nunca asumas un número por su posición en la fila ni por cercanía con otro campo.

Proyecto: {proyecto} | Período: {periodo_a}

DATOS DEL PERÍODO ACTUAL ({periodo_a}):
{datos_actual_json}{bloque_anterior}{bloque_analisis_previo}"""

        # Historial completo de la sesión (tope alto solo como salvaguarda ante
        # una conversación anormalmente larga, no como recorte funcional).
        messages = [{"role": h["role"], "content": h["content"]} for h in history[-40:]]
        messages.append({"role": "user", "content": question})

        client = anthropic.Anthropic(api_key=os.getenv("ANTHROPIC_API_KEY",""))
        msg = client.messages.create(
            # Mismo motivo que en /api/analizar_ia: el JSON trae varios campos
            # numéricos por fila y Sonnet es más confiable citando el correcto.
            model="claude-sonnet-5",
            max_tokens=700,
            system=system,
            messages=messages,
            output_config={"effort": "medium"},
        )
        return jsonify({"reply": _extraer_texto(msg)})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


# ══════════════════════════════════════════════════════════════
# ARRANQUE
# ══════════════════════════════════════════════════════════════

import threading
threading.Thread(target=actualizar_cache, daemon=True).start()

scheduler = BackgroundScheduler(timezone=LIMA)
scheduler.add_job(actualizar_cache, "interval", hours=1)
scheduler.start()

if __name__ == "__main__":
    app.run(debug=True, port=int(os.environ.get("PORT", 5000)))