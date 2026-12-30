"""
Sección Crezco (aliado comercial): su comunidad, eventos y comisiones.

Crezco aparece en Evolta como ComoSeEntero = INVERSIFICA. Sus clientes solo
compran Invest Living (Helio y Orué) y se les paga una comisión del 1.5% del
precio de venta SIN IGV de cada departamento, más el IGV de la comisión:
    precio sin IGV = precio de venta ÷ (1 + IGV_VENTA)      (9 %: el 18 % se
                     aplica solo a la mitad del precio, la otra es terreno)
    comisión       = precio sin IGV × 1.5 %
    total a pagar  = comisión × (1 + IGV_COMISION)          (18 %: es un servicio)

Lo que se edita desde el dashboard (eventos subidos en Excel y el seguimiento
de pagos de comisiones que registra Cobranza) se guarda en un JSON. En Railway
debe vivir en un volumen persistente: CREZCO_DATA_PATH, o la misma carpeta de
PRICING_CONFIG_PATH; si no, se pierde en cada despliegue.
"""
import io
import json
import os
import re
import threading
import unicodedata
import uuid
from datetime import datetime, date

import pandas as pd
import pytz

LIMA = pytz.timezone("America/Lima")

CANAL = "INVERSIFICA"
PROYECTOS = ("HELIO - SANTA BEATRIZ", "DOMINGO ORUE")
PCT_COMISION = 0.015
IGV_VENTA = 0.09       # IGV efectivo de la primera venta de un inmueble
IGV_COMISION = 0.18    # IGV de la comisión (servicio)


def calc_comision(precio):
    """(precio sin IGV, comisión, IGV de la comisión, total a pagar)."""
    sin_igv = precio / (1 + IGV_VENTA)
    base = sin_igv * PCT_COMISION
    igv = base * IGV_COMISION
    return sin_igv, base, igv, base + igv

_base_dir = os.path.dirname(os.getenv("PRICING_CONFIG_PATH") or "") or \
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
RUTA = os.getenv("CREZCO_DATA_PATH") or os.path.join(_base_dir, "crezco.json")
_lock = threading.Lock()


# ── almacenamiento ────────────────────────────────────────────
def _leer():
    try:
        with open(RUTA, encoding="utf-8") as f:
            d = json.load(f)
    except FileNotFoundError:
        d = {}
    except Exception as e:
        print(f"   !! crezco: no se pudo leer {RUTA}: {e}")
        d = {}
    d.setdefault("eventos", [])
    d.setdefault("comisiones", {})
    d.setdefault("proyeccion", {})
    return d


def _escribir(d):
    os.makedirs(os.path.dirname(RUTA), exist_ok=True)
    tmp = RUTA + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False, indent=1)
    os.replace(tmp, RUTA)


def _ahora():
    return datetime.now(LIMA).strftime("%Y-%m-%d %H:%M")


# ── normalización ─────────────────────────────────────────────
def _txt(v):
    s = str(v if v is not None else "").strip()
    return "" if s.lower() in ("nan", "none", "nat") else s


def _sin_tildes(s):
    return "".join(c for c in unicodedata.normalize("NFD", s) if unicodedata.category(c) != "Mn")


def _tokens(nombre):
    s = _sin_tildes(_txt(nombre).upper())
    return [t for t in re.split(r"[^A-Z]+", s) if len(t) >= 3]


def _cel(v):
    d = re.sub(r"\D", "", _txt(v))
    if d.endswith(".0"):
        d = d[:-2]
    d = d[-9:] if len(d) >= 9 else ""
    return d if d.startswith("9") else ""


def _dni(v):
    s = re.sub(r"\.0+$", "", _txt(v)).upper()
    return s.lstrip("0") or ""


def _num(v):
    try:
        return float(str(v).replace(",", ""))
    except Exception:
        return 0.0


def _fecha(v):
    s = _txt(v)[:10]
    return s if re.match(r"^\d{4}-\d{2}-\d{2}$", s) else ""


def _mes_siguiente(f):
    if not f:
        return ""
    y, m = int(f[:4]), int(f[5:7])
    y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return f"{y:04d}-{m:02d}"


def _es_crezco(r):
    return CANAL in _txt(r.get("ComoSeEntero")).upper()


def _fin_corto(v):
    """Tipo de financiamiento sin los bonos: "Crédito Hipotecario / Bono Mivivienda" → "Crédito Hipotecario"."""
    return _txt(v).split("/")[0].strip()


def _titulo(s):
    return " ".join(w.capitalize() for w in _txt(s).split())


# ── lectura del Excel de un evento ────────────────────────────
def leer_lista(archivo):
    """Excel o CSV con nombre y celular → [{nombre, celular}]. Detecta las
    columnas por el encabezado (Nombre/Apellido, Celular/Teléfono/WhatsApp)."""
    nombre_archivo = (getattr(archivo, "filename", "") or "").lower()
    data = archivo.read()
    if nombre_archivo.endswith(".csv"):
        df = pd.read_csv(io.BytesIO(data), dtype=str, sep=None, engine="python")
    else:
        df = pd.read_excel(io.BytesIO(data), dtype=str)
    df = df.fillna("")
    cols = list(df.columns)
    norm = {c: _sin_tildes(str(c).upper()) for c in cols}
    c_nom = [c for c in cols if "NOMBRE" in norm[c]]
    c_ape = [c for c in cols if "APELLIDO" in norm[c] and c not in c_nom]
    c_dni = [c for c in cols if re.search(r"DNI|DOCUMENTO", norm[c])]
    c_mod = [c for c in cols if "MODALIDAD" in norm[c]]
    c_aco = [c for c in cols if "ACOMPA" in norm[c]]
    c_cel = [c for c in cols if c not in c_dni and any(k in norm[c] for k in ("CEL", "TEL", "MOVIL", "WHATS", "NUMERO", "FONO"))]
    if not c_nom and not c_cel and len(cols) >= 2:
        c_nom, c_cel = [cols[0]], [cols[1]]
    out, vistos = [], set()
    for _, r in df.iterrows():
        nombre = " ".join(_txt(r[c]) for c in (c_nom + c_ape) if _txt(r[c]) and "@" not in _txt(r[c]))
        cel = next((_cel(r[c]) for c in c_cel if _cel(r[c])), "")
        dni = next((_dni(r[c]) for c in c_dni if re.fullmatch(r"\d{7,12}", _dni(r[c]) or "")), "")
        if not nombre and not cel and not dni:
            continue
        clave = dni or cel or "N:" + " ".join(sorted(_tokens(nombre)))
        if clave in vistos:
            continue
        vistos.add(clave)
        mod = "Virtual" if any("VIRTUAL" in _sin_tildes(_txt(r[c]).upper()) for c in c_mod) else "Presencial"
        aco = next((int(_num(r[c])) for c in c_aco if _num(r[c]) > 0), 0)
        out.append({"nombre": _titulo(nombre), "celular": cel, "dni": dni, "modalidad": mod, "acomp": aco})
    return out


def guardar_evento(nombre, fecha, invitados=None, asistentes=None, evento_id=None):
    with _lock:
        d = _leer()
        ev = next((e for e in d["eventos"] if e["id"] == evento_id), None) if evento_id else None
        if ev is None:
            ev = {"id": uuid.uuid4().hex[:10], "creado": _ahora(), "invitados": [], "asistentes": []}
            d["eventos"].append(ev)
        if nombre:
            ev["nombre"] = nombre.strip()[:120]
        if fecha:
            ev["fecha"] = _fecha(fecha)
        if invitados is not None:
            ev["invitados"] = invitados
        if asistentes is not None:
            ev["asistentes"] = asistentes
        ev["actualizado"] = _ahora()
        _escribir(d)
        return ev


def borrar_evento(evento_id):
    with _lock:
        d = _leer()
        antes = len(d["eventos"])
        d["eventos"] = [e for e in d["eventos"] if e["id"] != evento_id]
        _escribir(d)
        return len(d["eventos"]) < antes


def guardar_comision(cid, estado=None, mes_pago=None, fecha_pago=None, nota=None, usuario=""):
    with _lock:
        d = _leer()
        c = d["comisiones"].setdefault(cid, {})
        if estado in ("Pendiente", "Pagada"):
            c["estado"] = estado
        if mes_pago is not None:
            c["mes_pago"] = mes_pago if re.match(r"^\d{4}-\d{2}$", mes_pago or "") else ""
        if fecha_pago is not None:
            c["fecha_pago"] = _fecha(fecha_pago)
        if nota is not None:
            c["nota"] = str(nota).strip()[:200]
        c["actualizado"] = _ahora()
        c["por"] = usuario
        _escribir(d)
        return c


def guardar_proyeccion(pid, mes, usuario=""):
    """Mes en que se espera que una separación vigente pase a venta y genere la
    comisión (YYYY-MM). Vacío = sin mes proyectado."""
    with _lock:
        d = _leer()
        x = d["proyeccion"].setdefault(pid, {})
        x["mes"] = mes if re.match(r"^\d{4}-\d{2}$", mes or "") else ""
        x["sig_mes"] = bool(x["mes"])
        x["actualizado"] = _ahora()
        x["por"] = usuario
        _escribir(d)
        return x


# ── armado de los datos de la sección ─────────────────────────
_EST_VENTA = ("MINUTA", "ENTREGADO", "LISTO ENTREGA", "CANCELADO", "PAGANDO SIN MINUTA")


def _estado_sep(estado):
    e = _sin_tildes(_txt(estado).upper())
    if e.startswith("SEPARA"):
        return "Vigente"
    if e.startswith("DEVUELT"):
        return "Cayó"
    if any(e.startswith(x) for x in _EST_VENTA):
        return "Venta"
    return ""


def armar(cache):
    """Todo lo que ve la sección, ya filtrado a la comunidad Crezco. Nada de
    otros canales sale de aquí (Crezco puede tener su propio usuario).

    Funnel: Convocados (lista de invitados, Excel) → Visitas (asistieron al
    evento, Excel) → Potenciales (prospectos trabajados en Evolta) → Separaciones (Stock de
    Evolta: separados, vendidos y caídos) → Ventas."""
    guardado = _leer()
    prospectos = [r for r in cache.get("prospectos") or [] if _es_crezco(r)]
    ventas = [r for r in cache.get("ventas") or [] if _es_crezco(r)]
    devueltas = [r for r in cache.get("ventas_devueltas") or [] if _es_crezco(r)]
    stock = [r for r in cache.get("stock") or [] if _es_crezco(r)]

    personas = {}

    def _p(dni, nombre, cel):
        k = dni or ("C:" + cel if cel else "N:" + " ".join(sorted(_tokens(nombre))))
        p = personas.get(k)
        if p is None:
            p = personas[k] = {"dni": dni, "nombre": _titulo(nombre), "celular": cel,
                               "proyecto": "", "registro": "", "interes": "", "ultimo": "", "asesor": "",
                               "es_lead": False, "convocado": "", "asistio": "", "modalidad": "",
                               "separo": "", "compro": "", "cayo": "", "sep_vigente": False}
        if cel and not p["celular"]:
            p["celular"] = cel
        if nombre and not p["nombre"]:
            p["nombre"] = _titulo(nombre)
        return p

    def _min(p, campo, f):
        if f and (not p[campo] or f < p[campo]):
            p[campo] = f

    # Potenciales: prospectos registrados en Evolta
    for r in prospectos:
        nombre = (_txt(r.get("Nombres")) + " " + _txt(r.get("ApellidoPaterno"))).strip()
        p = _p(_dni(r.get("NroDocumento")), nombre, _cel(r.get("TelefonoCelular") or r.get("Celular")))
        p["es_lead"] = True
        _min(p, "registro", _fecha(r.get("FechaRegistro")))
        p["proyecto"] = p["proyecto"] or _txt(r.get("Proyecto"))
        p["interes"] = p["interes"] or _txt(r.get("NivelInteres"))
        ult = _fecha(r.get("Fecha_UltimaAccion"))
        if ult > p["ultimo"]:
            p["ultimo"] = ult
        p["asesor"] = p["asesor"] or _titulo(r.get("Responsable"))
        # ¿Sigue vigente en Evolta? Una persona puede tener más de un prospecto (Helio y Orué)
        if _txt(r.get("Estado")).upper() != "CERRADO":
            p["abierto"] = True
            if _txt(r.get("NivelInteres")) or ult:
                p["potencial"] = True

    # Separaciones (Stock de Evolta): una por departamento, con su estado actual
    separaciones = []
    for r in stock:
        if "DEPARTAMENTO" not in _txt(r.get("TipoInmueble")).upper():
            continue
        est = _estado_sep(r.get("Estado"))
        if not est:
            continue
        fsep = _fecha(r.get("FechaSepDefinitiva"))
        # Devuelto sin separación definitiva = solo fue una separación temporal
        # que se liberó: no cuenta como separación ni como caída.
        if est == "Cayó" and not fsep:
            continue
        p = _p(_dni(r.get("NroDocumento")), _txt(r.get("Nombres")), "")
        _min(p, "separo", fsep or "0000-00-00")
        if est == "Vigente":
            p["sep_vigente"] = True
        if est == "Cayó":
            _min(p, "cayo", fsep or "0000-00-00")
            p["tiene_caida"] = True
        p["tiene_sep"] = True
        p["proyecto"] = _txt(r.get("Proyecto")) or p["proyecto"]
        p["asesor"] = _titulo(r.get("Vendedor")) or p["asesor"]
        separaciones.append({"cliente": _titulo(r.get("Nombres")), "dni": _dni(r.get("NroDocumento")),
                             "proyecto": _txt(r.get("Proyecto")), "depa": _txt(r.get("NroInmuebleActual")),
                             "fecha_sep": fsep, "precio": round(_num(r.get("PrecioVentaSoles")), 2),
                             "estado": est, "asesor": _titulo(r.get("Vendedor")), "fecha_venta": "",
                             # del Stock (ETL): financiamiento desde la separación y motivo de la caída
                             "financiamiento": _fin_corto(r.get("TipoFinanciamiento")),
                             "motivo": _txt(r.get("MotivoDevolucion")) if est == "Cayó" else "",
                             "fecha_dev": _fecha(r.get("FechaDevolucion")) if est == "Cayó" else ""})

    # Ventas (reporte de ventas: minuta o más)
    for r in ventas:
        p = _p(_dni(r.get("NroDocumentoTitular")), _txt(r.get("NombresTitular")), _cel(r.get("TelefonoCelular")))
        f = _fecha(r.get("FechaVenta"))
        _min(p, "separo", f)
        if not _txt(r.get("Estado")).upper().startswith("SEPARA"):
            _min(p, "compro", f)
        p["proyecto"] = _txt(r.get("Proyecto")) or p["proyecto"]
        p["asesor"] = _titulo(r.get("Vendedor")) or p["asesor"]
        if "DEPARTAMENTO" in _txt(r.get("TipoInmueble")).upper():
            depa = _txt(r.get("NroInmueble"))
            s = next((x for x in separaciones if x["depa"] == depa and x["proyecto"] == _txt(r.get("Proyecto"))), None)
            if s is None:  # vendida pero ya no figura en el stock de la comunidad
                s = {"cliente": _titulo(r.get("NombresTitular")), "dni": _dni(r.get("NroDocumentoTitular")),
                     "proyecto": _txt(r.get("Proyecto")), "depa": depa, "fecha_sep": f,
                     "precio": round(_num(r.get("PrecioVentaSoles")), 2), "estado": "Venta",
                     "asesor": _titulo(r.get("Vendedor")), "fecha_venta": f}
                separaciones.append(s)
            s["estado"], s["fecha_venta"] = "Venta", f
    # caída que luego separó otro depa: se marca como cambio
    for s in separaciones:
        if s["estado"] == "Cayó" and s["dni"]:
            otra = any(x is not s and x["dni"] == s["dni"] and x["estado"] in ("Vigente", "Venta") for x in separaciones)
            s["cambio"] = otra
    # Celular: el del prospecto a veces es de relleno (ej. 955555555) porque se
    # registra en el evento sin el número; cuando la persona avanza, Evolta guarda
    # el real en el contacto. Se toma el de la etapa más avanzada:
    # venta > separación (Stock) > visita > prospecto. Dentro de cada etapa, el más reciente.
    cel_etapa = {}  # dni -> (prioridad, fecha, celular)

    def _cel_mejor(dni, cel, prio, fecha):
        if not dni or not cel:
            return
        act = cel_etapa.get(dni)
        if act is None or (prio, fecha) > (act[0], act[1]):
            cel_etapa[dni] = (prio, fecha, cel)

    for r in cache.get("visitas") or []:
        _cel_mejor(_dni(r.get("NroDocTitular")), _cel(r.get("TelefonoCelular") or r.get("Celular")), 1, _fecha(r.get("FechaVisita")))
    for r in cache.get("stock") or []:
        _cel_mejor(_dni(r.get("NroDocumento")), _cel(r.get("TelefonoCelular") or r.get("Celular") or r.get("Telefono")), 2, _fecha(r.get("FechaSepDefinitiva")))
    for r in (cache.get("ventas") or []) + (cache.get("ventas_devueltas") or []):
        _cel_mejor(_dni(r.get("NroDocumentoTitular")), _cel(r.get("TelefonoCelular")), 3, _fecha(r.get("FechaVenta")))
    for dni, (_, _, cel) in cel_etapa.items():
        if dni in personas:
            personas[dni]["celular"] = cel

    for p in personas.values():
        if p["separo"] == "0000-00-00":
            p["separo"] = ""
        if p["cayo"] == "0000-00-00":
            p["cayo"] = ""
    # Financiamiento (hipotecario, directo, ahorro, contado...): solo lo trae el
    # reporte de Ventas, que arranca en la minuta; las separaciones todavía no lo tienen.
    fin = {}
    for r in (cache.get("ventas") or []) + (cache.get("ventas_devueltas") or []):
        tipo = _fin_corto(r.get("TipoFinanciamiento"))
        if tipo:
            k = (_txt(r.get("Proyecto")).upper(), re.sub(r"\.0+$", "", _txt(r.get("NroInmueble"))), _dni(r.get("NroDocumentoTitular")))
            fin[k] = (tipo, _txt(r.get("EntidadFinanciamiento")))
    for x in separaciones:
        f = fin.get((_txt(x["proyecto"]).upper(), re.sub(r"\.0+$", "", _txt(x["depa"])), x["dni"]))
        # el reporte de Ventas (desde la minuta) trae además la entidad; si no, queda lo del Stock
        if f:
            x["financiamiento"], x["entidad"] = f[0] or x.get("financiamiento", ""), f[1]
        else:
            x["financiamiento"], x["entidad"] = x.get("financiamiento", ""), ""
    separaciones.sort(key=lambda x: x["fecha_sep"] or "", reverse=True)
    for x in separaciones:  # cada persona lleva sus depas separados (se ven en "Tu comunidad")
        p = personas.get(x["dni"]) if x["dni"] else None
        if p is not None:
            p.setdefault("depas", []).append({k: x.get(k) for k in ("proyecto", "depa", "fecha_sep", "estado", "cambio", "precio", "financiamiento", "entidad", "motivo", "fecha_dev")})

    # índices para cruzar las listas de eventos
    por_cel, por_tok = {}, []
    por_dni = {p["dni"]: p for p in personas.values() if p["dni"]}
    for p in personas.values():
        if p["celular"]:
            por_cel.setdefault(p["celular"], p)
        t = set(_tokens(p["nombre"]))
        if len(t) >= 2:
            por_tok.append((t, p))

    def _buscar(item):
        if item.get("dni") and item["dni"] in por_dni:
            return por_dni[item["dni"]]
        if item.get("celular") and item["celular"] in por_cel:
            return por_cel[item["celular"]]
        t = set(_tokens(item.get("nombre")))
        if len(t) >= 2:
            cands = [p for (pt, p) in por_tok if t <= pt or pt <= t]
            if len(cands) == 1:
                return cands[0]
        return None

    def _buscar_o_crear(item):
        p = _buscar(item)
        if p is None:
            p = _p(item.get("dni") or "", item.get("nombre"), item.get("celular"))
            if p["dni"]:
                por_dni.setdefault(p["dni"], p)
            if p["celular"]:
                por_cel.setdefault(p["celular"], p)
            t = set(_tokens(p["nombre"]))
            if len(t) >= 2:
                por_tok.append((t, p))
        return p

    eventos = []
    MODS = ("Presencial", "Virtual")
    for ev in sorted(guardado["eventos"], key=lambda e: e.get("fecha") or "", reverse=True):
        inv, asi = ev.get("invitados") or [], ev.get("asistentes") or []
        fe = ev.get("fecha") or ""
        st = {m: {"invitados": 0, "asistentes": 0, "inv_separaron": 0, "inv_compraron": 0,
                  "asis_separaron": 0, "asis_compraron": 0, "asis_leads": 0,
                  "sep_depas": 0, "comp_depas": 0, "acomp": 0} for m in MODS}
        mod_de = {}
        comp_inv, comp_asis, sep_inv = [], [], []

        # Al evento solo se le atribuyen las separaciones HECHAS DESDE su fecha
        # (una separación anterior no la generó este evento).
        def _ds_ev(p):
            return [d for d in (p.get("depas") or []) if fe and (d.get("fecha_sep") or "") >= fe]

        def _ventas_ev(p):
            return [d for d in _ds_ev(p) if d.get("estado") == "Venta"]

        def _comprador(p, m, cel=""):
            vs = _ventas_ev(p)
            return {"nombre": p["nombre"], "celular": p["celular"] or cel, "dni": p["dni"], "modalidad": m,
                    "asesor": p["asesor"], "fecha_venta": min((d.get("fecha_sep") or "" for d in vs), default=p["compro"]),
                    "depas": vs}
        for it in inv:
            m = it.get("modalidad") or "Presencial"
            st[m]["invitados"] += 1
            p = _buscar_o_crear(it)
            mod_de[id(p)] = m
            if m not in p.setdefault("modalidades", []):
                p["modalidades"].append(m)
            _min(p, "convocado", fe)
            if not p["modalidad"] or m == "Presencial":
                p["modalidad"] = m
            st[m]["inv_separaron"] += 1 if _ds_ev(p) else 0
            st[m]["inv_compraron"] += 1 if _ventas_ev(p) else 0
            if _ventas_ev(p):
                comp_inv.append(_comprador(p, m, it.get("celular") or ""))
            # Separaciones y ventas del evento, contadas por DEPA (de los invitados)
            ds = _ds_ev(p)
            if ds:
                st[m]["sep_depas"] += len(ds)
                st[m]["comp_depas"] += sum(1 for d in ds if d.get("estado") == "Venta")
                sep_inv.append(dict(_comprador(p, m, it.get("celular") or ""), depas=ds))
        asis_det = []
        for a in asi:
            p = _buscar_o_crear(a)
            m = mod_de.get(id(p)) or a.get("modalidad") or "Presencial"
            _min(p, "asistio", fe)
            _min(p, "convocado", fe)
            p["modalidad"] = p["modalidad"] or m
            st[m]["asistentes"] += 1
            st[m]["acomp"] += int(a.get("acomp") or 0)
            if m not in p.setdefault("modalidades", []):
                p["modalidades"].append(m)
            st[m]["asis_leads"] += 1 if p["es_lead"] else 0
            st[m]["asis_separaron"] += 1 if _ds_ev(p) else 0
            st[m]["asis_compraron"] += 1 if _ventas_ev(p) else 0
            if _ventas_ev(p):
                comp_asis.append(_comprador(p, m, a.get("celular") or ""))
            asis_det.append({"nombre": p["nombre"] or a.get("nombre"), "celular": a.get("celular") or p["celular"],
                             "modalidad": m, "acomp": int(a.get("acomp") or 0), "separo": bool(p["separo"]), "compro": bool(p["compro"])})
        tot = {k: sum(st[m][k] for m in MODS) for k in st["Presencial"]}
        eventos.append(dict(tot, id=ev["id"], nombre=ev.get("nombre") or "Evento", fecha=fe,
                            pct=(tot["asistentes"] / tot["invitados"]) if tot["invitados"] else None,
                            mod=st, tiene_virtual=st["Virtual"]["invitados"] > 0,
                            lista_invitados=inv, lista_asistentes=asis_det,
                            compradores_inv=comp_inv, compradores_asis=comp_asis, separados_inv=sep_inv, actualizado=ev.get("actualizado")))

    # comisiones: una por departamento vendido (las devueltas quedan anuladas)
    comisiones = []
    for r, devuelta in [(r, False) for r in ventas] + [(r, True) for r in devueltas]:
        if "DEPARTAMENTO" not in _txt(r.get("TipoInmueble")).upper():
            continue
        if _txt(r.get("Proyecto")).upper() not in PROYECTOS:
            continue
        cid = f"{_txt(r.get('CorrelativoOC'))}|{_txt(r.get('NroInmueble'))}"
        fv = _fecha(r.get("FechaVenta"))
        precio = _num(r.get("PrecioVentaSoles"))
        sin_igv, base, igv, total = calc_comision(precio)
        seg = guardado["comisiones"].get(cid, {})
        estado = "Anulada" if devuelta else (seg.get("estado") or "Pendiente")
        comisiones.append({
            "id": cid, "proyecto": _txt(r.get("Proyecto")), "depa": _txt(r.get("NroInmueble")),
            "cliente": _titulo(r.get("NombresTitular")), "fecha_venta": fv,
            "estado_venta": _txt(r.get("Estado")), "precio": round(precio, 2),
            "precio_sin_igv": round(sin_igv, 2), "comision_base": round(base, 2),
            "comision_igv": round(igv, 2),
            "comision": round(total, 2),   # total a pagar (comisión + IGV)
            "estado": estado,
            "mes_pago": seg.get("mes_pago") or _mes_siguiente(fv),
            "fecha_pago": seg.get("fecha_pago") or "", "nota": seg.get("nota") or "",
            "actualizado": seg.get("actualizado") or "", "por": seg.get("por") or "",
            "asesor": _titulo(r.get("Vendedor")),
        })
    comisiones.sort(key=lambda c: c["fecha_venta"], reverse=True)

    lista = []
    for p in personas.values():
        if p["compro"]:
            etapa = "Compró"
        elif p["sep_vigente"]:
            etapa = "Separó"
        elif p["cayo"] or p.get("tiene_caida"):
            etapa = "Cayó"
        elif p["separo"] or p.get("tiene_sep"):
            etapa = "Separó"
        elif p.get("potencial"):
            etapa = "Potencial"     # vigente en Evolta y trabajado por un asesor (nivel de interés o último contacto)
        elif p["es_lead"] and not p.get("abierto"):
            etapa = "Cerrado"       # todos sus prospectos están cerrados en Evolta
        elif p["asistio"]:
            etapa = "Visitó"
        elif p["convocado"]:
            etapa = "Convocado"
        else:
            etapa = "Registrado"    # prospecto Inversifica en Evolta que no fue convocado
        lista.append(dict(p, etapa=etapa, trabajado=bool(p["es_lead"] and (p["interes"] or p["ultimo"]))))
    lista.sort(key=lambda p: (p["compro"] or p["separo"] or p["asistio"] or p["convocado"] or p["registro"] or ""), reverse=True)

    # Calculadora de comisiones: depas DISPONIBLES (sin bloqueados) de Helio y Orué,
    # con lo justo para simular (sin datos de clientes).
    disponibles = []
    for r in cache.get("stock") or []:
        if _txt(r.get("Proyecto")).upper() not in PROYECTOS:
            continue
        if "DEPARTAMENTO" not in _txt(r.get("TipoInmueble")).upper():
            continue
        if _sin_tildes(_txt(r.get("Estado")).upper()) != "DISPONIBLE":
            continue
        disponibles.append({
            "proyecto": _txt(r.get("Proyecto")).upper(), "edificio": _txt(r.get("Edificio")),
            "depa": re.sub(r"\.0+$", "", _txt(r.get("NroInmuebleActual"))),
            "piso": re.sub(r"\.0+$", "", _txt(r.get("NroPiso"))), "modelo": _txt(r.get("Modelo")),
            "dorm": int(_num(r.get("NroDormitorios"))),
            "m2": round(_num(r.get("AreaTechada")) + 0.5 * _num(r.get("AreaLibre")), 2),
            "lista": round(_num(r.get("PrecioLista")), 2),
        })

    # Proyección: cada separación VIGENTE es una comisión que podría venir
    proyeccion = []
    for x in separaciones:
        if x["estado"] != "Vigente":
            continue
        pid = "P|" + x["proyecto"] + "|" + _txt(x["depa"])
        g = guardado["proyeccion"].get(pid) or {}
        sin_igv, base, igv, total = calc_comision(x["precio"] or 0)
        proyeccion.append({"id": pid, "cliente": x["cliente"], "proyecto": x["proyecto"], "depa": x["depa"],
                           "fecha_sep": x["fecha_sep"], "precio": x["precio"], "asesor": x["asesor"],
                           "financiamiento": x.get("financiamiento", ""),
                           "comision": round(total, 2),
                           # por defecto, el mes siguiente (como el mes de pago de las ventas)
                           "mes": g["mes"] if "mes" in g else _mes_siguiente(_ahora()[:10]),
                           "actualizado": g.get("actualizado", ""), "por": g.get("por", "")})

    return {
        "disponibles": disponibles,
        "canal": CANAL, "pct_comision": PCT_COMISION, "igv_venta": IGV_VENTA, "igv_comision": IGV_COMISION,
        "proyectos": list(PROYECTOS),
        "personas": lista, "eventos": eventos, "comisiones": comisiones, "separaciones": separaciones,
        "proyeccion": proyeccion,
        "updated_at": cache.get("updated_at"),
        "almacen_persistente": bool(os.getenv("CREZCO_DATA_PATH") or os.getenv("PRICING_CONFIG_PATH")),
    }
