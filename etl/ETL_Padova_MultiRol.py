import time
import os
import glob
import json
import shutil
import requests
import pandas as pd
import gspread
from google.oauth2.service_account import Credentials as ServiceCredentials
import smtplib
import traceback
from datetime import datetime, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.base import MIMEBase
from email import encoders
from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import Select
from selenium.webdriver.chrome.service import Service
from webdriver_manager.chrome import ChromeDriverManager

# ============================================================
# TIPO DE CAMBIO - eApi Perú (SBS/SUNAT venta) + BCRP respaldo
# ============================================================

_TC_CACHE = {}
# TCs reales obtenidos de la API en esta corrida (se guardan en la pestaña TC del Sheet)
_TC_NUEVOS = {}
# Fechas más antiguas que esto se toman de la pestaña TC (ya no cambian);
# las recientes se vuelven a consultar a la API.
TC_MESES_MARGEN = 3
TC_SHEET_NAME = "TC"


def _fetch_tc_eapi(fecha_str):
    """TC venta via eApi Perú (SBS). Retorna float o None.
    Respuesta: {"fecha":"...","sunat":3.417,"compra":3.413,"venta":3.421}
    """
    try:
        url = f"https://free.e-api.net.pe/tipo-cambio/{fecha_str}.json"
        r = requests.get(url, timeout=10)
        data = r.json()
        if data.get("venta"):
            return float(data["venta"])
    except Exception:
        pass
    return None


def _fetch_tc_bcrp(fecha_str):
    """TC via BCRP como respaldo. Retorna float o None."""
    try:
        url = f"https://estadisticas.bcrp.gob.pe/estadisticas/series/api/PD04637PD/json/{fecha_str}/{fecha_str}/ing"
        r = requests.get(url, timeout=10)
        if not r.text.strip():
            return None
        data = json.loads(r.content.decode('utf-8-sig'))
        periodos = data.get("periods", [])
        if periodos and periodos[0].get("values"):
            return float(periodos[0]["values"][0])
    except Exception:
        pass
    return None


def get_tipo_cambio(fecha=None):
    """
    TC USD/PEN venta (SBS = SUNAT). Fuente: eApi Perú → BCRP → S/ 3.75.
    Cache por fecha, retrocede hasta 8 días por feriados/fines de semana.
    """
    TC_RESPALDO = 3.75

    import pandas as _pd
    if fecha is None or (hasattr(_pd, 'isnull') and _pd.isnull(fecha)):
        fecha_dt = datetime.now()
    elif isinstance(fecha, str):
        try:
            fecha_dt = datetime.strptime(fecha[:10], "%Y-%m-%d")
        except:
            fecha_dt = datetime.now()
    elif hasattr(fecha, 'strftime'):
        try:
            fecha_dt = fecha.to_pydatetime() if hasattr(fecha, 'to_pydatetime') else fecha
        except:
            fecha_dt = datetime.now()
    else:
        fecha_dt = datetime.now()

    fecha_str = fecha_dt.strftime("%Y-%m-%d")

    if fecha_str in _TC_CACHE:
        return _TC_CACHE[fecha_str]

    for dias_atras in range(0, 8):
        f = (fecha_dt - timedelta(days=dias_atras)).strftime("%Y-%m-%d")
        if f in _TC_CACHE:
            _TC_CACHE[fecha_str] = _TC_CACHE[f]
            return _TC_CACHE[f]
        tc_raw = _fetch_tc_eapi(f) or _fetch_tc_bcrp(f)
        if tc_raw:
            tc = round(tc_raw, 2)
            print(f"   -> [TC] {fecha_str}: S/ {tc} (SBS/SUNAT, {'mismo día' if dias_atras == 0 else f'{dias_atras}d antes'})")
            _TC_CACHE[fecha_str] = tc
            _TC_CACHE[f] = tc
            _TC_NUEVOS[fecha_str] = tc
            _TC_NUEVOS[f] = tc
            return tc

    print(f"   -> [TC] Sin datos para {fecha_str}, usando respaldo: S/ {TC_RESPALDO}")
    _TC_CACHE[fecha_str] = TC_RESPALDO
    return TC_RESPALDO


def convertir_precios_a_soles(df, col_precio, col_moneda, tc=None, col_fecha=None):
    df = df.copy()
    convertidos = 0
    precios_soles = []
    for idx, row in df.iterrows():
        try: precio = float(str(row[col_precio]).replace(",", "")) if row[col_precio] else 0
        except: precio = 0
        moneda = str(row[col_moneda]).upper().strip()
        es_usd = "DOLAR" in moneda or "USD" in moneda
        if es_usd:
            if col_fecha and col_fecha in df.columns:
                tc_usar = get_tipo_cambio(row[col_fecha])
            elif tc is not None: tc_usar = tc
            else: tc_usar = get_tipo_cambio()
            precios_soles.append(round(precio * tc_usar, 2))
            convertidos += 1
        else:
            precios_soles.append(round(precio, 2))
    df["PrecioVentaSoles"] = precios_soles
    print(f"   -> [TC] {len(df)-convertidos} en soles + {convertidos} en dólares convertidos")
    return df


def filtrar_cols(df, cols):
    """Devuelve df con solo las columnas de la whitelist que existen."""
    keep = [c for c in cols if c in df.columns]
    missing = [c for c in cols if c not in df.columns]
    if missing:
        print(f"   -> [INFO] Columnas no encontradas: {missing}")
    return df[keep]


def business_minutes(start, end):
    """Minutos hábiles entre start y end (Lun-Sáb, 10:00-19:30)."""
    try:
        if pd.isnull(start) or pd.isnull(end) or end <= start:
            return None
        BIZ_DAYS = {0, 1, 2, 3, 4, 5}  # Lun=0 … Sáb=5
        total = 0.0
        cur = start
        while cur < end:
            if cur.weekday() not in BIZ_DAYS:
                cur = (cur + timedelta(days=1)).replace(hour=10, minute=0, second=0, microsecond=0)
                continue
            day_s = cur.replace(hour=10, minute=0,  second=0, microsecond=0)
            day_e = cur.replace(hour=19, minute=30, second=0, microsecond=0)
            if cur < day_s: cur = day_s
            if cur >= end: break   # respuesta antes de apertura → tiempo hábil = 0
            if cur >= day_e:
                cur = (cur + timedelta(days=1)).replace(hour=10, minute=0, second=0, microsecond=0)
                continue
            total += (min(end, day_e) - cur).total_seconds() / 60
            cur = (cur + timedelta(days=1)).replace(hour=10, minute=0, second=0, microsecond=0)
        return round(total)
    except Exception:
        return None


def corregir_moneda_con_stock(df_ventas, df_stock):
    if df_stock is None or len(df_stock) == 0: return df_ventas
    df_stock = df_stock.copy()
    df_stock.columns = df_stock.columns.str.strip()
    col_proy_s   = next((c for c in df_stock.columns if c.strip() == 'Proyecto'), None)
    col_nro_s    = next((c for c in df_stock.columns if c.strip() == 'NroInmuebleActual'), None) \
                or next((c for c in df_stock.columns if 'NroInmueble' in c), None)
    col_moneda_s = next((c for c in df_stock.columns if c.strip() == 'Moneda'), None)
    if not col_proy_s or not col_nro_s or not col_moneda_s: return df_ventas
    def norm_nro(v):
        s = str(v).strip()
        if s.endswith('.0'): s = s[:-2]
        return s.upper()
    lookup = {}
    for _, row in df_stock.iterrows():
        proy = str(row[col_proy_s]).strip().upper()
        nro  = norm_nro(row[col_nro_s])
        mon  = str(row[col_moneda_s]).strip().upper()
        if proy and nro and nro not in ('', 'NAN', 'NONE'):
            lookup[(proy, nro)] = mon
    print(f"   -> [MONEDA] Lookup stock construido: {len(lookup)} unidades")
    col_proy_v   = 'Proyecto'    if 'Proyecto'    in df_ventas.columns else None
    col_nro_v    = 'NroInmueble' if 'NroInmueble' in df_ventas.columns else None
    col_moneda_v = 'TipoMoneda'  if 'TipoMoneda'  in df_ventas.columns else None
    if not col_proy_v or not col_nro_v or not col_moneda_v: return df_ventas
    df_ventas = df_ventas.copy()
    corregidos = 0
    for idx, row in df_ventas.iterrows():
        moneda_v = str(row[col_moneda_v]).upper().strip()
        if 'DOLAR' not in moneda_v and 'USD' not in moneda_v: continue
        proy_v = str(row[col_proy_v]).strip().upper()
        nro_v  = norm_nro(row[col_nro_v])
        moneda_stock = lookup.get((proy_v, nro_v))
        if moneda_stock and 'DOLAR' not in moneda_stock and 'USD' not in moneda_stock:
            df_ventas.at[idx, col_moneda_v] = moneda_stock
            corregidos += 1
    print(f"   -> [MONEDA] Total corregidos: {corregidos} registros")
    return df_ventas


def corregir_moneda_sunny(df, col_precio='PrecioVenta', col_moneda='TipoMoneda', col_proyecto='Proyecto', col_tipo='TipoInmueble'):
    """Evolta a veces etiqueta como SOLES departamentos de SUNNY que en realidad
    están cotizados en dólares. Se corrige solo para Departamento: otros tipos
    (estacionamiento, depósito, etc.) siempre tienen precios bajos y quedarían
    mal marcados como DOLAR si se aplicara el mismo umbral."""
    UMBRAL = 600_000
    cols_ok = all(c in df.columns for c in [col_precio, col_moneda, col_proyecto, col_tipo])
    if not cols_ok:
        faltantes = [c for c in [col_precio, col_moneda, col_proyecto, col_tipo] if c not in df.columns]
        print(f"   -> [MONEDA] Sunny: omitido, faltan columnas {faltantes}")
        return df
    df = df.copy()
    corregidos = 0
    for idx, row in df.iterrows():
        if 'SUNNY' not in str(row[col_proyecto]).upper(): continue
        if 'DEPARTAMENTO' not in str(row[col_tipo]).upper(): continue
        moneda = str(row[col_moneda]).upper().strip()
        if 'DOLAR' in moneda or 'USD' in moneda: continue
        try: precio = float(str(row[col_precio]).replace(',', '')) if row[col_precio] else 0
        except: precio = 0
        if 0 < precio < UMBRAL:
            df.at[idx, col_moneda] = 'DOLAR'
            corregidos += 1
    print(f"   -> [MONEDA] Sunny: {corregidos} registros corregidos a DOLAR")
    return df


# ============================================================
# CONFIGURACIÓN
# ============================================================

USER_CRED  = os.environ.get("EVOLTA_USER", "calopez")
PASS_CRED  = os.environ.get("EVOLTA_PASS", "")
EMAIL_FROM = "sistema.padova@gmail.com"
EMAIL_TO   = "yleon@padovasac.com, carrunategui@constructorapadova.pe"
EMAIL_PASS = os.environ.get("EMAIL_PASS", "")

# URLs Evolta
URL_LOGIN              = "https://v4.evolta.pe/Login/Acceso/Index"
URL_REPORTE_STOCK      = "https://v4.evolta.pe/Reportes/RepCargaStock/IndexNuevoRepStock"
URL_REPORTE_VENTAS     = "https://v4.evolta.pe/Reportes/RepVenta/Index"
URL_REPORTE_PROSPECTOS       = "https://v4.evolta.pe/Reportes/RepHiloProspectos/IndexProspecto"
URL_REPORTE_VISITAS          = "https://v4.evolta.pe/Reportes/RepVisita/IndexVisita"
URL_REPORTE_INGRESO_DEPOSITO = "https://v4.evolta.pe/Reportes/RepIngresoxDeposito/Index"
URL_REPORTE_FLUJO_CAJA       = "https://v4.evolta.pe/Reportes/RepFlujoCaga/Index"
URL_REPORTE_ESCRITURA        = "https://v4.evolta.pe/Reportes/RepCobranzaMatriz/ReporteMatriz"

TARGET_PROJECTS = [
    'SUNNY', 'LITORAL 900', 'HELIO - SANTA BEATRIZ',
    'LOMAS DE CARABAYLLO', 'DOMINGO ORUE'
]

IS_CLOUD = os.name != 'nt'

# Directorios
if IS_CLOUD:
    DOWNLOAD_DIR                    = "/tmp/evolta_stock"
    DOWNLOAD_DIR_VENTAS             = "/tmp/evolta_ventas"
    DOWNLOAD_DIR_PROSPECTOS         = "/tmp/evolta_prospectos"
    DOWNLOAD_DIR_VISITAS            = "/tmp/evolta_visitas"
    DOWNLOAD_DIR_INGRESO_DEPOSITO   = "/tmp/evolta_ingreso_deposito"
    DOWNLOAD_DIR_FLUJO_CAJA         = "/tmp/evolta_flujo_caja"
    DOWNLOAD_DIR_ESCRITURA          = "/tmp/evolta_escritura"
else:
    DOWNLOAD_DIR                    = r"C:\Users\MKT\Documents\EVOLTA\descargas_stock"
    DOWNLOAD_DIR_VENTAS             = r"C:\Users\MKT\Documents\EVOLTA\descargas_ventas"
    DOWNLOAD_DIR_PROSPECTOS         = r"C:\Users\MKT\Documents\EVOLTA\descargas_prospectos"
    DOWNLOAD_DIR_VISITAS            = r"C:\Users\MKT\Documents\EVOLTA\descargas_visitas"
    DOWNLOAD_DIR_INGRESO_DEPOSITO   = r"C:\Users\MKT\Documents\EVOLTA\descargas_ingreso_deposito"
    DOWNLOAD_DIR_FLUJO_CAJA         = r"C:\Users\MKT\Documents\EVOLTA\descargas_flujo_caja"
    DOWNLOAD_DIR_ESCRITURA          = r"C:\Users\MKT\Documents\EVOLTA\descargas_escritura"

ONEDRIVE_OUTPUT_DIR = None if IS_CLOUD else r"C:\Users\MKT\OneDrive - PADOVA SAC\PADOVA - MKT - MIRANO INMOBILIARIA - VENTAS\Dashboards"
ONEDRIVE_FILE_NAME  = "ReporteEvolta.xlsx"

# ── NUEVO Sheet ID (dashboard multi-rol) ──
GSHEETS_SPREADSHEET_ID = "1JIEEGPxJvCHvmGvVE6Zp9wBPUVXEF-iXy8FNaWr1PPI"

for dir_path in [DOWNLOAD_DIR, DOWNLOAD_DIR_VENTAS, DOWNLOAD_DIR_PROSPECTOS, DOWNLOAD_DIR_VISITAS, DOWNLOAD_DIR_INGRESO_DEPOSITO, DOWNLOAD_DIR_FLUJO_CAJA, DOWNLOAD_DIR_ESCRITURA]:
    os.makedirs(dir_path, exist_ok=True)

# Los años llegan solos hasta el año en curso: en enero empieza a bajar el nuevo sin tocar nada.
AÑO_ACTUAL             = datetime.now().year
AÑOS_VENTAS            = list(range(2023, AÑO_ACTUAL + 1))
AÑOS_PROSP_VISITAS     = list(range(2026, AÑO_ACTUAL + 1))
AÑO_INICIO_FLUJO_CAJA  = 2025
MES_INICIO_FLUJO_CAJA  = "Enero"
AÑO_FIN_FLUJO_CAJA     = 2027
MES_FIN_FLUJO_CAJA     = "Diciembre"
AÑOS_ESCRITURA         = list(range(2023, AÑO_ACTUAL + 1))  # el reporte también tiene tope de 1 año por descarga (desde 2023, igual que Ventas)

# ── Columnas a conservar por pestaña (reduce celdas en Sheets) ──
COLS_VENTAS = [
    'CorrelativoOC','FechaVenta','FechaEntrega_Minuta','FechaDevolucion',
    'Fecha_Registro_Sistema','FechaProspecto',
    'Estado','EstadoOC','NombresTitular','NroDocumentoTitular','TelefonoCelular',
    'Genero','RangoEdad','Distrito_Procedencia','Direccion',
    'ComoSeEntero','FormaContacto','NivelInteres','PerfilCrediticio','MotivoCompra',
    'TipoFinanciamiento','EntidadFinanciamiento',
    'Vendedor','Puesto','Proyecto','Etapa',
    'T/M','TipoInmueble','Modelo','NroInmueble','NroPiso',
    'PrecioBase','PrecioLista','DescuentoLista','PrecioVenta','TipoMoneda','PrecioVentaSoles',
    'MontoCuotaInicial','MontoPagadoCI','Estado_CI',
    'MontoFinanciamiento','MontoDesembolsado','PorcetanjePagado_SF','EstadoSF',
    'MontoSeparacion','MontoBono','MontoPagadoBono','EstadoBono',
    'AÑO',
]

COLS_STOCK = [
    'Proyecto','Etapa','Edificio','TipoInmueble','Modelo','NroInmuebleActual','NroPiso','Vista',
    'Estado','Moneda','PrecioVenta','PrecioLista','PrecioVentaSoles',
    'AreaTechada','AreaLibre','NroDormitorios','FechaSepDefinitiva','FechaProspecto','PrecioM2',
    'NroDocumento','Nombres','Correo','TelefonoCelular','Celular','Distrito','NivelInteres','ComoSeEntero','FormaContacto',
    'Vendedor',
    'FechaDevolucion','MotivoDevolucion','TipoFinanciamiento',
]

COLS_PROSPECTOS = [
    'Proyecto','Etapa','TipoInmueble','Nombres','ApellidoPaterno',
    'NroDocumento','CorreoElectronico','TelefonoCelular','Celular','ComoSeEntero','FormaContacto','NivelInteres',
    'FechaRegistro','Fecha_PrimeraAccion','Cant_Acciones',
    'Estado','SubEstado','Estado_Tarea','Titulo_TareaNueva','Fecha_UltimaAccion','Fecha_TareaNueva',
    'Responsable','Responsable_Anterior','Motivo_Cerrado_Actual',
    'TiempoRespuesta_min','LeadUnicoxMesProyecto',
    'FechaCitado','Descrip_UltimaAccion','EstadoSentinel',
    'utm_campaign','utm_medium','utm_content',
]

COLS_VISITAS = [
    'Proyecto','Etapa','TipoInmueble','NombresTitular','NroDocTitular',
    'CorreoElectronico','TelefonoCelular','Celular','Distrito_Procedencia','ComoSeEntero','FormaContacto','Vendedor',
    'FechaVisita','Fecha_CitaProspecto','Fecha_RegistroProspecto','Descrip_UltimaAccion','VisitaUnicaxMesProyecto',
]


def _load_gsheets_credentials():
    import base64, json, tempfile
    b64 = os.environ.get("GSHEETS_CREDENTIALS_B64", "")
    if b64:
        creds_dict = json.loads(base64.b64decode(b64).decode("utf-8"))
        tmp = tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False)
        json.dump(creds_dict, tmp)
        tmp.flush()
        return tmp.name
    local_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "evoltareportes-00ffe1b337be.json")
    if os.path.exists(local_path): return local_path
    raise FileNotFoundError("No se encontraron credenciales de Google.")

GSHEETS_CREDENTIALS_FILE = _load_gsheets_credentials()

# ============================================================
# COLUMNAS MAESTRAS
# ============================================================

COLUMNAS_BASE = [
    'CorrelativoOC','FechaVenta','FechaPreminuta','FechaEntrega_Minuta',
    'Fecha_Registro_Sistema','Fecha_Primera_Visita','FechaProspecto','FechaDevolucion',
    'Estado','EstadoOC','TipoDocumentoTitular','NroDocumentoTitular','NombresTitular',
    'CorreoElectronico','CorreoElectronico2','TelefonoCasa','TelefonoCelular',
    'TelefonoCelular2','Genero','Estado_Civil','Provincia_Procedencia',
    'Distrito_Procedencia','Direccion','RangoEdad','NivelInteres','ComoSeEntero',
    'FormaContacto','PerfilCrediticio','Institucion','NivelIngresos','MotivoCompra',
    'Promocion','ContenidoPromocion','ValorTotalCombo','ReferidoPor'
]

def generar_columnas_inmueble(n):
    return [f'T/M_{n}',f'TipoInmueble_{n}',f'Modelo_{n}',f'NroInmueble_{n}',
            f'NroPiso_{n}',f'Vista_{n}',f'PrecioBase_{n}',f'PrecioLista_{n}',
            f'DescuentoLista_{n}',f'TotalLista_{n}',f'PrioridadOC_{n}',f'Orden_{n}']

COLUMNAS_INMUEBLES = []
for i in range(1, 9):
    COLUMNAS_INMUEBLES.extend(generar_columnas_inmueble(i))

COLUMNAS_FINALES = [
    'CargaFamiliar','Proyecto','Etapa','SubTotal','MontoDescuento','PrecioVenta',
    'MontoSeparacion','BonoVerde','TipodeBono','MontoBono','MontoPagadoBono',
    'PorcentajePagado','EstadoBono','MontoCuotaInicial','MontoPagadoCI',
    'PorcetanjePagadoCI','Estado_CI','MontoFinanciamiento','MontoDesembolsado',
    'PorcetanjePagado_SF','EstadoSF','TipoMoneda','TipoCambio','TipoFinanciamiento',
    'EntidadFinanciamiento','Vendedor','utm_medium','utm_source','utm_campaign',
    'utm_term','utm_content','Es_Cotizador_Evolta','Es_Formulario_Evolta',
    'Es_Cotizador_y_Formulario_Evolta','Ult_Comentario','MigracionMasiva',
    'TotalCuotaInicial','TotalCuotaFinanciar','Areaterreno','TasaInteres',
    'CallCenter','TipoProceso','Puesto','IdProforma','AÑO'
]

COLUMNAS_MAESTRAS = COLUMNAS_BASE + COLUMNAS_INMUEBLES + COLUMNAS_FINALES


# ============================================================
# SELENIUM — utilidades
# ============================================================

def get_driver(download_dir):
    os.makedirs(download_dir, exist_ok=True)
    options = webdriver.ChromeOptions()
    options.add_argument("--headless=new")
    options.add_argument("--window-size=1920,1080")
    options.add_argument("--disable-gpu")
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--disable-software-rasterizer")
    options.add_argument("--disable-features=VizDisplayCompositor")
    options.add_argument("--disable-extensions")
    options.add_argument("--disable-popup-blocking")
    options.add_argument("--ignore-certificate-errors")
    options.add_argument("--log-level=3")
    prefs = {
        "download.default_directory": download_dir,
        "download.prompt_for_download": False,
        "download.directory_upgrade": True,
        "safebrowsing.enabled": True,
        "profile.default_content_setting_values.automatic_downloads": 1
    }
    options.add_experimental_option("prefs", prefs)
    # ChromeDriverManager().install() en ambos entornos (antes solo en Windows):
    # el runner de GitHub Actions trae un chromedriver viejo preinstalado en el
    # PATH del sistema, y dejar que Selenium lo detecte solo (sin especificar
    # service) puede terminar usando ese binario desactualizado en vez de bajar
    # el que coincide con la versión de Chrome recién instalada — eso rompía el
    # ETL con "SessionNotCreatedException: ChromeDriver only supports Chrome
    # version X" cada vez que el runner actualizaba Chrome a una versión nueva.
    service = Service(ChromeDriverManager().install())
    return webdriver.Chrome(service=service, options=options)


def clean_environment(directory, extension="*.xlsx"):
    files = glob.glob(os.path.join(directory, extension))
    for f in files:
        try: os.remove(f)
        except: pass


def dismiss_popup(driver):
    try:
        driver.find_element(By.TAG_NAME, 'body').send_keys(Keys.ESCAPE)
        time.sleep(1)
        driver.execute_script("document.body.click();")
        time.sleep(1)
    except Exception: pass


def robust_login(driver, wait):
    print(">> [LOGIN] Iniciando sesión...")
    driver.get(URL_LOGIN)
    wait.until(EC.presence_of_element_located((By.TAG_NAME, "input")))
    try: user_field = driver.find_element(By.ID, "UserName")
    except:
        try: user_field = driver.find_element(By.NAME, "Usuario")
        except: user_field = driver.find_element(By.XPATH, "//input[@type='text']")
    user_field.clear()
    user_field.send_keys(USER_CRED)
    driver.find_element(By.XPATH, "//input[@type='password']").send_keys(PASS_CRED)
    try: driver.find_element(By.XPATH, "//button[@type='submit'] | //input[@type='submit']").click()
    except: pass
    try: wait.until(EC.url_changes(URL_LOGIN))
    except: pass
    time.sleep(2)
    dismiss_popup(driver)
    print("   -> [OK] Login exitoso")


def esperar_descarga_nueva(download_dir, existing, timeout=120):
    """Espera a que aparezca un archivo NUEVO en el directorio."""
    elapsed = 0
    while elapsed < timeout:
        current = set(glob.glob(os.path.join(download_dir, "*.*")))
        new = [f for f in current - existing
               if not f.endswith('.crdownload') and not f.endswith('.tmp')
               and os.path.getsize(f) > 0]
        if new:
            return new[0]
        if elapsed > 0 and elapsed % 30 == 0:
            print(f"   -> Esperando descarga... ({elapsed}s)")
        time.sleep(1)
        elapsed += 1
    return None


# ============================================================
# EXTRACCIÓN — STOCK
# ============================================================

def execute_stock_extraction(driver):
    print(f"\n>> [STOCK] Navegando a: {URL_REPORTE_STOCK}")
    driver.get(URL_REPORTE_STOCK)
    wait = WebDriverWait(driver, 30)
    time.sleep(3)
    dismiss_popup(driver)
    try:
        try: select_element = wait.until(EC.presence_of_element_located((By.ID, "ProyectoId")))
        except: select_element = driver.find_element(By.TAG_NAME, "select")
        select = Select(select_element)
        try: select.select_by_visible_text("Todos")
        except:
            try: select.select_by_visible_text("TODOS")
            except: select.select_by_index(0)
        time.sleep(1)
    except Exception as e:
        print(f"   !! Warning selector: {e}")

    existing = set(glob.glob(os.path.join(DOWNLOAD_DIR, "*.*")))
    export_btn = wait.until(EC.element_to_be_clickable((By.ID, "btnExportar")))
    driver.execute_script("arguments[0].click();", export_btn)

    archivo = esperar_descarga_nueva(DOWNLOAD_DIR, existing, timeout=480)
    if not archivo: raise Exception("Timeout esperando descarga de Stock")
    print(f"   -> [OK] {os.path.basename(archivo)}")
    return archivo


# ============================================================
# EXTRACCIÓN — VENTAS (por año)
# ============================================================

def execute_ventas_extraction_year(driver, wait, año):
    print(f"\n>> [VENTAS {año}] Procesando...")
    driver.get(URL_REPORTE_VENTAS)
    time.sleep(4)
    dismiss_popup(driver)

    fecha_inicio = f"01/01/{año}"
    fecha_fin = f"31/12/{año}" if año < datetime.now().year else datetime.now().strftime("%d/%m/%Y")

    try:
        proyecto_select = wait.until(EC.presence_of_element_located((By.CSS_SELECTOR, "select")))
        Select(proyecto_select).select_by_index(0)
        time.sleep(0.5)
    except Exception: pass

    driver.execute_script(f"""
        var inputs = document.querySelectorAll('input');
        var df = [];
        for(var i=0;i<inputs.length;i++){{
            var v=inputs[i].value||'';
            if(v.match(/\\d{{2}}\\/\\d{{2}}\\/\\d{{4}}/)) df.push(inputs[i]);
        }}
        if(df.length>=2){{
            df[0].value='{fecha_inicio}'; df[0].dispatchEvent(new Event('change',{{bubbles:true}}));
            df[1].value='{fecha_fin}';    df[1].dispatchEvent(new Event('change',{{bubbles:true}}));
        }}
    """)
    time.sleep(1)

    for xpath in ["//input[@type='radio'][@value='Csv']","//label[contains(text(),'Csv')]","//*[text()='Csv']"]:
        try:
            el = driver.find_element(By.XPATH, xpath)
            driver.execute_script("arguments[0].click();", el)
            break
        except Exception: pass
    time.sleep(1)

    existing = set(glob.glob(os.path.join(DOWNLOAD_DIR, "*.*")))

    for xpath in ["//button[contains(text(),'Exportar')]","//button[@id='btnExportar']","//button[@type='submit']"]:
        try:
            btn = wait.until(EC.element_to_be_clickable((By.XPATH, xpath)))
            driver.execute_script("arguments[0].click();", btn)
            break
        except Exception: pass

    time.sleep(5)
    archivo = esperar_descarga_nueva(DOWNLOAD_DIR, existing, timeout=480)
    if not archivo:
        print(f"   !! Warning: no se descargó para {año}")
        return None

    ext  = os.path.splitext(archivo)[1].lower()
    dest = os.path.join(DOWNLOAD_DIR_VENTAS, f"ReporteVenta{año}{ext}")
    os.makedirs(DOWNLOAD_DIR_VENTAS, exist_ok=True)
    if os.path.exists(dest): os.remove(dest)
    shutil.move(archivo, dest)
    print(f"   -> [OK] ReporteVenta{año}{ext}")
    return dest


def execute_ventas_extraction(driver):
    print("\n" + "="*60)
    print(">> [VENTAS] Iniciando descarga por año")
    print("="*60)
    wait = WebDriverWait(driver, 30)
    archivos = {}
    for año in AÑOS_VENTAS:
        try:
            archivos[str(año)] = execute_ventas_extraction_year(driver, wait, año)
            time.sleep(2)
        except Exception as e:
            print(f"   !! Error año {año}: {e}")
    return archivos


# ============================================================
# EXTRACCIÓN — PROSPECTOS (NUEVO)
# ============================================================

def _set_fechas_js(driver, fecha_ini, fecha_fin):
    """Sobreescribe los inputs de fecha dd/mm/yyyy en la página actual."""
    driver.execute_script(f"""
        (function(){{
            var fi='{fecha_ini}', ff='{fecha_fin}';
            var candidates=Array.from(document.querySelectorAll('input')).filter(function(i){{
                return i.value && i.value.match(/\\d{{2}}\\/\\d{{2}}\\/\\d{{4}}/);
            }});
            if(candidates.length<2){{
                candidates=Array.from(document.querySelectorAll('input')).filter(function(i){{
                    var n=(i.name+i.id+(i.placeholder||'')).toLowerCase();
                    return n.includes('fecha')||n.includes('date');
                }});
            }}
            if(candidates.length>=2){{
                candidates[0].value=fi;
                candidates[0].dispatchEvent(new Event('change',{{bubbles:true}}));
                candidates[0].dispatchEvent(new Event('input',{{bubbles:true}}));
                candidates[candidates.length-1].value=ff;
                candidates[candidates.length-1].dispatchEvent(new Event('change',{{bubbles:true}}));
                candidates[candidates.length-1].dispatchEvent(new Event('input',{{bubbles:true}}));
            }}
        }})();
    """)
    time.sleep(1)


def execute_prospectos_extraction_year(driver, wait, año):
    print(f"\n>> [PROSPECTOS {año}] Procesando...")
    driver.get(URL_REPORTE_PROSPECTOS)
    time.sleep(4)
    dismiss_popup(driver)

    try:
        sels = driver.find_elements(By.TAG_NAME, "select")
        if sels: Select(sels[0]).select_by_index(0)
        time.sleep(0.5)
    except Exception: pass

    fecha_ini = f"01/01/{año}"
    fecha_fin = f"31/12/{año}" if año < datetime.now().year else datetime.now().strftime("%d/%m/%Y")
    _set_fechas_js(driver, fecha_ini, fecha_fin)

    existing = set(glob.glob(os.path.join(DOWNLOAD_DIR, "*.*")))

    for selector in [(By.ID,"btnExportar"),(By.XPATH,"//button[contains(text(),'Exportar')]"),(By.XPATH,"//button[@type='submit']")]:
        try:
            btn = wait.until(EC.element_to_be_clickable(selector))
            driver.execute_script("arguments[0].click();", btn)
            print("   -> Click en Exportar")
            break
        except Exception: pass

    time.sleep(5)
    archivo = esperar_descarga_nueva(DOWNLOAD_DIR, existing, timeout=240)
    if not archivo:
        print(f"   !! Warning: no se descargó prospectos {año}")
        return None

    ext  = os.path.splitext(archivo)[1].lower()
    os.makedirs(DOWNLOAD_DIR_PROSPECTOS, exist_ok=True)
    dest = os.path.join(DOWNLOAD_DIR_PROSPECTOS, f"ReporteProspectos{año}{ext}")
    if os.path.exists(dest): os.remove(dest)
    shutil.move(archivo, dest)
    print(f"   -> [OK] {os.path.basename(dest)}")
    return dest


def execute_prospectos_extraction(driver, wait):
    print("\n" + "="*60)
    print(">> [PROSPECTOS] Iniciando descarga por año")
    print("="*60)
    for f in glob.glob(os.path.join(DOWNLOAD_DIR_PROSPECTOS, "*.*")):
        try: os.remove(f)
        except: pass
    archivos = {}
    for año in AÑOS_PROSP_VISITAS:
        try:
            archivos[str(año)] = execute_prospectos_extraction_year(driver, wait, año)
            time.sleep(2)
        except Exception as e:
            print(f"   !! Error prospectos {año}: {e}")
    return archivos


# ============================================================
# EXTRACCIÓN — VISITAS
# ============================================================

def execute_visitas_extraction_year(driver, wait, año):
    print(f"\n>> [VISITAS {año}] Procesando...")
    driver.get(URL_REPORTE_VISITAS)
    time.sleep(4)
    dismiss_popup(driver)

    try:
        sels = driver.find_elements(By.TAG_NAME, "select")
        if sels: Select(sels[0]).select_by_index(0)
        time.sleep(0.5)
    except Exception: pass

    # Visitas tiene Excel por defecto — cambiar a CSV
    for xpath in ["//input[@type='radio'][@value='Csv']", "//label[contains(text(),'Csv')]", "//*[text()='Csv']"]:
        try:
            el = driver.find_element(By.XPATH, xpath)
            driver.execute_script("arguments[0].click();", el)
            break
        except Exception: pass
    time.sleep(0.5)

    fecha_ini = f"01/01/{año}"
    fecha_fin = f"31/12/{año}" if año < datetime.now().year else datetime.now().strftime("%d/%m/%Y")
    _set_fechas_js(driver, fecha_ini, fecha_fin)

    existing = set(glob.glob(os.path.join(DOWNLOAD_DIR, "*.*")))

    for selector in [(By.ID,"btnExportar"),(By.XPATH,"//button[contains(text(),'Exportar')]"),(By.XPATH,"//button[@type='submit']")]:
        try:
            btn = wait.until(EC.element_to_be_clickable(selector))
            driver.execute_script("arguments[0].click();", btn)
            print("   -> Click en Exportar")
            break
        except Exception: pass

    time.sleep(5)
    archivo = esperar_descarga_nueva(DOWNLOAD_DIR, existing, timeout=240)
    if not archivo:
        print(f"   !! Warning: no se descargó visitas {año}")
        return None

    ext  = os.path.splitext(archivo)[1].lower()
    os.makedirs(DOWNLOAD_DIR_VISITAS, exist_ok=True)
    dest = os.path.join(DOWNLOAD_DIR_VISITAS, f"ReporteVisitas{año}{ext}")
    if os.path.exists(dest): os.remove(dest)
    shutil.move(archivo, dest)
    print(f"   -> [OK] {os.path.basename(dest)}")
    return dest


def execute_visitas_extraction(driver, wait):
    print("\n" + "="*60)
    print(">> [VISITAS] Iniciando descarga por año")
    print("="*60)
    for f in glob.glob(os.path.join(DOWNLOAD_DIR_VISITAS, "*.*")):
        try: os.remove(f)
        except: pass
    archivos = {}
    for año in AÑOS_PROSP_VISITAS:
        try:
            archivos[str(año)] = execute_visitas_extraction_year(driver, wait, año)
            time.sleep(2)
        except Exception as e:
            print(f"   !! Error visitas {año}: {e}")
    return archivos


# ============================================================
# EXTRACCIÓN — INGRESO x DEPÓSITO (ADM. VENTAS)
# ============================================================

def execute_ingreso_deposito_year(driver, wait, año):
    print(f"\n>> [INGRESO_DEPOSITO {año}] Procesando...")
    driver.get(URL_REPORTE_INGRESO_DEPOSITO)
    time.sleep(4)
    dismiss_popup(driver)

    # Seleccionar "VENTA" en Etapa Comercial
    try:
        selects = driver.find_elements(By.TAG_NAME, "select")
        for sel in selects:
            try:
                opts = [o.text.strip().upper() for o in sel.find_elements(By.TAG_NAME, "option")]
                if "VENTA" in opts:
                    Select(sel).select_by_visible_text("VENTA")
                    print("   -> Etapa Comercial: VENTA seleccionado")
                    time.sleep(0.5)
                    break
            except Exception:
                pass
    except Exception as e:
        print(f"   !! Warning al seleccionar Etapa Comercial: {e}")

    # Fechas
    fecha_inicio = f"01/01/{año}"
    fecha_fin = f"31/12/{año}" if año < datetime.now().year else datetime.now().strftime("%d/%m/%Y")
    driver.execute_script(f"""
        var inputs = document.querySelectorAll('input');
        var df = [];
        for(var i=0;i<inputs.length;i++){{
            var v=inputs[i].value||'';
            if(v.match(/\\d{{2}}\\/\\d{{2}}\\/\\d{{4}}/)) df.push(inputs[i]);
        }}
        if(df.length>=2){{
            df[0].value='{fecha_inicio}'; df[0].dispatchEvent(new Event('change',{{bubbles:true}}));
            df[1].value='{fecha_fin}';    df[1].dispatchEvent(new Event('change',{{bubbles:true}}));
        }}
    """)
    time.sleep(1)

    existing = set(glob.glob(os.path.join(DOWNLOAD_DIR, "*.*")))

    for xpath in ["//button[contains(text(),'Exportar')]", "//button[@id='btnExportar']", "//button[@type='submit']"]:
        try:
            btn = wait.until(EC.element_to_be_clickable((By.XPATH, xpath)))
            driver.execute_script("arguments[0].click();", btn)
            print("   -> Click en Exportar")
            break
        except Exception:
            pass

    time.sleep(5)
    archivo = esperar_descarga_nueva(DOWNLOAD_DIR, existing, timeout=480)
    if not archivo:
        print(f"   !! Warning: no se descargó ingreso_deposito {año}")
        return None

    ext  = os.path.splitext(archivo)[1].lower()
    os.makedirs(DOWNLOAD_DIR_INGRESO_DEPOSITO, exist_ok=True)
    dest = os.path.join(DOWNLOAD_DIR_INGRESO_DEPOSITO, f"ReporteIngresoDeposito{año}{ext}")
    if os.path.exists(dest): os.remove(dest)
    shutil.move(archivo, dest)
    print(f"   -> [OK] {os.path.basename(dest)}")
    return dest


def execute_ingreso_deposito_extraction(driver, wait):
    print("\n" + "="*60)
    print(">> [INGRESO_DEPOSITO] Iniciando descarga por año")
    print("="*60)
    for f in glob.glob(os.path.join(DOWNLOAD_DIR_INGRESO_DEPOSITO, "*.*")):
        try: os.remove(f)
        except: pass
    archivos = {}
    for año in AÑOS_VENTAS:
        try:
            archivos[str(año)] = execute_ingreso_deposito_year(driver, wait, año)
            time.sleep(2)
        except Exception as e:
            print(f"   !! Error ingreso_deposito {año}: {e}")
    return archivos


# ============================================================
# EXTRACCIÓN — ESCRITURA PÚBLICA (Reporte "Cobranza Matriz")
# ============================================================
# Reporte de Evolta con un "Modelo Reporte" guardado por el usuario
# ("Dashboard Cobranza") que ya trae solo las columnas necesarias
# (Proyecto, NroInmueble, FechaEscrituraPublica, etc.). Igual que Ingreso
# x Depósito, la descarga tiene tope de 1 año, así que se pide por año.
# Proyecto NO viene en "--Todos--" por defecto en este reporte (a diferencia
# de lo que se asumía antes) — al elegir el Modelo Reporte "Dashboard
# Cobranza" el formulario recarga y el selector de Proyecto queda fijo en
# "Helio - Santa Beatriz" (el último usado al guardar ese modelo), así que
# hay que forzar "Todos" explícitamente o el reporte solo trae Helio.

def execute_escritura_year(driver, wait, año):
    print(f"\n>> [ESCRITURA {año}] Procesando...")
    driver.get(URL_REPORTE_ESCRITURA)
    time.sleep(4)
    dismiss_popup(driver)

    # Modelo Reporte: seleccionar el reporte guardado "Dashboard Cobranza"
    try:
        modelo_selects = _selects_por_opciones(driver, ["Dashboard Cobranza"])
        if modelo_selects:
            opt_text = next(
                o.text for o in modelo_selects[0].find_elements(By.TAG_NAME, "option")
                if "dashboard cobranza" in o.text.strip().lower()
            )
            Select(modelo_selects[0]).select_by_visible_text(opt_text)
            print("   -> Modelo Reporte: 'Dashboard Cobranza' seleccionado")
            time.sleep(1.5)  # el formulario puede recargar campos según el modelo elegido
        else:
            print("   !! Warning: no se encontró el dropdown 'Modelo Reporte' con la opción Dashboard Cobranza")
    except Exception as e:
        print(f"   !! Warning Modelo Reporte: {e}")

    # Proyecto: forzar la opción "todos" — el formulario NO lo deja ahí por
    # defecto en este reporte, queda fijo en el último proyecto usado al
    # guardar el Modelo Reporte (Helio - Santa Beatriz), y sin este paso el
    # reporte solo trae ese proyecto. El texto exacto de la opción varía
    # ("-Todos-", "--Todos--", etc.) así que se busca normalizando (sin
    # guiones ni espacios, en minúscula) en vez de asumir un formato fijo.
    def _es_opcion_todos(texto):
        return texto.strip().strip('-').strip().lower() == "todos"
    try:
        try:
            proyecto_select_el = driver.find_element(By.ID, "ProyectoId")
        except Exception:
            proyecto_select_el = None
        if not proyecto_select_el:
            for sel in driver.find_elements(By.TAG_NAME, "select"):
                opts = [o.text for o in sel.find_elements(By.TAG_NAME, "option")]
                if any(_es_opcion_todos(o) for o in opts):
                    proyecto_select_el = sel
                    break
        if proyecto_select_el:
            proyecto_select = Select(proyecto_select_el)
            opt_todos = next(
                (o.text for o in proyecto_select_el.find_elements(By.TAG_NAME, "option") if _es_opcion_todos(o.text)),
                None
            )
            if opt_todos:
                proyecto_select.select_by_visible_text(opt_todos)
                print(f"   -> Proyecto: '{opt_todos}' seleccionado")
            else:
                proyecto_select.select_by_index(0)
                print("   !! Warning: no se encontró la opción 'todos' por texto, se usó índice 0")
            time.sleep(1)
        else:
            print("   !! Warning: no se encontró el selector de Proyecto")
    except Exception as e:
        print(f"   !! Warning Proyecto: {e}")

    # Tipo Operación: obligatorio, seleccionar "Ventas"
    try:
        tipo_selects = _selects_por_opciones(driver, ["Ventas"])
        if tipo_selects:
            Select(tipo_selects[0]).select_by_visible_text("Ventas")
            print("   -> Tipo Operación: 'Ventas' seleccionado")
            time.sleep(0.5)
        else:
            print("   !! Warning: no se encontró el dropdown 'Tipo Operación' con la opción Ventas")
    except Exception as e:
        print(f"   !! Warning Tipo Operación: {e}")

    # Fechas (mismo patrón que Ingreso x Depósito: tope de 1 año por descarga)
    fecha_inicio = f"01/01/{año}"
    fecha_fin = f"31/12/{año}" if año < datetime.now().year else datetime.now().strftime("%d/%m/%Y")
    driver.execute_script(f"""
        var inputs = document.querySelectorAll('input');
        var df = [];
        for(var i=0;i<inputs.length;i++){{
            var v=inputs[i].value||'';
            if(v.match(/\\d{{2}}\\/\\d{{2}}\\/\\d{{4}}/)) df.push(inputs[i]);
        }}
        if(df.length>=2){{
            df[0].value='{fecha_inicio}'; df[0].dispatchEvent(new Event('change',{{bubbles:true}}));
            df[1].value='{fecha_fin}';    df[1].dispatchEvent(new Event('change',{{bubbles:true}}));
        }}
    """)
    time.sleep(1)

    existing = set(glob.glob(os.path.join(DOWNLOAD_DIR, "*.*")))

    # El botón real de este reporte se llama "Exportar" (confirmado en pantalla);
    # se deja "Excel" como respaldo por si el HTML cambia en otro momento.
    for xpath in ["//button[contains(text(),'Exportar')]", "//button[@id='btnExportar']",
                  "//button[@type='submit']", "//button[contains(text(),'Excel')]",
                  "//a[contains(text(),'Excel')]", "//input[@value='Excel']"]:
        try:
            btn = wait.until(EC.element_to_be_clickable((By.XPATH, xpath)))
            driver.execute_script("arguments[0].click();", btn)
            print(f"   -> Click en botón de exportar ({xpath})")
            break
        except Exception:
            pass

    time.sleep(5)
    archivo = esperar_descarga_nueva(DOWNLOAD_DIR, existing, timeout=480)
    if not archivo:
        print(f"   !! Warning: no se descargó escritura {año}")
        return None

    ext  = os.path.splitext(archivo)[1].lower()
    os.makedirs(DOWNLOAD_DIR_ESCRITURA, exist_ok=True)
    dest = os.path.join(DOWNLOAD_DIR_ESCRITURA, f"ReporteEscritura{año}{ext}")
    if os.path.exists(dest): os.remove(dest)
    shutil.move(archivo, dest)
    print(f"   -> [OK] {os.path.basename(dest)}")
    return dest


def execute_escritura_extraction(driver, wait):
    print("\n" + "="*60)
    print(">> [ESCRITURA] Iniciando descarga por año")
    print("="*60)
    for f in glob.glob(os.path.join(DOWNLOAD_DIR_ESCRITURA, "*.*")):
        try: os.remove(f)
        except: pass
    archivos = {}
    for año in AÑOS_ESCRITURA:
        try:
            archivos[str(año)] = execute_escritura_year(driver, wait, año)
            time.sleep(2)
        except Exception as e:
            print(f"   !! Error escritura {año}: {e}")
    return archivos


# ============================================================
# EXTRACCIÓN — FLUJO DE CAJA
# ============================================================

MESES_ES = ['Enero', 'Febrero', 'Marzo', 'Abril', 'Mayo', 'Junio', 'Julio',
            'Agosto', 'Septiembre', 'Octubre', 'Noviembre', 'Diciembre']


def _selects_por_opciones(driver, opciones_validas):
    """Devuelve, en el orden en que aparecen en la página, los <select>
    cuya lista de opciones incluye alguno de los valores dados (ej. años o
    nombres de mes). Evita depender de IDs/nombres internos de Evolta."""
    encontrados = []
    for sel in driver.find_elements(By.TAG_NAME, "select"):
        try:
            opts = [o.text.strip() for o in sel.find_elements(By.TAG_NAME, "option")]
            if any(o in opciones_validas for o in opts):
                encontrados.append(sel)
        except Exception:
            continue
    return encontrados


def execute_flujo_caja_extraction(driver, wait):
    print("\n" + "="*60)
    print(f">> [FLUJO_CAJA] Iniciando descarga ({AÑO_INICIO_FLUJO_CAJA} - {AÑO_FIN_FLUJO_CAJA})")
    print("="*60)
    for f in glob.glob(os.path.join(DOWNLOAD_DIR_FLUJO_CAJA, "*.*")):
        try: os.remove(f)
        except: pass

    driver.get(URL_REPORTE_FLUJO_CAJA)
    time.sleep(4)
    dismiss_popup(driver)

    años_validos = {str(y) for y in range(2020, AÑO_FIN_FLUJO_CAJA + 1)}
    selects_año = _selects_por_opciones(driver, años_validos)
    selects_mes = _selects_por_opciones(driver, set(MESES_ES))

    try:
        if len(selects_año) >= 2:
            Select(selects_año[0]).select_by_visible_text(str(AÑO_INICIO_FLUJO_CAJA))
            Select(selects_año[1]).select_by_visible_text(str(AÑO_FIN_FLUJO_CAJA))
            print(f"   -> Año Inicio: {AÑO_INICIO_FLUJO_CAJA} | Año Fin: {AÑO_FIN_FLUJO_CAJA}")
        else:
            print(f"   !! Warning: se esperaban 2 selects de año, se encontraron {len(selects_año)}")
    except Exception as e:
        print(f"   !! Warning selects de año: {e}")

    try:
        if len(selects_mes) >= 2:
            Select(selects_mes[0]).select_by_visible_text(MES_INICIO_FLUJO_CAJA)
            Select(selects_mes[1]).select_by_visible_text(MES_FIN_FLUJO_CAJA)
            print(f"   -> Mes Inicio: {MES_INICIO_FLUJO_CAJA} | Mes Fin: {MES_FIN_FLUJO_CAJA}")
        else:
            print(f"   !! Warning: se esperaban 2 selects de mes, se encontraron {len(selects_mes)}")
    except Exception as e:
        print(f"   !! Warning selects de mes: {e}")
    time.sleep(1)

    for xpath in ["//input[@type='radio'][@value='Csv']", "//label[contains(text(),'Csv')]", "//*[text()='Csv']"]:
        try:
            el = driver.find_element(By.XPATH, xpath)
            driver.execute_script("arguments[0].click();", el)
            break
        except Exception: pass
    time.sleep(1)

    existing = set(glob.glob(os.path.join(DOWNLOAD_DIR, "*.*")))

    for xpath in ["//button[contains(text(),'Exportar')]", "//button[@id='btnExportar']", "//button[@type='submit']"]:
        try:
            btn = wait.until(EC.element_to_be_clickable((By.XPATH, xpath)))
            driver.execute_script("arguments[0].click();", btn)
            print("   -> Click en Exportar")
            break
        except Exception: pass

    time.sleep(5)
    archivo = esperar_descarga_nueva(DOWNLOAD_DIR, existing, timeout=480)
    if not archivo:
        print("   !! Warning: no se descargó Flujo de Caja")
        return None

    ext  = os.path.splitext(archivo)[1].lower()
    dest = os.path.join(DOWNLOAD_DIR_FLUJO_CAJA, f"ReporteFlujoCaja{ext}")
    if os.path.exists(dest): os.remove(dest)
    shutil.move(archivo, dest)
    print(f"   -> [OK] {os.path.basename(dest)}")
    return dest


# ============================================================
# TRANSFORMACIÓN — VENTAS
# ============================================================

def normalizar_dataframe(df, año):
    df_norm = df.copy()
    for col in COLUMNAS_MAESTRAS:
        if col not in df_norm.columns: df_norm[col] = pd.NA
    df_norm['AÑO'] = int(año)
    return df_norm[COLUMNAS_MAESTRAS]


def normalizar_ventas_unpivot(df):
    print("   > Iniciando unpivot...")
    stubs = ['T/M','TipoInmueble','Modelo','NroInmueble','NroPiso','Vista',
             'PrecioBase','PrecioLista','DescuentoLista','TotalLista','PrioridadOC','Orden']
    if 'IdProforma' not in df.columns:
        print("   [Warning] Sin IdProforma, saltando unpivot")
        return df
    df = df.copy()
    df['_idx_temp'] = range(len(df))
    try:
        df_long = pd.wide_to_long(df, stubnames=stubs, i=['_idx_temp'],
                                  j='Indice_Inmueble', sep='_', suffix=r'\d+').reset_index()
        df_long = df_long.drop(columns=['_idx_temp'])
        df_long = df_long.dropna(subset=['TipoInmueble'])
        df_long = df_long[df_long['TipoInmueble'] != '']
        print(f"   > Filas finales: {len(df_long):,}")
        return df_long
    except Exception as e:
        print(f"   [Error] Unpivot falló: {e}")
        return df


def _renombrar_columnas_evolta_ventas(df):
    """Evolta renombró columnas de precio/moneda a nivel OC (sufijo '_OC') y
    cambió el nombre de los stubs de precio por ítem. Mapea de vuelta a los
    nombres que espera el resto del pipeline (COLUMNAS_FINALES / stubs)."""
    rename_map = {
        'Moneda_OC': 'TipoMoneda',
        'PrecioVenta_OC': 'PrecioVenta',
        'MontoDescuento_OC': 'MontoDescuento',
        'MontoSeparacion_OC': 'MontoSeparacion',
        'BonoVerde_OC': 'BonoVerde',
        'MontoBono_OC': 'MontoBono',
        'MontoPagadoBono_OC': 'MontoPagadoBono',
        'MontoCuotaInicial_OC': 'MontoCuotaInicial',
        'MontoPagadoCI_OC': 'MontoPagadoCI',
        'MontoFinanciamiento_OC': 'MontoFinanciamiento',
        'MontoDesembolsado_OC': 'MontoDesembolsado',
    }
    for n in range(1, 9):
        rename_map[f'Precio_Base_{n}'] = f'PrecioBase_{n}'
        rename_map[f'PrecioLista_OC_{n}'] = f'PrecioLista_{n}'
        rename_map[f'DescuentoLista_OC_{n}'] = f'DescuentoLista_{n}'
        rename_map[f'TotalVenta_OC_{n}'] = f'TotalLista_{n}'
    rename_map = {k: v for k, v in rename_map.items() if k in df.columns}
    if rename_map:
        df = df.rename(columns=rename_map)
        print(f"   -> [EVOLTA] Renombradas {len(rename_map)} columnas: {rename_map}")
    return df


def process_ventas_data(df_stock=None):
    print("\n>> [TRANSFORM VENTAS] Consolidando...")
    dataframes = {}
    for año in AÑOS_VENTAS:
        ruta = None
        for ext in ['.csv', '.xlsx']:
            r = os.path.join(DOWNLOAD_DIR_VENTAS, f"ReporteVenta{año}{ext}")
            if os.path.exists(r): ruta = r; break
        if not ruta: continue
        try:
            df = pd.read_csv(ruta, encoding='utf-8', low_memory=False) if ruta.endswith('.csv') else pd.read_excel(ruta)
            df = _renombrar_columnas_evolta_ventas(df)
            dataframes[str(año)] = df
            print(f"   -> {año}: {len(df):,} filas")
            for col in ("PrecioVenta", "TipoMoneda", "TotalLista", "IdProforma"):
                if col in df.columns:
                    nn = df[col].notna().sum()
                    print(f"   -> [DEBUG] {año} '{col}': {nn}/{len(df)} no-nulos")
                else:
                    print(f"   -> [DEBUG] {año} '{col}': AUSENTE en raw")
        except Exception as e:
            print(f"   !! Error {año}: {e}")

    if not dataframes: return None

    dfs_norm = {a: normalizar_dataframe(df, a) for a, df in dataframes.items()}
    df = pd.concat(dfs_norm.values(), ignore_index=True)
    df = normalizar_ventas_unpivot(df)
    # Solo los proyectos objetivo (igual que Stock, Prospectos y Visitas)
    if 'Proyecto' in df.columns:
        n0 = len(df)
        df = df[df['Proyecto'].astype(str).str.strip().str.upper().isin(TARGET_PROJECTS)].copy()
        print(f"   -> Filtro proyectos objetivo: {n0:,} -> {len(df):,} filas")
    for col in ("PrecioVenta", "TipoMoneda", "TotalLista", "TipoInmueble"):
        if col in df.columns:
            nn = df[col].notna().sum()
            print(f"   -> [DEBUG] post-unpivot '{col}': {nn}/{len(df)} no-nulos")
        else:
            print(f"   -> [DEBUG] post-unpivot '{col}': AUSENTE")

    if "TotalLista" in df.columns:
        try:
            mask = df["TotalLista"].notna() & (df["TotalLista"] != 0) & (df["TotalLista"] != "")
            df["PrecioVenta"] = df["PrecioVenta"].astype(object)
            df.loc[mask, "PrecioVenta"] = pd.to_numeric(df.loc[mask, "TotalLista"], errors="coerce")
        except Exception as e:
            print(f"   [Warning] TotalLista: {e}")

    if df_stock is not None and "TipoMoneda" in df.columns:
        df = corregir_moneda_con_stock(df, df_stock)

    if "TipoMoneda" in df.columns:
        df = corregir_moneda_sunny(df, col_moneda='TipoMoneda')

    if "PrecioVenta" in df.columns and "TipoMoneda" in df.columns:
        col_fecha = "FechaVenta" if "FechaVenta" in df.columns else \
                    "FechaEntrega_Minuta" if "FechaEntrega_Minuta" in df.columns else None
        df = convertir_precios_a_soles(df, "PrecioVenta", "TipoMoneda", col_fecha=col_fecha)

    print(f"   -> Total: {len(df):,} filas")
    return df


# ============================================================
# TRANSFORMACIÓN — STOCK
# ============================================================

def process_stock_data(df_ventas=None):
    print("\n>> [TRANSFORM STOCK] Procesando...")
    list_of_files = glob.glob(os.path.join(DOWNLOAD_DIR, '*.xlsx'))
    if not list_of_files: raise Exception("No se encontró archivo de stock")
    latest_file = max(list_of_files, key=os.path.getctime)
    df = pd.read_excel(latest_file)
    df.columns = df.columns.str.strip()
    print(f"   -> Columnas en raw: {df.columns.tolist()}")
    if 'Proyecto' in df.columns:
        df = df[df['Proyecto'].str.upper().isin(TARGET_PROJECTS)]

    # Normalizar columnas con nombres distintos a los esperados por el dashboard
    import unicodedata
    def _norm(s):
        return unicodedata.normalize('NFD', str(s).lower()).encode('ascii', 'ignore').decode()

    # AreaTechada: Evolta exporta 'Areatechada' (t minúscula)
    col_at = next((c for c in df.columns if 'area' in _norm(c) and 'tech' in _norm(c)), None)
    if col_at and col_at != 'AreaTechada':
        df = df.rename(columns={col_at: 'AreaTechada'})
        print(f"   -> Renombrado '{col_at}' → 'AreaTechada'")

    # NroDormitorios: Evolta exporta 'NumDormitorio'
    col_dorm = next((c for c in df.columns if _norm(c) in ('numdormitorio', 'numdormitorios', 'nrodormitorio', 'nrodormitorios')), None)
    if col_dorm and col_dorm != 'NroDormitorios':
        df = df.rename(columns={col_dorm: 'NroDormitorios'})
        print(f"   -> Renombrado '{col_dorm}' → 'NroDormitorios'")
    elif 'NroDormitorios' not in df.columns and 'TipoInmueble' in df.columns:
        df['NroDormitorios'] = df['TipoInmueble'].str.extract(r'(\d)[\s_]?[Dd]', expand=False)
        print("   -> NroDormitorios extraído de TipoInmueble")

    # Moneda/PrecioVenta: Evolta ahora exporta el precio de venta (OC) como 'Moneda_OC'/'PrecioVenta_OC'
    # en vez de las columnas simples 'Moneda'/'PrecioVenta' que usaba antes.
    if 'Moneda' not in df.columns and 'Moneda_OC' in df.columns:
        df = df.rename(columns={'Moneda_OC': 'Moneda'})
        print("   -> Renombrado 'Moneda_OC' → 'Moneda'")
    if 'PrecioVenta' not in df.columns and 'PrecioVenta_OC' in df.columns:
        df = df.rename(columns={'PrecioVenta_OC': 'PrecioVenta'})
        print("   -> Renombrado 'PrecioVenta_OC' → 'PrecioVenta'")

    if "Moneda" in df.columns:
        df = corregir_moneda_sunny(df, col_moneda='Moneda')
        col_fecha_stock = "FechaSepDefinitiva" if "FechaSepDefinitiva" in df.columns else None
        col_precio_stock = "PrecioVenta" if "PrecioVenta" in df.columns else "PrecioLista"
        if col_precio_stock in df.columns:
            df = convertir_precios_a_soles(df, col_precio_stock, "Moneda", col_fecha=col_fecha_stock)

    # Calcular PrecioM2 = PrecioVentaSoles / (AreaTechada + AreaLibre)
    try:
        if 'PrecioVentaSoles' in df.columns and 'AreaTechada' in df.columns:
            at = pd.to_numeric(df['AreaTechada'].astype(str).str.replace(',', ''), errors='coerce').fillna(0)
            al = pd.to_numeric(df['AreaLibre'].astype(str).str.replace(',', ''), errors='coerce').fillna(0) if 'AreaLibre' in df.columns else pd.Series(0, index=df.index)
            pv = pd.to_numeric(df['PrecioVentaSoles'].astype(str).str.replace(',', ''), errors='coerce').fillna(0)
            area_total = (at + al).replace(0, float('nan'))
            df['PrecioM2'] = (pv / area_total).round(2)
            print(f"   -> PrecioM2 calculado ({df['PrecioM2'].notna().sum()} filas)")
        else:
            df['PrecioM2'] = None
            print(f"   !! PrecioM2=None (falta PrecioVentaSoles o AreaTechada)")
    except Exception as e:
        print(f"   !! Warning PrecioM2: {e}")
        df['PrecioM2'] = None
    print(f"   -> {len(df):,} filas")

    output_filename = os.path.join(DOWNLOAD_DIR, f"Reporte_Stock_{datetime.now().strftime('%Y%m%d')}.xlsx")
    try:
        writer = pd.ExcelWriter(output_filename, engine='xlsxwriter')
        df.to_excel(writer, index=False, sheet_name='Stock')
        if df_ventas is not None and len(df_ventas) > 0:
            df_ventas.to_excel(writer, index=False, sheet_name='VENTAS')
        writer.close()
    except Exception as e:
        print(f"!! Error formato: {e}")
        df.to_excel(output_filename, index=False)
    return output_filename, df


# ============================================================
# TRANSFORMACIÓN — FLUJO DE CAJA
# ============================================================

def process_flujo_caja_data(df):
    """Filtra proyectos objetivo. No convierte moneda: cada fila trae ~40
    columnas monetarias (TotalVenta, Pagos_Recibido, Saldo_Por_Cobrar, 36
    columnas mensuales, TotalCI/SF, etc.), todas en la moneda de esa fila
    (columna Tipo_Moneda) — el dashboard hace la conversión por fila según
    corresponda, igual que ya hace con Ventas/Stock."""
    print("\n>> [TRANSFORM FLUJO_CAJA] Procesando...")
    if df is None or len(df) == 0:
        print("   !! Sin datos de Flujo de Caja")
        return None
    df = df.copy()
    df.columns = df.columns.str.strip()
    if 'Proyecto' in df.columns:
        df = df[df['Proyecto'].str.upper().isin(TARGET_PROJECTS)]

    print(f"   -> FLUJO_CAJA: {len(df):,} filas, {len(df.columns)} cols")
    return df


# ============================================================
# GOOGLE SHEETS — subida
# ============================================================

def clean_df_for_sheets(df):
    def _clean(x):
        if x is None: return ""
        try:
            if pd.isna(x): return ""
        except (TypeError, ValueError): pass
        if isinstance(x, float) and (x != x or x == float('inf') or x == float('-inf')): return ""
        return str(x)
    return pd.concat([df[col].apply(_clean) for col in df.columns], axis=1)


def subir_tab(spreadsheet, tab_name, df, batch_size=2000):
    if df is None or len(df) == 0:
        print(f"   !! Sin data para {tab_name}")
        return
    try:
        n_rows = len(df) + 1  # +1 para encabezado
        n_cols = len(df.columns)
        try:
            ws = spreadsheet.worksheet(tab_name)
            ws.clear()
            ws.resize(rows=n_rows, cols=n_cols)
        except:
            ws = spreadsheet.add_worksheet(title=tab_name, rows=n_rows, cols=n_cols)
        df_c = clean_df_for_sheets(df)
        all_rows = df_c.values.tolist()
        # Encabezado primero
        ws.update([df_c.columns.tolist()], value_input_option="RAW")
        # Datos en batches para evitar error 500 por payload grande
        for i in range(0, len(all_rows), batch_size):
            batch = all_rows[i:i+batch_size]
            ws.append_rows(batch, value_input_option="RAW", insert_data_option="INSERT_ROWS")
            print(f"   -> {tab_name}: {min(i+batch_size, len(all_rows)):,}/{len(all_rows):,} filas")
            time.sleep(1)
        print(f"   -> [OK] {tab_name}: {len(df):,} filas total")
    except Exception as e:
        print(f"   !! Error subiendo {tab_name}: {e}")


def _gsheets_client():
    scopes = ["https://www.googleapis.com/auth/spreadsheets",
              "https://www.googleapis.com/auth/drive"]
    creds = ServiceCredentials.from_service_account_file(GSHEETS_CREDENTIALS_FILE, scopes=scopes)
    return gspread.authorize(creds)


def _tc_fecha_corte():
    """Fechas anteriores a esta se consideran definitivas y se toman de la pestaña TC."""
    corte = pd.Timestamp(datetime.now().date()) - pd.DateOffset(months=TC_MESES_MARGEN)
    return corte.strftime("%Y-%m-%d")


def cargar_tc_guardados():
    """Precarga _TC_CACHE con los TC guardados en la pestaña TC del Sheet, solo
    para fechas con más de TC_MESES_MARGEN meses de antigüedad (las pasadas no
    cambian). Las fechas recientes se vuelven a consultar a la API."""
    print(f"\n>> [TC] Cargando tipos de cambio guardados (pestaña {TC_SHEET_NAME})...")
    try:
        ws = _gsheets_client().open_by_key(GSHEETS_SPREADSHEET_ID).worksheet(TC_SHEET_NAME)
    except gspread.exceptions.WorksheetNotFound:
        print("   -> [TC] Pestaña TC no existe todavía; se creará al final de esta corrida")
        return
    except Exception as e:
        print(f"!! [TC] No se pudo leer la pestaña TC (se consultará la API): {e}")
        return

    corte = _tc_fecha_corte()
    cargados = 0
    for fila in ws.get_all_values()[1:]:
        if len(fila) < 2:
            continue
        fecha, valor = fila[0].strip()[:10], fila[1].strip()
        if not fecha or fecha >= corte:
            continue
        try:
            _TC_CACHE[fecha] = float(valor.replace(",", "."))
            cargados += 1
        except ValueError:
            continue
    print(f"   -> [TC] {cargados} TC guardados cargados (fechas anteriores a {corte}); "
          f"desde {corte} se consulta la API")


def guardar_tc_nuevos():
    """Agrega/actualiza en la pestaña TC los TC obtenidos de la API en esta corrida.
    Nunca guarda el TC de respaldo (solo valores reales de eApi/BCRP)."""
    if not _TC_NUEVOS:
        print("\n>> [TC] Sin tipos de cambio nuevos que guardar")
        return
    print(f"\n>> [TC] Guardando {len(_TC_NUEVOS)} tipos de cambio en la pestaña {TC_SHEET_NAME}...")
    try:
        spreadsheet = _gsheets_client().open_by_key(GSHEETS_SPREADSHEET_ID)
        try:
            ws = spreadsheet.worksheet(TC_SHEET_NAME)
            existentes = {}
            for fila in ws.get_all_values()[1:]:
                if len(fila) >= 2 and fila[0].strip():
                    existentes[fila[0].strip()[:10]] = fila[1].strip()
        except gspread.exceptions.WorksheetNotFound:
            ws = spreadsheet.add_worksheet(title=TC_SHEET_NAME, rows=3000, cols=2)
            existentes = {}

        for fecha, tc in _TC_NUEVOS.items():
            existentes[fecha] = str(tc)
        data = [["Fecha", "TC"]] + [[f, existentes[f]] for f in sorted(existentes)]

        ws.clear()
        ws.resize(rows=max(len(data), 2), cols=2)
        ws.update(data, value_input_option="RAW")
        print(f"   -> [OK] Pestaña TC actualizada ({len(data) - 1} fechas)")
    except Exception as e:
        print(f"!! [TC] No se pudo guardar la pestaña TC: {e}")


def upload_to_gsheets(df_ventas, df_stock, df_prospectos=None, df_visitas=None, df_ingreso_deposito=None, df_flujo_caja=None, df_escritura=None):
    print("\n>> [GOOGLE SHEETS] Actualizando dashboard multi-rol...")
    try:
        scopes = ["https://www.googleapis.com/auth/spreadsheets",
                  "https://www.googleapis.com/auth/drive"]
        creds  = ServiceCredentials.from_service_account_file(GSHEETS_CREDENTIALS_FILE, scopes=scopes)
        client = gspread.authorize(creds)
        sp     = client.open_by_key(GSHEETS_SPREADSHEET_ID)

        subir_tab(sp, "VENTAS",             df_ventas)
        subir_tab(sp, "STOCK",              df_stock)
        subir_tab(sp, "PROSPECTOS",         df_prospectos)
        subir_tab(sp, "VISITAS",            df_visitas)
        subir_tab(sp, "INGRESO_DEPOSITO",   df_ingreso_deposito)
        subir_tab(sp, "FLUJO_CAJA",         df_flujo_caja)
        subir_tab(sp, "ESCRITURA_PUBLICA",  df_escritura)

        print(f"   -> Dashboard: https://docs.google.com/spreadsheets/d/{GSHEETS_SPREADSHEET_ID}")
        return True
    except Exception as e:
        print(f"!! GOOGLE SHEETS ERROR: {e}")
        traceback.print_exc()
        return False


# ============================================================
# EMAIL
# ============================================================

def dispatch_report(file_path):
    print("\n>> [EMAIL] Enviando correo...")
    msg = MIMEMultipart()
    msg['From'] = EMAIL_FROM
    msg['To']   = EMAIL_TO
    msg['Subject'] = f"REPORTE EVOLTA MULTI-ROL - {datetime.now().strftime('%d/%m/%Y')}"
    body = f"<html><body><p>Reporte actualizado al {datetime.now().strftime('%d/%m/%Y %H:%M')}.</p></body></html>"
    msg.attach(MIMEText(body, 'html'))
    with open(file_path, 'rb') as f:
        part = MIMEBase('application', 'vnd.openxmlformats-officedocument.spreadsheetml.sheet')
        part.set_payload(f.read())
        encoders.encode_base64(part)
        part.add_header('Content-Disposition', f'attachment; filename="{os.path.basename(file_path)}"')
        msg.attach(part)
    try:
        with smtplib.SMTP_SSL('smtp.gmail.com', 465) as smtp:
            smtp.login(EMAIL_FROM, EMAIL_PASS)
            smtp.send_message(msg)
        print("   -> [OK] Correo enviado")
    except Exception as e:
        print(f"!! SMTP ERROR: {e}")


# ============================================================
# MAIN
# ============================================================

def main():
    print("="*70)
    print("   ETL PADOVA — MULTI-ROL DASHBOARD")
    print(f"   {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("="*70)

    clean_environment(DOWNLOAD_DIR, "*.xlsx")
    clean_environment(DOWNLOAD_DIR_VENTAS, "*.csv")
    clean_environment(DOWNLOAD_DIR_VENTAS, "*.xlsx")

    driver = get_driver(DOWNLOAD_DIR)
    wait   = WebDriverWait(driver, 30)

    archivos_ventas = {}
    try:
        robust_login(driver, wait)
    except Exception as e:
        print(f"!! CRITICAL ERROR login: {e}")
        driver.quit()
        return

    try:
        execute_stock_extraction(driver)
    except Exception as e:
        print(f"!! ERROR Stock: {e} — continuando")

    try:
        archivos_ventas = execute_ventas_extraction(driver)
    except Exception as e:
        print(f"!! ERROR Ventas: {e} — continuando")

    try:
        execute_prospectos_extraction(driver, wait)
    except Exception as e:
        print(f"!! ERROR Prospectos: {e} — continuando")

    try:
        execute_visitas_extraction(driver, wait)
    except Exception as e:
        print(f"!! ERROR Visitas: {e} — continuando")

    try:
        execute_ingreso_deposito_extraction(driver, wait)
    except Exception as e:
        print(f"!! ERROR Ingreso Depósito: {e} — continuando")

    try:
        execute_flujo_caja_extraction(driver, wait)
    except Exception as e:
        print(f"!! ERROR Flujo de Caja: {e} — continuando")

    try:
        execute_escritura_extraction(driver, wait)
    except Exception as e:
        print(f"!! ERROR Escritura Pública: {e} — continuando")

    driver.quit()

    # Precargar TC guardados (fechas > TC_MESES_MARGEN meses): las pasadas no cambian
    # y así no se vuelve a consultar la API por cada fecha histórica.
    cargar_tc_guardados()

    # Leer stock crudo para corrección de moneda
    df_stock_crudo = None
    try:
        list_stock = glob.glob(os.path.join(DOWNLOAD_DIR, '*.xlsx'))
        if list_stock:
            df_stock_crudo = pd.read_excel(max(list_stock, key=os.path.getctime))
            df_stock_crudo.columns = df_stock_crudo.columns.str.strip()
    except Exception as e:
        print(f"!! Warning stock crudo: {e}")

    # Transformar ventas
    df_ventas = None
    try: df_ventas = process_ventas_data(df_stock=df_stock_crudo)
    except Exception as e: print(f"!! VENTAS ERROR: {e}")

    # Transformar stock
    final_file, df_stock_gs = None, None
    try: final_file, df_stock_gs = process_stock_data(df_ventas)
    except Exception as e: print(f"!! STOCK ERROR: {e}")

    def _leer_por_año(dir_path, prefijo, años=None):
        dfs = []
        for año in (años or AÑOS_VENTAS):
            for ext in ['.csv', '.xlsx']:
                ruta = os.path.join(dir_path, f"{prefijo}{año}{ext}")
                if os.path.exists(ruta):
                    try:
                        df = pd.read_csv(ruta, encoding='utf-8', low_memory=False) if ext == '.csv' else pd.read_excel(ruta)
                        df.columns = df.columns.str.strip()
                        dfs.append(df)
                        print(f"   -> {prefijo}{año}: {len(df):,} filas")
                    except Exception as e:
                        print(f"   !! Error leyendo {prefijo}{año}: {e}")
                    break
        if not dfs: return None
        df_all = pd.concat(dfs, ignore_index=True)
        if 'Proyecto' in df_all.columns:
            df_all = df_all[df_all['Proyecto'].str.upper().isin(TARGET_PROJECTS)]
        return df_all

    # Cargar prospectos
    df_prospectos = None
    try:
        df_prospectos = _leer_por_año(DOWNLOAD_DIR_PROSPECTOS, "ReporteProspectos", AÑOS_PROSP_VISITAS)
        if df_prospectos is not None:
            print(f"   -> PROSPECTOS columnas disponibles: {list(df_prospectos.columns)}")
            # Calcular tiempo de respuesta en minutos hábiles (Lun-Sáb 9-19h)
            col_ini = next((c for c in ['FechaRegistro','Fecha_Registro','Fecha_Registro_Sistema'] if c in df_prospectos.columns), None)
            col_fin = next((c for c in ['Fecha_PrimeraAccion','Fecha_Primera_Accion','FechaPrimeraAccion'] if c in df_prospectos.columns), None)
            if col_ini and col_fin:
                def _parse_fecha(col):
                    # Intenta ISO primero, luego DD/MM/YYYY
                    r = pd.to_datetime(col, format='%Y-%m-%d %H:%M:%S', errors='coerce')
                    mask = r.isna() & col.notna() & (col.astype(str).str.strip().isin(['','nan','None'])==False)
                    if mask.any():
                        r2 = pd.to_datetime(col[mask], dayfirst=True, errors='coerce')
                        r = r.copy(); r[mask] = r2
                    return r
                f1 = _parse_fecha(df_prospectos[col_ini])
                f2 = _parse_fecha(df_prospectos[col_fin])
                df_prospectos['TiempoRespuesta_min'] = [business_minutes(a, b) for a, b in zip(f1, f2)]
                n_ok = df_prospectos['TiempoRespuesta_min'].notna().sum()
                print(f"   -> TiempoRespuesta_min calculado ({n_ok} registros con valor)")
            # LeadUnicoxMesProyecto: usar el valor de Evolta si ya viene en el reporte
            if 'LeadUnicoxMesProyecto' in df_prospectos.columns:
                n_unicos = (df_prospectos['LeadUnicoxMesProyecto'].astype(str).str.upper() == 'SI').sum()
                print(f"   -> LeadUnicoxMesProyecto: {n_unicos:,} únicos de {len(df_prospectos):,} (desde Evolta)")
            else:
                # Fallback: calcular si Evolta no lo incluye
                id_col = next((c for c in ['NroDocumento','NroDocumentoTitular','TelefonoCelular',
                                            'TelefonoCelular1','Celular','DNI'] if c in df_prospectos.columns), None)
                fecha_col = next((c for c in ['FechaRegistro','Fecha_Registro','Fecha_Registro_Sistema']
                                   if c in df_prospectos.columns), None)
                if id_col and fecha_col:
                    df_prospectos = df_prospectos.sort_values(fecha_col, na_position='last')
                    mes_col = pd.to_datetime(df_prospectos[fecha_col], dayfirst=True, errors='coerce').dt.to_period('M').astype(str)
                    key_col = (df_prospectos[id_col].astype(str).str.strip() + '|||' +
                               df_prospectos['Proyecto'].astype(str).str.strip() + '|||' + mes_col)
                    df_prospectos['LeadUnicoxMesProyecto'] = (~key_col.duplicated(keep='first')).map({True:'SI', False:'NO'})
                    n_unicos = (df_prospectos['LeadUnicoxMesProyecto'] == 'SI').sum()
                    print(f"   -> LeadUnicoxMesProyecto: {n_unicos:,} únicos de {len(df_prospectos):,} (calculado, col id: {id_col})")
                else:
                    df_prospectos['LeadUnicoxMesProyecto'] = 'SI'
                    print(f"   !! LeadUnicoxMesProyecto: sin columna identificadora, todos marcados SI")
            df_prospectos = filtrar_cols(df_prospectos, COLS_PROSPECTOS)
            print(f"   -> PROSPECTOS total: {len(df_prospectos):,} filas, {len(df_prospectos.columns)} cols")
    except Exception as e:
        print(f"!! PROSPECTOS ERROR: {e}")

    # Cargar visitas
    df_visitas = None
    try:
        df_visitas = _leer_por_año(DOWNLOAD_DIR_VISITAS, "ReporteVisitas", AÑOS_PROSP_VISITAS)
        if df_visitas is not None:
            print(f"   -> VISITAS columnas disponibles: {list(df_visitas.columns)}")
            df_visitas = filtrar_cols(df_visitas, COLS_VISITAS)
            print(f"   -> VISITAS total: {len(df_visitas):,} filas, {len(df_visitas.columns)} cols")
    except Exception as e:
        print(f"!! VISITAS ERROR: {e}")

    # Cargar ingreso depósito
    df_ingreso_deposito = None
    try:
        df_ingreso_deposito = _leer_por_año(DOWNLOAD_DIR_INGRESO_DEPOSITO, "ReporteIngresoDeposito", AÑOS_VENTAS)
        if df_ingreso_deposito is not None:
            print(f"   -> INGRESO_DEPOSITO columnas disponibles: {list(df_ingreso_deposito.columns)}")
            print(f"   -> INGRESO_DEPOSITO total: {len(df_ingreso_deposito):,} filas, {len(df_ingreso_deposito.columns)} cols")
    except Exception as e:
        print(f"!! INGRESO_DEPOSITO ERROR: {e}")

    # Cargar flujo de caja
    df_flujo_caja = None
    try:
        list_fc = glob.glob(os.path.join(DOWNLOAD_DIR_FLUJO_CAJA, '*.*'))
        if list_fc:
            ruta_fc = max(list_fc, key=os.path.getctime)
            df_fc_crudo = pd.read_csv(ruta_fc, encoding='utf-8', low_memory=False) if ruta_fc.endswith('.csv') else pd.read_excel(ruta_fc)
            df_flujo_caja = process_flujo_caja_data(df_fc_crudo)
        else:
            print("   !! FLUJO_CAJA: no se encontró archivo descargado")
    except Exception as e:
        print(f"!! FLUJO_CAJA ERROR: {e}")

    # Cargar escritura pública
    df_escritura = None
    try:
        df_escritura = _leer_por_año(DOWNLOAD_DIR_ESCRITURA, "ReporteEscritura", AÑOS_ESCRITURA)
        if df_escritura is not None:
            print(f"   -> ESCRITURA columnas disponibles: {list(df_escritura.columns)}")
            print(f"   -> ESCRITURA total: {len(df_escritura):,} filas, {len(df_escritura.columns)} cols")
    except Exception as e:
        print(f"!! ESCRITURA ERROR: {e}")

    if final_file:
        # Email
        try: dispatch_report(final_file)
        except Exception as e: print(f"!! EMAIL ERROR: {e}")

        # OneDrive (solo local)
        if not IS_CLOUD and ONEDRIVE_OUTPUT_DIR:
            try:
                os.makedirs(ONEDRIVE_OUTPUT_DIR, exist_ok=True)
                shutil.copy2(final_file, os.path.join(ONEDRIVE_OUTPUT_DIR, ONEDRIVE_FILE_NAME))
                print(f"   -> [OK] OneDrive actualizado")
            except Exception as e:
                print(f"!! ONEDRIVE ERROR: {e}")

        # Google Sheets — sube las 6 pestañas (solo columnas necesarias)
        try:
            df_v_gs = filtrar_cols(df_ventas,   COLS_VENTAS)   if df_ventas   is not None else None
            df_s_gs = filtrar_cols(df_stock_gs, COLS_STOCK)    if df_stock_gs is not None else None
            upload_to_gsheets(df_v_gs, df_s_gs, df_prospectos, df_visitas, df_ingreso_deposito, df_flujo_caja, df_escritura)
        except Exception as e:
            print(f"!! GSHEETS ERROR: {e}")

    # Guardar en la pestaña TC los tipos de cambio consultados en esta corrida
    guardar_tc_nuevos()

    print("\n" + "="*70)
    print("   PIPELINE COMPLETADO")
    print("="*70)


if __name__ == "__main__":
    main()