#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
DataPrime Device Manager v3.0
==============================
Novedades sobre v2.0:
  - Servidor TCP puerto 5011: parsea paquetes binarios DataPrime v2.3
      PID 0x01 Login / PID 0x03 Heartbeat / PID 0x12 Location
  - Almacena GPS (lat/lon/alt/speed/course/satellites) y LBS/BTS (mcc/mnc/lac/cell_id/rxlev)
  - Resolucion LBS -> coords via Mozilla Location Service (gratuito, sin key)
    + fallback OpenCelliD (requiere token: export OPENCELLID_TOKEN=tutoken)
  - Cache local de resoluciones LBS en tabla lbs_cache
  - Migracion automatica de BD al arrancar (idempotente)
  - GET /api/device/<imei>/positions  -> puntos GPS+LBS para el mapa
  - GET /api/device/<imei>/lbs_resolve -> retroalimentar registros historicos

Instalacion:
    pip install flask numpy

Uso:
    python device_manager.py
    # Con token OpenCelliD (mayor precision):
    OPENCELLID_TOKEN=tu_token python device_manager.py
"""

import os, socket, hashlib, struct, sqlite3, threading, logging
import urllib.request, json, time
from datetime import datetime
import numpy as np
from flask import Flask, send_file, jsonify, request, abort

# ==============================================================================
#  CONFIGURACION
# ==============================================================================
WEB_HOST  = '0.0.0.0'
WEB_PORT  = 8082
TCP_HOST  = '0.0.0.0'
TCP_PORT  = 5011
DB_PATH   = 'basedatos.db'
BASE_DIR  = os.path.dirname(os.path.abspath(__file__))
OPENCELLID_TOKEN = os.environ.get('OPENCELLID_TOKEN', '')

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] %(levelname)-7s %(message)s',
    datefmt='%H:%M:%S')
log = logging.getLogger('dp')

app = Flask(__name__)

# ==============================================================================
#  MIGRACION DE BASE DE DATOS
# ==============================================================================
def migrate_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()

    # Tabla principal de posiciones/lecturas
    c.execute("""CREATE TABLE IF NOT EXISTS positions (
        id          INTEGER PRIMARY KEY AUTOINCREMENT,
        imei        TEXT,
        timestamp   TEXT,
        battery     REAL,
        temperature REAL,
        illuminance REAL,
        humidity    REAL,
        co2         REAL,
        flags       INTEGER,
        latitude    REAL,
        longitude   REAL,
        altitude    REAL,
        speed       REAL,
        course      INTEGER,
        satellites  INTEGER,
        pos_type    TEXT DEFAULT 'unknown',
        mcc         INTEGER,
        mnc         INTEGER,
        lac         INTEGER,
        cell_id     INTEGER,
        rxlev       INTEGER,
        lbs_lat     REAL,
        lbs_lon     REAL,
        lbs_accuracy INTEGER
    )""")

    # Migracion: anadir columnas que falten en tablas existentes
    c.execute("PRAGMA table_info(positions)")
    existing = {r[1] for r in c.fetchall()}
    new_cols = {
        'latitude':     'REAL', 'longitude':  'REAL', 'altitude':   'REAL',
        'speed':        'REAL', 'course':     'INTEGER', 'satellites': 'INTEGER',
        'pos_type':     "TEXT DEFAULT 'unknown'",
        'mcc':          'INTEGER', 'mnc':      'INTEGER', 'lac':      'INTEGER',
        'cell_id':      'INTEGER', 'rxlev':    'INTEGER',
        'lbs_lat':      'REAL',    'lbs_lon':  'REAL',   'lbs_accuracy': 'INTEGER',
        'flags':        'INTEGER', 'humidity': 'REAL',   'co2':       'REAL',
        # Campos de sonda BLE (round-robin BLE1/BLE2)
        'ble_temp':     'REAL',    # temperatura sonda BLE activa (ºC)
        'ble_hum':      'REAL',    # humedad sonda BLE activa (%)
        'ble_batt':     'INTEGER', # batería sonda BLE activa (%)
        'ble_idx':      'INTEGER', # índice de sonda: 1=BLE1, 2=BLE2
    }
    for col, typedef in new_cols.items():
        if col not in existing:
            c.execute(f"ALTER TABLE positions ADD COLUMN {col} {typedef}")
            log.info(f"[DB] Added column positions.{col}")

    c.execute("""CREATE TABLE IF NOT EXISTS accelerometer_readings (
        id              INTEGER PRIMARY KEY AUTOINCREMENT,
        imei            TEXT, timestamp TEXT,
        accel_x REAL, accel_y REAL, accel_z REAL,
        motion_detected INTEGER DEFAULT 0
    )""")

    # Cache de resoluciones LBS (evita llamadas repetidas a la misma celda)
    c.execute("""CREATE TABLE IF NOT EXISTS lbs_cache (
        mcc INTEGER, mnc INTEGER, lac INTEGER, cell_id INTEGER,
        lat REAL, lon REAL, accuracy INTEGER, ts TEXT,
        PRIMARY KEY (mcc, mnc, lac, cell_id)
    )""")

    # Sesiones TCP de dispositivos
    c.execute("""CREATE TABLE IF NOT EXISTS device_sessions (
        imei TEXT PRIMARY KEY, last_login TEXT,
        ip_address TEXT, sys_ver TEXT, app_ver TEXT
    )""")

    # Tabla de clientes (gestion de acceso multi-cliente)
    c.execute("""CREATE TABLE IF NOT EXISTS clients (
        id           TEXT PRIMARY KEY,
        company      TEXT NOT NULL,
        password     TEXT NOT NULL,
        color        TEXT DEFAULT '#0077B6',
        primary_color TEXT DEFAULT '#0077B6',
        accent_color  TEXT DEFAULT '#00B4D8',
        ble1         INTEGER DEFAULT 1,
        ble2         INTEGER DEFAULT 1,
        imeis        TEXT DEFAULT '[]',
        features     TEXT DEFAULT '{}',
        created_at   TEXT
    )""")

    conn.commit()
    conn.close()
    log.info("[DB] Migracion completada")

# ==============================================================================
#  RESOLUCION LBS -> COORDENADAS
# ==============================================================================
def lbs_to_coords(mcc, mnc, lac, cell_id):
    """Resuelve coordenadas aproximadas a partir de datos de torre BTS.
    Retorna (lat, lon, accuracy_metros) o (None, None, None)."""
    if not all([mcc, mnc, lac, cell_id]):
        return None, None, None

    # 1. Buscar en cache local
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("SELECT lat,lon,accuracy FROM lbs_cache "
                  "WHERE mcc=? AND mnc=? AND lac=? AND cell_id=?",
                  (mcc, mnc, lac, cell_id))
        row = c.fetchone()
        conn.close()
        if row:
            log.debug(f"[LBS] Cache: {mcc}/{mnc}/{lac}/{cell_id} -> {row[0]:.4f},{row[1]:.4f}")
            return row[0], row[1], row[2]
    except Exception as e:
        log.warning(f"[LBS] Cache read error: {e}")

    lat, lon, acc = _lbs_remote(mcc, mnc, lac, cell_id)

    # Guardar en cache si se resolvio
    if lat is not None:
        try:
            conn = sqlite3.connect(DB_PATH)
            conn.execute("""INSERT OR REPLACE INTO lbs_cache
                (mcc,mnc,lac,cell_id,lat,lon,accuracy,ts) VALUES (?,?,?,?,?,?,?,?)""",
                (mcc, mnc, lac, cell_id, lat, lon, acc, datetime.utcnow().isoformat()))
            conn.commit()
            conn.close()
        except Exception as e:
            log.warning(f"[LBS] Cache write error: {e}")

    return lat, lon, acc


def _lbs_remote(mcc, mnc, lac, cell_id):
    """Consulta API remota. OpenCelliD primero, Mozilla como fallback."""

    # --- OpenCelliD (si hay token configurado) ---
    if OPENCELLID_TOKEN:
        try:
            url = (f"https://api.opencellid.org/cell/get"
                   f"?key={OPENCELLID_TOKEN}&mcc={mcc}&mnc={mnc}"
                   f"&lac={lac}&cellid={cell_id}&format=json")
            with urllib.request.urlopen(url, timeout=5) as r:
                data = json.loads(r.read())
            if data.get('lat') and data.get('lon'):
                acc = int(data.get('range', 1000))
                log.info(f"[LBS] OpenCelliD: {mcc}/{mnc}/{lac}/{cell_id} "
                         f"-> {data['lat']:.4f},{data['lon']:.4f} +/-{acc}m")
                return float(data['lat']), float(data['lon']), acc
        except Exception as e:
            log.warning(f"[LBS] OpenCelliD error: {e}")

    # --- Mozilla Location Service (sin API key, siempre disponible) ---
    try:
        payload = json.dumps({"cellTowers": [{
            "radioType": "gsm",
            "mobileCountryCode": mcc, "mobileNetworkCode": mnc,
            "locationAreaCode":  lac, "cellId": cell_id,
        }]}).encode()
        req = urllib.request.Request(
            "https://location.services.mozilla.com/v1/geolocate?key=test",
            data=payload, headers={"Content-Type": "application/json"},
            method="POST")
        with urllib.request.urlopen(req, timeout=5) as r:
            data = json.loads(r.read())
        loc = data.get('location', {})
        if loc.get('lat') and loc.get('lng'):
            acc = int(data.get('accuracy', 2000))
            log.info(f"[LBS] Mozilla: {mcc}/{mnc}/{lac}/{cell_id} "
                     f"-> {loc['lat']:.4f},{loc['lng']:.4f} +/-{acc}m")
            return float(loc['lat']), float(loc['lng']), acc
    except Exception as e:
        log.warning(f"[LBS] Mozilla error: {e}")

    log.warning(f"[LBS] No se pudo resolver {mcc}/{mnc}/{lac}/{cell_id}")
    return None, None, None

# ==============================================================================
#  PARSER PROTOCOLO DATAPRIME v2.3
# ==============================================================================
MARK = b'\x67\x67'

def _decode_coord(raw):
    """Decodifica coordenada DataPrime: ddmm.mmmmmm empaquetado como entero."""
    sign = -1 if raw < 0 else 1
    raw  = abs(raw)
    deg  = raw // 10000000
    mmin = (raw % 10000000) / 100000.0
    return sign * (deg + mmin / 60.0)

def parse_location_body(body):
    """Parsea el cuerpo del paquete Location (PID 0x12).
    Retorna dict con GPS, LBS y datos de sensores."""
    if len(body) < 5:
        return {}
    result = {}
    offset = 0

    # -- POSITION BLOCK --
    if len(body) < offset + 4:
        return result
    pos_time = struct.unpack('>I', body[offset:offset+4])[0]; offset += 4
    result['pos_timestamp'] = datetime.utcfromtimestamp(pos_time).isoformat()

    mask = body[offset]; offset += 1

    # GPS (bit 0)
    if (mask & 0x01) and len(body) >= offset + 15:
        raw_lat = struct.unpack('>i', body[offset:offset+4])[0]; offset += 4
        raw_lon = struct.unpack('>i', body[offset:offset+4])[0]; offset += 4
        alt     = struct.unpack('>h', body[offset:offset+2])[0]; offset += 2  # 0.1 m
        spd     = struct.unpack('>H', body[offset:offset+2])[0]; offset += 2  # dm/h
        crs     = struct.unpack('>H', body[offset:offset+2])[0]; offset += 2
        sats    = body[offset]; offset += 1
        result.update({
            'latitude':   round(_decode_coord(raw_lat), 6),
            'longitude':  round(_decode_coord(raw_lon), 6),
            'altitude':   round(alt / 10.0, 1),
            'speed':      round(spd / 10.0, 1),
            'course':     crs,
            'satellites': sats,
            'pos_type':   'gps',
        })

    # LBS/BTS home cell (bit 1)
    if (mask & 0x02) and len(body) >= offset + 11:
        mcc    = struct.unpack('>H', body[offset:offset+2])[0]; offset += 2
        mnc    = struct.unpack('>H', body[offset:offset+2])[0]; offset += 2
        lac    = struct.unpack('>H', body[offset:offset+2])[0]; offset += 2
        cid    = struct.unpack('>I', body[offset:offset+4])[0]; offset += 4
        rxlev  = body[offset]; offset += 1
        result.update({'mcc': mcc, 'mnc': mnc, 'lac': lac, 'cell_id': cid, 'rxlev': rxlev})
        if 'pos_type' not in result:
            result['pos_type'] = 'lbs'

    # Saltar celdas vecinas BSID1, BSID2 (11 bytes cada una si presentes)
    if (mask & 0x04) and len(body) >= offset + 11: offset += 11
    if (mask & 0x08) and len(body) >= offset + 11: offset += 11

    # -- SENSOR BLOCK (position fija tras position) --
    # Status(2) + Battery(2) + AIN0(2) + AIN1(2) + Mileage(4) +
    # GSMCntr(2) + GPSCntr(2) + PDMStep(2) + PDMTime(2) +
    # Temperature(2) + Humidity(2) + Illuminance(4) + CO2(4)
    def rd(fmt, size):
        nonlocal offset
        if len(body) < offset + size:
            return None
        val = struct.unpack(fmt, body[offset:offset+size])[0]
        offset += size
        return val

    rd('>H', 2)  # status
    batt = rd('>H', 2)
    if batt and batt > 2000: result['battery'] = batt  # mV sanity check
    rd('>H', 2); rd('>H', 2)  # AIN0, AIN1
    rd('>I', 4)  # Mileage
    rd('>H', 2); rd('>H', 2)  # GSMCntr, GPSCntr
    rd('>H', 2); rd('>H', 2)  # PDMStep, PDMTime
    temp_raw = rd('>H', 2)
    if temp_raw and temp_raw > 0:
        temp_s = struct.unpack('>h', struct.pack('>H', temp_raw))[0]
        result['temperature'] = round(temp_s / 256.0, 2)
    hum_raw = rd('>H', 2)
    if hum_raw and hum_raw > 0:
        result['humidity'] = round(hum_raw / 10.0, 1)
    illum_raw = rd('>I', 4)
    if illum_raw and illum_raw > 0:
        result['illuminance'] = round(illum_raw / 256.0, 2)

    # co2 (4 bytes): reutilizado para datos BLE round-robin
    # [31:16] = humedad BLE * 10  [15:8] = índice sonda (1=BLE1, 2=BLE2)  [7:0] = batería BLE %
    co2_raw = rd('>I', 4)
    ble_hum_raw  = (co2_raw >> 16) & 0xFFFF if co2_raw else 0
    ble_idx_raw  = (co2_raw >>  8) & 0xFF   if co2_raw else 0
    ble_batt_raw = (co2_raw      ) & 0xFF   if co2_raw else 0
    # Si co2_raw no tiene datos BLE (idx==0), se guarda como co2 normal
    if co2_raw and ble_idx_raw in (1, 2):
        result['ble_hum']  = round(ble_hum_raw / 10.0, 1) if ble_hum_raw > 0 else None
        result['ble_batt'] = ble_batt_raw if ble_batt_raw > 0 else None
        result['ble_idx']  = ble_idx_raw
    elif co2_raw and co2_raw > 0:
        result['co2'] = co2_raw  # uso legacy como CO2 real

    # probe (2 bytes): temperatura de la sonda BLE activa en 1/16 ºC
    probe_raw = rd('>H', 2)
    if probe_raw and ble_idx_raw in (1, 2):
        probe_s = struct.unpack('>h', struct.pack('>H', probe_raw))[0]
        result['ble_temp'] = round(probe_s / 16.0, 2) if probe_s != 0 else None
    elif probe_raw and probe_raw > 0:
        probe_s = struct.unpack('>h', struct.pack('>H', probe_raw))[0]
        result['probe_temp'] = round(probe_s / 16.0, 2)  # uso legacy

    return result

# ==============================================================================
#  PERSISTENCIA EN BD
# ==============================================================================
def save_position(imei, data):
    ts = data.get('pos_timestamp') or datetime.utcnow().isoformat()
    lbs_lat = lbs_lon = lbs_acc = None
    if data.get('mcc') and not data.get('latitude'):
        lbs_lat, lbs_lon, lbs_acc = lbs_to_coords(
            data.get('mcc'), data.get('mnc'), data.get('lac'), data.get('cell_id'))
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""INSERT INTO positions
        (imei,timestamp,battery,temperature,illuminance,humidity,co2,
         latitude,longitude,altitude,speed,course,satellites,pos_type,
         mcc,mnc,lac,cell_id,rxlev,lbs_lat,lbs_lon,lbs_accuracy,
         ble_temp,ble_hum,ble_batt,ble_idx)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (imei, ts,
         data.get('battery'),    data.get('temperature'), data.get('illuminance'),
         data.get('humidity'),   data.get('co2'),
         data.get('latitude'),   data.get('longitude'),   data.get('altitude'),
         data.get('speed'),      data.get('course'),       data.get('satellites'),
         data.get('pos_type','unknown'),
         data.get('mcc'),        data.get('mnc'),
         data.get('lac'),        data.get('cell_id'),      data.get('rxlev'),
         lbs_lat, lbs_lon, lbs_acc,
         data.get('ble_temp'),   data.get('ble_hum'),
         data.get('ble_batt'),   data.get('ble_idx')))
    conn.commit(); conn.close()
    ble_info = ''
    if data.get('ble_idx'):
        ble_info = (f" BLE{data['ble_idx']}:"
                    f"temp={data.get('ble_temp')}°C "
                    f"hum={data.get('ble_hum')}% "
                    f"batt={data.get('ble_batt')}%")
    log.info(f"[DB] {imei} pos={data.get('pos_type')} "
             f"gps=({data.get('latitude')},{data.get('longitude')}) "
             f"lbs={data.get('mcc')}/{data.get('lac')}/{data.get('cell_id')}"
             f"{ble_info}")

def save_login_session(imei, ip, sys_ver, app_ver):
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""INSERT OR REPLACE INTO device_sessions
        (imei,last_login,ip_address,sys_ver,app_ver) VALUES (?,?,?,?,?)""",
        (imei, datetime.utcnow().isoformat(), ip,
         f"{sys_ver>>8}.{sys_ver&0xFF}", f"{app_ver>>8}.{app_ver&0xFF}"))
    conn.commit(); conn.close()

# ==============================================================================
#  SERVIDOR TCP
# ==============================================================================
def handle_device(conn, addr):
    ip = addr[0]
    log.info(f"[TCP] Conexion desde {ip}")
    imei = None
    buf  = b''
    try:
        conn.settimeout(120)
        while True:
            chunk = conn.recv(4096)
            if not chunk:
                break
            buf += chunk
            # Procesar todos los paquetes completos del buffer
            while len(buf) >= 7:
                idx = buf.find(MARK)
                if idx < 0: buf = b''; break
                if idx > 0: buf = buf[idx:]
                if len(buf) < 7: break
                pid  = buf[2]
                size = struct.unpack('>H', buf[3:5])[0]
                total = 5 + size
                if len(buf) < total: break
                pkt  = buf[:total]
                buf  = buf[total:]
                seq  = struct.unpack('>H', pkt[5:7])[0]
                body = pkt[7:]

                # -- LOGIN 0x01 --
                if pid == 0x01 and len(body) >= 8:
                    imei_b = body[:8]
                    imei   = ''.join(f'{b:02d}' for b in imei_b).lstrip('0')
                    sv     = struct.unpack('>H', body[10:12])[0] if len(body)>=12 else 0
                    av     = struct.unpack('>H', body[12:14])[0] if len(body)>=14 else 0
                    save_login_session(imei, ip, sv, av)
                    log.info(f"[TCP] Login IMEI={imei} sv={sv>>8}.{sv&0xFF}")
                    now_b = struct.pack('>I', int(time.time()))
                    seq_b = struct.pack('>H', seq)
                    ack   = MARK + b'\x01' + struct.pack('>H', 9) + seq_b + now_b + b'\x00\x01\x00'
                    conn.sendall(ack)

                # -- HEARTBEAT 0x03 --
                elif pid == 0x03:
                    log.debug(f"[TCP] Heartbeat {imei or ip}")
                    conn.sendall(MARK + bytes([0x03]) + struct.pack('>H', 2) + struct.pack('>H', seq))

                # -- LOCATION 0x12 --
                elif pid == 0x12:
                    if not imei:
                        log.warning(f"[TCP] Location sin login desde {ip}")
                    else:
                        loc = parse_location_body(body)
                        if loc:
                            def _save(i=imei, d=dict(loc)):
                                save_position(i, d)
                            threading.Thread(target=_save, daemon=True).start()
                    conn.sendall(MARK + bytes([0x12]) + struct.pack('>H', 2) + struct.pack('>H', seq))

                # -- REPORT 0x15 --
                elif pid == 0x15:
                    conn.sendall(MARK + bytes([0x15]) + struct.pack('>H', 2) + struct.pack('>H', seq))

                else:
                    log.debug(f"[TCP] PID=0x{pid:02X} desconocido de {imei or ip}")

    except socket.timeout:
        log.info(f"[TCP] Timeout: {imei or ip}")
    except ConnectionResetError:
        log.info(f"[TCP] Reset: {imei or ip}")
    except Exception as e:
        log.error(f"[TCP] Error {imei or ip}: {e}")
    finally:
        conn.close()
        log.info(f"[TCP] Desconectado: {imei or ip}")

def tcp_server():
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((TCP_HOST, TCP_PORT))
    srv.listen(50)
    log.info(f"[TCP] Escuchando en {TCP_HOST}:{TCP_PORT}")
    while True:
        try:
            conn, addr = srv.accept()
            threading.Thread(target=handle_device, args=(conn, addr), daemon=True).start()
        except Exception as e:
            log.error(f"[TCP] Accept error: {e}")

# ==============================================================================
#  DATA MANAGER (acceso a BD para Flask)
# ==============================================================================
class DataManager:
    def __init__(self, db_path):
        self.db_path = db_path
        self.has_flags_column = True

    def _parse_ts(self, ts):
        if not isinstance(ts, str): return datetime.now()
        if 'T' in ts:
            return datetime.fromisoformat(ts.replace('Z',''))
        for fmt in ('%Y-%m-%d %H:%M:%S.%f','%Y-%m-%d %H:%M:%S'):
            try: return datetime.strptime(ts, fmt)
            except ValueError: pass
        return datetime.now()

    def interpret_flags(self, v):
        if v is None: return []
        try: v = int(v)
        except: return []
        if v == 0: return ['Reset']
        m = {1:'Impacto',2:'Light',4:'Bateria',8:'Timer',16:'Pulsador'}
        return sorted(l for b,l in m.items() if v&b)

    def _q(self, sql, params=()):
        conn = sqlite3.connect(self.db_path)
        c = conn.cursor(); c.execute(sql, params)
        rows = c.fetchall(); conn.close(); return rows

    def _run(self, sql, params=()):
        conn = sqlite3.connect(self.db_path)
        conn.execute(sql, params); conn.commit(); conn.close()

    def get_all_devices(self):
        imeis = [r[0] for r in self._q(
            "SELECT DISTINCT imei FROM positions WHERE imei IS NOT NULL AND imei!='' ORDER BY imei")]
        return [self._device_summary(i) for i in imeis]

    def _device_summary(self, imei):
        rows = self._q(
            "SELECT timestamp,battery,temperature,illuminance,flags,latitude,longitude,pos_type "
            "FROM positions WHERE imei=? ORDER BY timestamp DESC LIMIT 1", (imei,))
        count = self._q("SELECT COUNT(*) FROM positions WHERE imei=?", (imei,))[0][0]
        if not rows:
            return dict(imei=imei, last_seen=None, is_online=False, packet_count=count,
                        battery=None, temperature=None, illuminance=None,
                        last_flag=None, last_flag_interpreted=[],
                        last_lat=None, last_lon=None, last_pos_type=None)
        r = rows[0]
        last   = self._parse_ts(r[0])
        online = (datetime.now() - last).total_seconds() < 300
        return dict(imei=imei, last_seen=last.isoformat(), is_online=online,
                    packet_count=count, battery=r[1], temperature=r[2],
                    illuminance=r[3], last_flag=r[4],
                    last_flag_interpreted=self.interpret_flags(r[4]),
                    last_lat=r[5], last_lon=r[6], last_pos_type=r[7])

    def get_time_series(self, imei, start=None, end=None, limit=1000):
        q = ("SELECT timestamp,battery,temperature,illuminance,humidity,co2,flags,"
             "ble_temp,ble_hum,ble_batt,ble_idx "
             "FROM positions WHERE imei=?")
        p = [imei]
        if start: q += " AND DATE(timestamp)>=?"; p.append(start)
        if end:   q += " AND DATE(timestamp)<=?"; p.append(end)
        q += " ORDER BY timestamp ASC"
        if limit: q += " LIMIT ?"; p.append(limit)
        rows = self._q(q, p)
        out = dict(
            timestamps=[], battery=[], temperature=[], illuminance=[],
            humidity=[], co2=[], flags=[], flags_interpreted=[],
            ble_temp=[], ble_hum=[], ble_batt=[], ble_idx=[]
        )
        for r in rows:
            try:
                out['timestamps'].append(self._parse_ts(r[0]).isoformat())
                for i, k in enumerate(['battery','temperature','illuminance',
                                        'humidity','co2'], 1):
                    out[k].append(r[i])
                out['flags'].append(r[6])
                out['flags_interpreted'].append(self.interpret_flags(r[6]))
                out['ble_temp'].append(r[7])
                out['ble_hum'].append(r[8])
                out['ble_batt'].append(r[9])
                out['ble_idx'].append(r[10])
            except Exception as e:
                log.warning(f"[DB] row: {e}")
        return out

    def get_positions(self, imei, start=None, end=None, limit=2000):
        """Posiciones GPS+LBS para el mapa."""
        q = """SELECT timestamp,pos_type,latitude,longitude,altitude,speed,course,satellites,
                      mcc,mnc,lac,cell_id,rxlev,lbs_lat,lbs_lon,lbs_accuracy
               FROM positions WHERE imei=?
               AND (latitude IS NOT NULL OR lbs_lat IS NOT NULL)"""
        p = [imei]
        if start: q += " AND DATE(timestamp)>=?"; p.append(start)
        if end:   q += " AND DATE(timestamp)<=?"; p.append(end)
        q += " ORDER BY timestamp ASC"
        if limit: q += " LIMIT ?"; p.append(limit)
        rows = self._q(q, p)
        points = []
        for r in rows:
            ts, ptype = r[0], r[1]
            lat, lon  = r[2], r[3]
            acc = None
            if lat is None and r[13] is not None:
                lat, lon, acc = r[13], r[14], r[15]
                ptype = 'lbs'
            if lat is None: continue
            points.append({
                'ts': self._parse_ts(ts).isoformat(),
                'type': ptype or 'unknown',
                'lat': lat, 'lon': lon,
                'altitude': r[4], 'speed': r[5],
                'course': r[6], 'satellites': r[7],
                'mcc': r[8], 'mnc': r[9], 'lac': r[10],
                'cell_id': r[11], 'rxlev': r[12],
                'accuracy': acc or r[15],
            })
        return points

    def get_accelerometer(self, imei, start=None, end=None, limit=500):
        q = "SELECT timestamp,accel_x,accel_y,accel_z,motion_detected FROM accelerometer_readings WHERE imei=?"
        p = [imei]
        if start: q += " AND DATE(timestamp)>=?"; p.append(start)
        if end:   q += " AND DATE(timestamp)<=?"; p.append(end)
        q += " ORDER BY timestamp ASC"
        if limit: q += " LIMIT ?"; p.append(limit)
        rows = self._q(q, p)
        out  = dict(timestamps=[],accel_x=[],accel_y=[],accel_z=[],motion_detected=[])
        for r in rows:
            try:
                out['timestamps'].append(self._parse_ts(r[0]).isoformat())
                for i,k in enumerate(['accel_x','accel_y','accel_z'],1): out[k].append(r[i])
                out['motion_detected'].append(bool(r[4]) if r[4] else False)
            except: pass
        return out

    def get_statistics(self, imei, start=None, end=None):
        import numpy as np
        data  = self.get_time_series(imei, start, end, limit=None)
        accel = self.get_accelerometer(imei, start, end, limit=None)
        stats = {}
        def _c(vals, key):
            v = [x for x in vals if x is not None]
            if v: stats[key] = dict(min=min(v),max=max(v),avg=float(np.mean(v)),current=v[-1],count=len(v))
        _c(data['battery'],'battery'); _c(data['temperature'],'temperature')
        _c(data['illuminance'],'illuminance'); _c(data['humidity'],'humidity'); _c(data['co2'],'co2')
        ax=[x for x in accel['accel_x'] if x is not None]
        ay=[x for x in accel['accel_y'] if x is not None]
        az=[x for x in accel['accel_z'] if x is not None]
        if ax:
            def _a(v): return dict(min=min(v),max=max(v),avg=float(np.mean(v)),current=v[-1],count=len(v))
            stats['accelerometer']=dict(x=_a(ax),y=_a(ay),z=_a(az),motion_detected_count=sum(accel['motion_detected']))
        fv=[f for f in data['flags'] if f is not None]
        if fv:
            fc={}
            for f in fv:
                for r in self.interpret_flags(f): fc[r]=fc.get(r,0)+1
            stats['flags']=dict(total=len(fv),reasons_count=fc,unique_values=len(set(fv)))
        return stats

# ==============================================================================
#  INICIALIZACION
# ==============================================================================
migrate_db()
db = DataManager(DB_PATH)


# ==============================================================================
#  GESTION DE CLIENTES
# ==============================================================================
import json as _json
import secrets as _secrets
import time as _time

ADMIN_PASS_HASH = os.environ.get(
    'ADMIN_PASS_HASH',
    'fd0b2a48664bff8a6ac7f30cd12a41dd18e2ab6c55b3597b36c50c4ebea17b29'
)  # SHA-256 de 'dataprime2024' = fd0b2a48664bff8a... — cambia con: export ADMIN_PASS_HASH=$(echo -n tupass | sha256sum)

# Sesiones activas: token -> {client_id, expires}
_sessions = {}

def _sha256(text):
    return hashlib.sha256(text.encode()).hexdigest()

def _db_get_clients():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT id,company,password,color,primary_color,accent_color,ble1,ble2,imeis,features FROM clients ORDER BY company")
    rows = c.fetchall()
    conn.close()
    result = []
    for r in rows:
        result.append({
            'id': r[0], 'company': r[1], 'password': r[2],
            'color': r[3], 'primaryColor': r[4], 'accentColor': r[5],
            'ble1': bool(r[6]), 'ble2': bool(r[7]),
            'imeis':    _json.loads(r[8] or '[]'),
            'features': _json.loads(r[9] or '{}'),
        })
    return result

def _db_get_client(client_id):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT id,company,password,color,primary_color,accent_color,ble1,ble2,imeis,features FROM clients WHERE id=?", (client_id,))
    r = c.fetchone()
    conn.close()
    if not r: return None
    return {
        'id': r[0], 'company': r[1], 'password': r[2],
        'color': r[3], 'primaryColor': r[4], 'accentColor': r[5],
        'ble1': bool(r[6]), 'ble2': bool(r[7]),
        'imeis':    _json.loads(r[8] or '[]'),
        'features': _json.loads(r[9] or '{}'),
    }

def _db_upsert_client(data):
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""INSERT OR REPLACE INTO clients
        (id,company,password,color,primary_color,accent_color,ble1,ble2,imeis,features,created_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?)""", (
        data['id'], data['company'], data['password'],
        data.get('color','#0077B6'),
        data.get('primaryColor', data.get('color','#0077B6')),
        data.get('accentColor','#00B4D8'),
        1 if data.get('ble1', True) else 0,
        1 if data.get('ble2', True) else 0,
        _json.dumps(data.get('imeis', [])),
        _json.dumps(data.get('features', {})),
        data.get('created_at', _time.strftime('%Y-%m-%dT%H:%M:%S'))
    ))
    conn.commit()
    conn.close()

def _db_delete_client(client_id):
    conn = sqlite3.connect(DB_PATH)
    conn.execute("DELETE FROM clients WHERE id=?", (client_id,))
    conn.commit()
    conn.close()

def _verify_admin(req):
    """Verifica token de admin en header X-Admin-Token."""
    token = req.headers.get('X-Admin-Token','')
    if not token: return False
    session = _sessions.get(token)
    if not session: return False
    if session.get('type') != 'admin': return False
    if session.get('expires', 0) < _time.time(): 
        _sessions.pop(token, None)
        return False
    return True

def _verify_client_session(req):
    """Verifica token de cliente, retorna client_id o None."""
    token = req.headers.get('X-Client-Token','')
    if not token: return None
    session = _sessions.get(token)
    if not session: return None
    if session.get('type') != 'client': return None
    if session.get('expires', 0) < _time.time():
        _sessions.pop(token, None)
        return None
    return session.get('client_id')

# ==============================================================================
#  RUTAS FLASK
# ==============================================================================
@app.route('/')
def login():
    p = os.path.join(BASE_DIR,'login.html')
    return send_file(p) if os.path.exists(p) else ("login.html no encontrado",404)

@app.route('/dashboard')
def dashboard():
    p = os.path.join(BASE_DIR,'dashboard.html')
    return send_file(p) if os.path.exists(p) else ("dashboard.html no encontrado",404)

@app.route('/app')
def main_app():
    p = os.path.join(BASE_DIR,'app.html')
    return send_file(p) if os.path.exists(p) else ("app.html no encontrado",404)

@app.route('/<path:filename>')
def static_files(filename):
    if filename.startswith('api/'): abort(404)
    full = os.path.join(BASE_DIR, filename)
    if not os.path.abspath(full).startswith(os.path.abspath(BASE_DIR)): abort(403)
    return send_file(full) if (os.path.exists(full) and os.path.isfile(full)) else abort(404)

@app.route('/api/devices')
def api_devices():
    try:    return jsonify(db.get_all_devices())
    except Exception as e: log.error(e); return jsonify([])

@app.route('/api/device/<imei>/data')
def api_device_data(imei):
    try:    return jsonify(db.get_time_series(imei, request.args.get('start_date'), request.args.get('end_date')))
    except Exception as e: log.error(e); return jsonify({})

@app.route('/api/device/<imei>/accelerometer')
def api_device_accel(imei):
    try:    return jsonify(db.get_accelerometer(imei, request.args.get('start_date'), request.args.get('end_date')))
    except Exception as e: log.error(e); return jsonify({})

@app.route('/api/device/<imei>/stats')
def api_device_stats(imei):
    try:    return jsonify(db.get_statistics(imei, request.args.get('start_date'), request.args.get('end_date')))
    except Exception as e: log.error(e); return jsonify({})

@app.route('/api/device/<imei>/positions')
def api_device_positions(imei):
    """Puntos GPS+LBS para trazar la ruta en el mapa."""
    try:
        limit = min(int(request.args.get('limit',2000)),5000)
        return jsonify(db.get_positions(imei, request.args.get('start_date'), request.args.get('end_date'), limit))
    except Exception as e: log.error(e); return jsonify([])

@app.route('/api/device/<imei>/lbs_resolve')
def api_lbs_resolve(imei):
    """Retroalimenta resoluciones LBS pendientes para registros historicos."""
    try:
        rows = db._q("""SELECT id,mcc,mnc,lac,cell_id FROM positions
            WHERE imei=? AND mcc IS NOT NULL AND lbs_lat IS NULL AND latitude IS NULL LIMIT 100""", (imei,))
        resolved = 0
        for row_id, mcc, mnc, lac, cell_id in rows:
            lat, lon, acc = lbs_to_coords(mcc, mnc, lac, cell_id)
            if lat:
                db._run("UPDATE positions SET lbs_lat=?,lbs_lon=?,lbs_accuracy=? WHERE id=?",
                        (lat, lon, acc, row_id))
                resolved += 1
        return jsonify({'resolved': resolved, 'pending': len(rows)-resolved})
    except Exception as e: log.error(e); return jsonify({'error':str(e)})


# ── Autenticacion ─────────────────────────────────────────────────────────────

@app.route('/api/login', methods=['POST'])
def api_login():
    """Login de cliente. Body: {company, password}
    Retorna token de sesion valido 24h."""
    try:
        data     = request.get_json(force=True)
        company  = (data.get('company') or '').strip().lower()
        password = (data.get('password') or '')
        clients  = _db_get_clients()
        match    = next((c for c in clients
                         if c['company'].lower() == company
                         and c['password'] == password), None)
        if not match:
            return jsonify({'error': 'Credenciales incorrectas'}), 401
        token = _secrets.token_hex(32)
        _sessions[token] = {
            'type': 'client', 'client_id': match['id'],
            'expires': _time.time() + 86400  # 24h
        }
        profile = dict(match)
        profile.pop('password', None)
        log.info(f"[AUTH] Login cliente: {match['company']}")
        return jsonify({'token': token, 'profile': profile})
    except Exception as e:
        log.error(f"[AUTH] login error: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/api/admin/login', methods=['POST'])
def api_admin_login():
    """Login de administrador. Body: {password}"""
    try:
        data = request.get_json(force=True)
        pwd  = data.get('password','')
        if _sha256(pwd) != ADMIN_PASS_HASH:
            return jsonify({'error': 'Password de administrador incorrecto'}), 401
        token = _secrets.token_hex(32)
        _sessions[token] = {
            'type': 'admin',
            'expires': _time.time() + 7200  # 2h
        }
        log.info("[AUTH] Admin login OK")
        return jsonify({'token': token})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/logout', methods=['POST'])
def api_logout():
    token = request.headers.get('X-Admin-Token') or request.headers.get('X-Client-Token','')
    _sessions.pop(token, None)
    return jsonify({'ok': True})

# ── Gestion de clientes (solo admin) ─────────────────────────────────────────

@app.route('/api/clients', methods=['GET'])
def api_clients_get():
    """Lista todos los clientes (sin passwords)."""
    if not _verify_admin(request):
        return jsonify({'error': 'No autorizado'}), 401
    clients = _db_get_clients()
    for c in clients: c.pop('password', None)
    return jsonify(clients)

@app.route('/api/clients', methods=['POST'])
def api_clients_create():
    """Crea un nuevo cliente."""
    if not _verify_admin(request):
        return jsonify({'error': 'No autorizado'}), 401
    try:
        data = request.get_json(force=True)
        if not data.get('company') or not data.get('password'):
            return jsonify({'error': 'company y password son obligatorios'}), 400
        existing = _db_get_clients()
        if any(c['company'].lower() == data['company'].lower() for c in existing):
            return jsonify({'error': 'Ya existe un cliente con ese nombre'}), 409
        data['id'] = data.get('id') or _secrets.token_hex(8)
        data['created_at'] = _time.strftime('%Y-%m-%dT%H:%M:%S')
        _db_upsert_client(data)
        log.info(f"[CLIENTS] Creado: {data['company']}")
        return jsonify({'ok': True, 'id': data['id']})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/clients/<client_id>', methods=['PUT'])
def api_clients_update(client_id):
    """Actualiza un cliente existente."""
    if not _verify_admin(request):
        return jsonify({'error': 'No autorizado'}), 401
    try:
        data = request.get_json(force=True)
        data['id'] = client_id
        _db_upsert_client(data)
        log.info(f"[CLIENTS] Actualizado: {client_id}")
        return jsonify({'ok': True})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/clients/<client_id>', methods=['DELETE'])
def api_clients_delete(client_id):
    """Elimina un cliente."""
    if not _verify_admin(request):
        return jsonify({'error': 'No autorizado'}), 401
    try:
        _db_delete_client(client_id)
        log.info(f"[CLIENTS] Eliminado: {client_id}")
        return jsonify({'ok': True})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/clients/<client_id>/imeis', methods=['PATCH'])
def api_client_add_imei(client_id):
    """Anade o elimina IMEIs de un cliente.
    Body: {add: ['imei1'], remove: ['imei2']}"""
    if not _verify_admin(request):
        # Permitir que el propio cliente gestione sus IMEIs si tiene token valido
        cid = _verify_client_session(request)
        if cid != client_id:
            return jsonify({'error': 'No autorizado'}), 401
    try:
        data    = request.get_json(force=True)
        client  = _db_get_client(client_id)
        if not client:
            return jsonify({'error': 'Cliente no encontrado'}), 404
        imeis   = set(client['imeis'])
        for i in (data.get('add') or []):
            imeis.add(i.strip())
        for i in (data.get('remove') or []):
            imeis.discard(i.strip())
        client['imeis'] = sorted(imeis)
        _db_upsert_client(client)
        log.info(f"[CLIENTS] IMEIs actualizados para {client_id}: {client['imeis']}")
        return jsonify({'ok': True, 'imeis': client['imeis']})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/migrate_localStorage', methods=['POST'])
def api_migrate_localstorage():
    """Importa clientes desde localStorage del navegador.
    Body: [{id, company, password, color, imeis, features, ...}]
    Solo admin puede hacer esto."""
    if not _verify_admin(request):
        return jsonify({'error': 'No autorizado'}), 401
    try:
        clients_data = request.get_json(force=True)
        if not isinstance(clients_data, list):
            return jsonify({'error': 'Se esperaba una lista de clientes'}), 400
        imported = 0
        skipped  = 0
        for c in clients_data:
            if not c.get('company'): continue
            existing = _db_get_client(c.get('id',''))
            if existing:
                skipped += 1
                continue
            if not c.get('id'):
                c['id'] = _secrets.token_hex(8)
            _db_upsert_client(c)
            imported += 1
        log.info(f"[MIGRATE] Importados {imported} clientes, {skipped} omitidos")
        return jsonify({'imported': imported, 'skipped': skipped})
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/api/health')
def api_health():
    return jsonify({"status":"ok","port":WEB_PORT,"tcp_port":TCP_PORT})

# ==============================================================================
#  ENTRY POINT
# ==============================================================================
if __name__ == '__main__':
    threading.Thread(target=tcp_server, daemon=True).start()
    print(f"""
+--------------------------------------------------------------+
|      DataPrime Device Manager  v3.0  (GPS + LBS + Mapa)     |
+--------------------------------------------------------------+
|  BD      : {DB_PATH:<50}|
|  Dir     : {BASE_DIR:<50}|
+--------------------------------------------------------------+
|  HTTP    : http://0.0.0.0:{WEB_PORT:<36}|
|  TCP     : 0.0.0.0:{TCP_PORT:<42}|
+--------------------------------------------------------------+
|  API nueva:                                                  |
|    GET /api/device/<imei>/positions   <- GPS+LBS             |
|    GET /api/device/<imei>/lbs_resolve <- resolver LBS        |
+--------------------------------------------------------------+
|  LBS : {'OpenCelliD (token OK)' if OPENCELLID_TOKEN else 'Mozilla Location Service (gratuito, sin token)':<50}|
+--------------------------------------------------------------+
""")
    app.run(host=WEB_HOST, port=WEB_PORT, debug=False, threaded=True)
