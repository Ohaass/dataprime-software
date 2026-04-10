#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
DataPrime Device Manager — Servidor Flask
==========================================
Arquitectura refactorizada:

  device_manager.py   ← este archivo (solo Python/Flask)
  dashboard.html      ← pantalla de inicio con escenario visual
  app.html            ← aplicación principal (ex HTML_TEMPLATE)

Rutas:
  GET  /                        → dashboard.html  (pantalla de inicio)
  GET  /app                     → app.html        (aplicación completa)
  GET  /app?tab=<nombre>        → app.html abriendo pestaña concreta
  GET  /api/devices             → JSON lista de dispositivos
  GET  /api/device/<imei>/data  → JSON series temporales
  GET  /api/device/<imei>/accelerometer
  GET  /api/device/<imei>/stats

  Pestañas válidas para ?tab=:
    overview | charts | accelerometer | statistics | config
  Sub-pestañas de config válidas para ?subtab=:
    sistema | red | modem | sensores | accel | diag

Instalación:
    pip install flask numpy

Uso:
    python device_manager.py

  Coloca dashboard.html y app.html en la misma carpeta que este archivo.
  También las imágenes: HP6r1_63.png, ble_60.png, sonda_62.png, truck.png
"""

import os
import sqlite3
from datetime import datetime, timedelta
import numpy as np
from flask import Flask, send_file, jsonify, request, abort

# ══════════════════════════════════════════════════════════════════════════════
#  CONFIGURACIÓN
# ══════════════════════════════════════════════════════════════════════════════
WEB_HOST  = '0.0.0.0'
WEB_PORT  = 8082
DB_PATH   = 'basedatos.db'

# Carpeta donde residen los archivos HTML e imágenes
# Por defecto: misma carpeta que este script
BASE_DIR  = os.path.dirname(os.path.abspath(__file__))

# ══════════════════════════════════════════════════════════════════════════════
#  APLICACIÓN FLASK
# ══════════════════════════════════════════════════════════════════════════════
app = Flask(__name__)


# ══════════════════════════════════════════════════════════════════════════════
#  CLASE DE ACCESO A LA BASE DE DATOS
# ══════════════════════════════════════════════════════════════════════════════
class DataManager:
    def __init__(self, db_path):
        self.db_path = db_path
        self.has_flags_column = False
        self._check_structure()

    # ──────────────────────────────────────────────────────────────────────────
    def _check_structure(self):
        try:
            conn   = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            cursor.execute("PRAGMA table_info(positions)")
            cols = [c[1] for c in cursor.fetchall()]
            self.has_flags_column = 'flags' in cols
            print(f"[DB] Columnas en positions: {cols}")
            print(f"[DB] flags column: {self.has_flags_column}")
            conn.close()
        except Exception as exc:
            print(f"[DB] Error al verificar estructura: {exc}")

    # ──────────────────────────────────────────────────────────────────────────
    def interpret_flags(self, flag_value):
        if flag_value is None:
            return []
        try:
            v = int(flag_value)
        except Exception:
            return []
        if v == 0x00:
            return ["Reset"]
        flag_map = {0x01: "Impacto", 0x02: "Light", 0x04: "Batería",
                    0x08: "Timer",   0x10: "Pulsador"}
        return sorted(r for bit, r in flag_map.items() if v & bit)

    # ──────────────────────────────────────────────────────────────────────────
    def _parse_ts(self, ts):
        if isinstance(ts, str):
            if 'T' in ts:
                return datetime.fromisoformat(ts.replace('Z', '+00:00'))
            for fmt in ('%Y-%m-%d %H:%M:%S.%f', '%Y-%m-%d %H:%M:%S'):
                try:
                    return datetime.strptime(ts, fmt)
                except ValueError:
                    pass
        return datetime.now()

    # ──────────────────────────────────────────────────────────────────────────
    def get_all_devices(self):
        try:
            conn   = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            cursor.execute(
                "SELECT DISTINCT imei FROM positions "
                "WHERE imei IS NOT NULL AND imei != '' ORDER BY imei")
            imeis = [r[0] for r in cursor.fetchall()]
            conn.close()
            return [self._device_summary(i) for i in imeis]
        except Exception as exc:
            print(f"[DB] get_all_devices: {exc}")
            return []

    def _device_summary(self, imei):
        try:
            conn   = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            if self.has_flags_column:
                cursor.execute(
                    "SELECT timestamp, battery, temperature, illuminance, flags "
                    "FROM positions WHERE imei=? ORDER BY timestamp DESC LIMIT 1",
                    (imei,))
            else:
                cursor.execute(
                    "SELECT timestamp, battery, temperature, illuminance "
                    "FROM positions WHERE imei=? ORDER BY timestamp DESC LIMIT 1",
                    (imei,))
            row = cursor.fetchone()
            cursor.execute("SELECT COUNT(*) FROM positions WHERE imei=?", (imei,))
            count = cursor.fetchone()[0]
            conn.close()

            if row:
                last   = self._parse_ts(row[0])
                online = (datetime.now() - last).total_seconds() < 300
                return dict(
                    imei=imei,
                    last_seen=last.isoformat(),
                    is_online=online,
                    packet_count=count,
                    battery=row[1],
                    temperature=row[2],
                    illuminance=row[3],
                    last_flag=row[4] if self.has_flags_column and len(row) > 4 else None,
                    last_flag_interpreted=(
                        self.interpret_flags(row[4])
                        if self.has_flags_column and len(row) > 4 else []))
            return dict(imei=imei, last_seen=None, is_online=False,
                        packet_count=count, battery=None, temperature=None,
                        illuminance=None, last_flag=None, last_flag_interpreted=[])
        except Exception as exc:
            print(f"[DB] _device_summary {imei}: {exc}")
            return dict(imei=imei, last_seen=None, is_online=False,
                        packet_count=0, battery=None, temperature=None,
                        illuminance=None, last_flag=None, last_flag_interpreted=[])

    # ──────────────────────────────────────────────────────────────────────────
    def get_time_series(self, imei, start=None, end=None, limit=1000):
        try:
            conn   = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            cols   = "timestamp, battery, temperature, illuminance, humidity, co2"
            if self.has_flags_column:
                cols += ", flags"
            q      = f"SELECT {cols} FROM positions WHERE imei=?"
            params = [imei]
            if start:
                q += " AND DATE(timestamp)>=?"; params.append(start)
            if end:
                q += " AND DATE(timestamp)<=?"; params.append(end)
            q += " ORDER BY timestamp ASC"
            if limit:
                q += " LIMIT ?"; params.append(limit)
            cursor.execute(q, params)
            rows = cursor.fetchall()
            conn.close()

            out = dict(timestamps=[], battery=[], temperature=[],
                       illuminance=[], humidity=[], co2=[],
                       flags=[], flags_interpreted=[])
            for r in rows:
                try:
                    out['timestamps'].append(self._parse_ts(r[0]).isoformat())
                    out['battery'].append(r[1] if r[1] is not None else None)
                    out['temperature'].append(r[2] if r[2] is not None else None)
                    out['illuminance'].append(r[3] if r[3] is not None else None)
                    out['humidity'].append(r[4] if r[4] is not None else None)
                    out['co2'].append(r[5] if r[5] is not None else None)
                    fv = r[6] if self.has_flags_column and len(r) > 6 else None
                    out['flags'].append(fv)
                    out['flags_interpreted'].append(self.interpret_flags(fv))
                except Exception as exc:
                    print(f"[DB] row error: {exc}")
            return out
        except Exception as exc:
            print(f"[DB] get_time_series {imei}: {exc}")
            return dict(timestamps=[], battery=[], temperature=[],
                        illuminance=[], humidity=[], co2=[],
                        flags=[], flags_interpreted=[])

    # ──────────────────────────────────────────────────────────────────────────
    def get_accelerometer(self, imei, start=None, end=None, limit=500):
        try:
            conn   = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            q      = ("SELECT timestamp, accel_x, accel_y, accel_z, motion_detected "
                      "FROM accelerometer_readings WHERE imei=?")
            params = [imei]
            if start:
                q += " AND DATE(timestamp)>=?"; params.append(start)
            if end:
                q += " AND DATE(timestamp)<=?"; params.append(end)
            q += " ORDER BY timestamp ASC"
            if limit:
                q += " LIMIT ?"; params.append(limit)
            cursor.execute(q, params)
            rows = cursor.fetchall()
            conn.close()
            out = dict(timestamps=[], accel_x=[], accel_y=[],
                       accel_z=[], motion_detected=[])
            for r in rows:
                try:
                    out['timestamps'].append(self._parse_ts(r[0]).isoformat())
                    out['accel_x'].append(r[1])
                    out['accel_y'].append(r[2])
                    out['accel_z'].append(r[3])
                    out['motion_detected'].append(bool(r[4]) if r[4] else False)
                except Exception:
                    pass
            return out
        except Exception as exc:
            print(f"[DB] get_accelerometer {imei}: {exc}")
            return dict(timestamps=[], accel_x=[], accel_y=[],
                        accel_z=[], motion_detected=[])

    # ──────────────────────────────────────────────────────────────────────────
    def get_statistics(self, imei, start=None, end=None):
        data  = self.get_time_series(imei, start, end, limit=None)
        accel = self.get_accelerometer(imei, start, end, limit=None)
        stats = {}

        def _calc(values, key):
            v = [x for x in values if x is not None]
            if v:
                stats[key] = dict(
                    min=min(v), max=max(v),
                    avg=float(np.mean(v)),
                    current=v[-1], count=len(v))

        _calc(data['battery'],     'battery')
        _calc(data['temperature'], 'temperature')
        _calc(data['illuminance'], 'illuminance')
        _calc(data['humidity'],    'humidity')
        _calc(data['co2'],         'co2')

        ax = [x for x in accel['accel_x'] if x is not None]
        ay = [x for x in accel['accel_y'] if x is not None]
        az = [x for x in accel['accel_z'] if x is not None]
        if ax:
            def _a(v):
                return dict(min=min(v), max=max(v),
                            avg=float(np.mean(v)),
                            current=v[-1], count=len(v))
            stats['accelerometer'] = dict(
                x=_a(ax), y=_a(ay), z=_a(az),
                motion_detected_count=sum(accel['motion_detected']))

        if self.has_flags_column and data.get('flags'):
            fv = [f for f in data['flags'] if f is not None]
            fc = {}
            for f in fv:
                for r in self.interpret_flags(f):
                    fc[r] = fc.get(r, 0) + 1
            if fc:
                stats['flags'] = dict(total=len(fv), reasons_count=fc,
                                      unique_values=len(set(fv)))
        return stats


# ══════════════════════════════════════════════════════════════════════════════
#  INICIALIZACIÓN
# ══════════════════════════════════════════════════════════════════════════════
db = DataManager(DB_PATH)


# ══════════════════════════════════════════════════════════════════════════════
#  RUTAS FLASK
# ══════════════════════════════════════════════════════════════════════════════

# ── Pantallas HTML ────────────────────────────────────────────────────────────

@app.route('/')
def login():
    """Pantalla de login — login.html"""
    path = os.path.join(BASE_DIR, 'login.html')
    if not os.path.exists(path):
        return ("<h2>login.html no encontrado.</h2>"
                "<p>Coloca <code>login.html</code> junto a este script.</p>"), 404
    return send_file(path)


@app.route('/dashboard')
def dashboard():
    """Dashboard principal — dashboard.html (acceso tras login)"""
    path = os.path.join(BASE_DIR, 'dashboard.html')
    if not os.path.exists(path):
        return ("<h2>dashboard.html no encontrado.</h2>"
                "<p>Coloca <code>dashboard.html</code> junto a este script.</p>"), 404
    return send_file(path)


@app.route('/app')
def main_app():
    """Aplicación principal — app.html
    Parámetros opcionales en query-string:
      ?tab=overview|charts|accelerometer|statistics|config
      ?subtab=sistema|red|modem|sensores|accel|diag   (solo cuando tab=config)
      ?imei=<IMEI>   pre-selecciona un dispositivo
    """
    path = os.path.join(BASE_DIR, 'app.html')
    if not os.path.exists(path):
        return ("<h2>app.html no encontrado.</h2>"
                "<p>Coloca <code>app.html</code> junto a este script.</p>"), 404
    return send_file(path)


# ── Archivos estáticos (imágenes, CSS externos, etc.) ────────────────────────
# NOTA: esta ruta sólo actúa si la URL no empieza por /api/ ni /app
# Flask evalúa rutas específicas primero, por lo que /api/* nunca llega aquí.
@app.route('/<path:filename>')
def static_files(filename):
    # Rechazar explícitamente cualquier intento de acceder a /api/* por esta ruta
    if filename.startswith('api/'):
        abort(404)
    full = os.path.join(BASE_DIR, filename)
    # Evitar path traversal (e.g. "../../etc/passwd")
    if not os.path.abspath(full).startswith(os.path.abspath(BASE_DIR)):
        abort(403)
    if os.path.exists(full) and os.path.isfile(full):
        return send_file(full)
    abort(404)


# ── API de datos ──────────────────────────────────────────────────────────────

@app.route('/api/devices')
def api_devices():
    """Lista todos los dispositivos con resumen de último dato."""
    try:
        return jsonify(db.get_all_devices())
    except Exception as exc:
        print(f"[API] /api/devices: {exc}")
        return jsonify([])


@app.route('/api/device/<imei>/data')
def api_device_data(imei):
    """Series temporales de un dispositivo.
    Query params: start_date=YYYY-MM-DD, end_date=YYYY-MM-DD
    """
    try:
        start = request.args.get('start_date')
        end   = request.args.get('end_date')
        return jsonify(db.get_time_series(imei, start, end))
    except Exception as exc:
        print(f"[API] /api/device/{imei}/data: {exc}")
        return jsonify({})


@app.route('/api/device/<imei>/accelerometer')
def api_device_accel(imei):
    """Lecturas del acelerómetro.
    Query params: start_date=YYYY-MM-DD, end_date=YYYY-MM-DD
    """
    try:
        start = request.args.get('start_date')
        end   = request.args.get('end_date')
        return jsonify(db.get_accelerometer(imei, start, end))
    except Exception as exc:
        print(f"[API] /api/device/{imei}/accelerometer: {exc}")
        return jsonify({})


@app.route('/api/device/<imei>/stats')
def api_device_stats(imei):
    """Estadísticas calculadas (min/max/avg/…).
    Query params: start_date=YYYY-MM-DD, end_date=YYYY-MM-DD
    """
    try:
        start = request.args.get('start_date')
        end   = request.args.get('end_date')
        return jsonify(db.get_statistics(imei, start, end))
    except Exception as exc:
        print(f"[API] /api/device/{imei}/stats: {exc}")
        return jsonify({})


# ── Health-check (útil para el pill "Servidor conectado" del dashboard) ───────
@app.route('/api/health')
def api_health():
    """Retorna {"status":"ok"} — usado por el dashboard para comprobar conectividad."""
    return jsonify({"status": "ok", "port": WEB_PORT})


# ══════════════════════════════════════════════════════════════════════════════
#  ENTRY POINT
# ══════════════════════════════════════════════════════════════════════════════
if __name__ == '__main__':
    print(f"""
╔══════════════════════════════════════════════════════════════╗
║         DataPrime Device Manager  —  v2.0 (refactored)      ║
╠══════════════════════════════════════════════════════════════╣
║  Base de datos  : {DB_PATH:<42}║
║  Directorio     : {BASE_DIR:<42}║
╠══════════════════════════════════════════════════════════════╣
║  Rutas activas:                                              ║
║    GET  /                  → login.html    (acceso)          ║
║    GET  /dashboard         → dashboard.html (post-login)     ║
║    GET  /app               → app.html  (aplicación)          ║
║    GET  /app?tab=config    → app.html  abre pestaña config   ║
║    GET  /api/devices       → JSON dispositivos               ║
║    GET  /api/device/<imei>/data                              ║
║    GET  /api/device/<imei>/accelerometer                     ║
║    GET  /api/device/<imei>/stats                             ║
║    GET  /api/health        → {"status":"ok"}                 ║
╠══════════════════════════════════════════════════════════════╣
║  Servidor:  http://0.0.0.0:{WEB_PORT:<33}║
║  NOTA: Web Serial API requiere HTTPS o localhost             ║
║        Usa Chrome 89+ / Edge 79+                             ║
╚══════════════════════════════════════════════════════════════╝
""")
    app.run(host=WEB_HOST, port=WEB_PORT, debug=False, threaded=True)
