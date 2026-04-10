#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Serial Bridge  -  ESP32C3 Device Manager
==========================================
Ejecutar en el PC local donde esta conectado el ESP32C3 por USB-UART.

  ws://localhost:8765   -> WebSocket para el navegador
  http://localhost:8766 -> Health-check / app.html / proxy API

Acceso sin bloqueo PNA de Chrome:
  Abre http://localhost:8766/app  (en lugar de la IP publica)

Instalacion:  pip install pyserial
Uso:          python serial_bridge.py
Variable de entorno opcional:
  BACKEND_URL=http://34.34.168.96:8082  (donde corre device_manager.py)
"""

import asyncio
import base64
import hashlib
import json
import os
import queue
import subprocess
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Optional, Set

try:
    import serial
    import serial.tools.list_ports
except ImportError:
    print("ERROR: pyserial no instalado. Ejecuta:  pip install pyserial")
    sys.exit(1)

# ─────────────────────────────────────────────────────────────────────────────
WS_HOST     = "localhost"
WS_PORT     = 8765
HTTP_PORT   = 8766
WS_MAGIC    = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
BACKEND_URL = os.environ.get("BACKEND_URL", "http://34.34.168.96:8082").rstrip("/")
BASE_DIR    = os.path.dirname(os.path.abspath(__file__))
# ─────────────────────────────────────────────────────────────────────────────

connected_clients: Set = set()
ser: Optional[serial.Serial] = None
rx_queue: "queue.Queue[str]" = queue.Queue()


# ─── HTTP local (puerto 8766): health + app.html + proxy API ────────────────
class HealthHandler(BaseHTTPRequestHandler):
    def _cors(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")

    def _send(self, code: int, ctype: str, body: bytes) -> None:
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self._cors()
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (ConnectionAbortedError, BrokenPipeError, OSError):
            pass

    def do_OPTIONS(self):
        self.send_response(204)
        self._cors()
        self.end_headers()

    def do_GET(self):
        path = self.path.split("?")[0].rstrip("/") or "/"

        # ── /app  →  sirve app.html desde disco (localhost = contexto seguro) ──
        if path in ("/app", "/app.html"):
            fpath = os.path.join(BASE_DIR, "app.html")
            if os.path.exists(fpath):
                with open(fpath, "rb") as f:
                    body = f.read()
                self._send(200, "text/html; charset=utf-8", body)
            else:
                self._send(404, "text/plain", b"app.html no encontrado")
            return

        # ── /api/*  →  proxy al servidor backend (device_manager.py) ──────────
        if path.startswith("/api/"):
            url = BACKEND_URL + self.path  # conserva query string
            try:
                req = urllib.request.Request(
                    url,
                    headers={"Accept": "application/json"},
                )
                with urllib.request.urlopen(req, timeout=10) as resp:
                    body = resp.read()
                self._send(200, "application/json", body)
            except Exception as exc:
                body = json.dumps({"error": str(exc)}).encode()
                self._send(502, "application/json", body)
            return

        # ── /  →  health-check ────────────────────────────────────────────────
        body = json.dumps({
            "status": "ok",
            "ws_port": WS_PORT,
            "app_url": f"http://localhost:{HTTP_PORT}/app",
        }).encode()
        self._send(200, "application/json", body)

    def log_message(self, *args):
        pass


def run_health_server():
    try:
        HTTPServer(("localhost", HTTP_PORT), HealthHandler).serve_forever()
    except OSError as e:
        print(f"[HTTP] Puerto {HTTP_PORT} ocupado: {e}")


# ─── Hilo lector serial ───────────────────────────────────────────────────────
def serial_reader_thread():
    global ser
    buf = b""
    while True:
        if ser and ser.is_open:
            try:
                data = ser.read(256)
                if data:
                    buf += data
                    while True:
                        found = False
                        for sep in (b"\r\n", b"\n", b"\r"):
                            if sep in buf:
                                idx  = buf.index(sep)
                                line = buf[:idx].decode(errors="replace").strip()
                                buf  = buf[idx + len(sep):]
                                if line:
                                    rx_queue.put(line + "\n")
                                found = True
                                break
                        if not found:
                            break
            except serial.SerialException:
                pass
            except Exception:
                pass
        time.sleep(0.02)


# ─── WebSocket minimo (RFC 6455) ──────────────────────────────────────────────
class RawWebSocket:
    """Implementacion minima de WebSocket sobre asyncio StreamReader/Writer."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader = reader
        self.writer = writer
        self.closed = False
        self.remote_address = writer.get_extra_info("peername")

    async def send(self, text: str) -> None:
        if self.closed:
            return
        data = text.encode("utf-8")
        n = len(data)
        frame = bytearray([0x81])          # FIN + opcode text
        if n <= 125:
            frame.append(n)
        elif n <= 65535:
            frame.append(126)
            frame.extend(n.to_bytes(2, "big"))
        else:
            frame.append(127)
            frame.extend(n.to_bytes(8, "big"))
        frame.extend(data)
        try:
            self.writer.write(bytes(frame))
            await self.writer.drain()
        except Exception:
            self.closed = True

    async def recv(self) -> str:
        """Espera el siguiente frame de texto/binario del cliente."""
        while True:
            try:
                header = await self.reader.readexactly(2)
            except (asyncio.IncompleteReadError, ConnectionError, OSError):
                self.closed = True
                raise ConnectionError("connection lost")

            opcode = header[0] & 0x0F
            masked = (header[1] & 0x80) != 0
            plen   = header[1] & 0x7F

            if plen == 126:
                plen = int.from_bytes(await self.reader.readexactly(2), "big")
            elif plen == 127:
                plen = int.from_bytes(await self.reader.readexactly(8), "big")

            mask_key = await self.reader.readexactly(4) if masked else b""
            payload  = bytearray(await self.reader.readexactly(plen))

            if masked:
                for i in range(len(payload)):
                    payload[i] ^= mask_key[i % 4]

            if opcode == 0x8:  # close
                self.closed = True
                try:
                    self.writer.write(b"\x88\x00")
                    await self.writer.drain()
                except Exception:
                    pass
                raise ConnectionError("WebSocket closed by client")

            if opcode == 0x9:  # ping -> pong
                try:
                    self.writer.write(bytes([0x8A, len(payload)]) + bytes(payload))
                    await self.writer.drain()
                except Exception:
                    pass
                continue

            if opcode in (0x1, 0x2):
                return bytes(payload).decode("utf-8", errors="replace")

    def close(self):
        if not self.closed:
            self.closed = True
            try:
                self.writer.write(b"\x88\x00")
            except Exception:
                pass
            try:
                self.writer.close()
            except Exception:
                pass


# ─── Broadcast a todos los clientes ──────────────────────────────────────────
async def broadcast(msg: dict) -> None:
    if not connected_clients:
        return
    text = json.dumps(msg)
    await asyncio.gather(
        *[c.send(text) for c in set(connected_clients)],
        return_exceptions=True,
    )


# ─── Despachador RX (asyncio) ─────────────────────────────────────────────────
async def rx_dispatcher() -> None:
    loop = asyncio.get_event_loop()
    while True:
        try:
            line = await loop.run_in_executor(None, rx_queue.get, True, 0.05)
            await broadcast({"type": "data", "text": line})
        except Exception:
            pass


# ─── Servidor TCP: OPTIONS preflight + WebSocket upgrade ─────────────────────
async def tcp_client_handler(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> None:
    global ser
    peer = writer.get_extra_info("peername")

    # Leer cabeceras HTTP
    try:
        request_line = await asyncio.wait_for(reader.readline(), timeout=5.0)
        hdrs: dict = {}
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=5.0)
            stripped = line.strip()
            if not stripped:
                break
            if b":" in stripped:
                k, _, v = stripped.partition(b":")
                hdrs[k.strip().lower()] = v.strip()
    except (asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError):
        try:
            writer.close()
        except Exception:
            pass
        return

    parts  = request_line.split(b" ")
    method = parts[0].upper() if parts else b""

    # OPTIONS: respuesta preflight para Chrome Private Network Access
    if method == b"OPTIONS":
        writer.write(
            b"HTTP/1.1 204 No Content\r\n"
            b"Access-Control-Allow-Origin: *\r\n"
            b"Access-Control-Allow-Private-Network: true\r\n"
            b"Access-Control-Allow-Methods: GET\r\n"
            b"Access-Control-Allow-Headers: Upgrade, Connection, "
            b"Sec-WebSocket-Key, Sec-WebSocket-Version, "
            b"Access-Control-Request-Private-Network\r\n"
            b"Connection: close\r\n"
            b"Content-Length: 0\r\n\r\n"
        )
        try:
            await writer.drain()
        except Exception:
            pass
        writer.close()
        return

    if method != b"GET":
        writer.write(b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n")
        try:
            await writer.drain()
        except Exception:
            pass
        writer.close()
        return

    # WebSocket handshake (RFC 6455)
    ws_key = hdrs.get(b"sec-websocket-key", b"").decode("ascii", "ignore").strip()
    if not ws_key:
        writer.write(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
        try:
            await writer.drain()
        except Exception:
            pass
        writer.close()
        return

    accept = base64.b64encode(
        hashlib.sha1((ws_key + WS_MAGIC).encode()).digest()
    ).decode()

    try:
        writer.write((
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept}\r\n"
            "Access-Control-Allow-Private-Network: true\r\n"
            "\r\n"
        ).encode())
        await writer.drain()
    except Exception:
        try:
            writer.close()
        except Exception:
            pass
        return

    ws = RawWebSocket(reader, writer)
    connected_clients.add(ws)
    print(f"[WS] Cliente conectado: {peer}")

    try:
        while True:
            raw = await ws.recv()
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue

            mtype = msg.get("type", "")

            if mtype == "list_ports":
                ports = [
                    {"port": p.device, "desc": p.description}
                    for p in serial.tools.list_ports.comports()
                ]
                await ws.send(json.dumps({"type": "ports", "ports": ports}))

            elif mtype == "connect":
                port = msg.get("port", "")
                try:
                    if ser and ser.is_open:
                        ser.close()
                    ser = serial.Serial(
                        port, baudrate=115200, bytesize=8,
                        parity="N", stopbits=1, timeout=0.1,
                    )
                    print(f"[SERIAL] Conectado: {port}  115200 8N1")
                    await broadcast({"type": "connected", "port": port})
                    await broadcast({"type": "data", "text": f"[CONECTADO] {port}  115200 8N1\n"})
                except Exception as exc:
                    print(f"[SERIAL ERROR] {exc}")
                    await ws.send(json.dumps({"type": "error", "text": str(exc)}))

            elif mtype == "disconnect":
                if ser and ser.is_open:
                    ser.close()
                    ser = None
                print("[SERIAL] Desconectado")
                await broadcast({"type": "disconnected"})
                await broadcast({"type": "data", "text": "[DESCONECTADO]\n"})

            elif mtype == "cmd":
                if not (ser and ser.is_open):
                    await ws.send(json.dumps({"type": "error", "text": "Puerto serie no conectado"}))
                    continue
                text = msg.get("text", "").strip()
                if not text:
                    continue
                try:
                    ser.write((text + "\r\n").encode())
                    await broadcast({"type": "data", "text": f">> {text}\n"})
                except Exception as exc:
                    await ws.send(json.dumps({"type": "error", "text": str(exc)}))

    except ConnectionError:
        pass
    except Exception as exc:
        print(f"[WS] Error inesperado con {peer}: {exc}")
    finally:
        connected_clients.discard(ws)
        print(f"[WS] Cliente desconectado: {peer}")


# ─── Liberar puerto si ya está en uso ────────────────────────────────────────
def kill_port_owner(port: int) -> None:
    """Mata cualquier proceso que esté escuchando en *port* (Windows y Linux)."""
    import platform
    killed = []
    if platform.system() == "Windows":
        try:
            out = subprocess.check_output(
                ["netstat", "-ano"],
                stderr=subprocess.DEVNULL, text=True
            )
            for line in out.splitlines():
                if f":{port}" in line and "LISTENING" in line:
                    pid = line.strip().split()[-1]
                    if pid.isdigit() and pid != "0":
                        subprocess.call(
                            ["taskkill", "/PID", pid, "/F"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
                        )
                        killed.append(pid)
        except Exception as exc:
            print(f"[WARN] No se pudo liberar el puerto {port}: {exc}")
    else:  # Linux / macOS
        try:
            out = subprocess.check_output(
                ["lsof", "-ti", f"tcp:{port}"],
                stderr=subprocess.DEVNULL, text=True
            ).strip()
            for pid in out.splitlines():
                if pid.isdigit():
                    subprocess.call(
                        ["kill", "-9", pid],
                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
                    )
                    killed.append(pid)
        except Exception:
            pass
    if killed:
        print(f"[BRIDGE] Instancia anterior (PID {', '.join(killed)}) terminada.")
        time.sleep(0.5)  # dar tiempo al OS para liberar el socket


# ─── Main ─────────────────────────────────────────────────────────────────────
async def main() -> None:
    kill_port_owner(WS_PORT)
    threading.Thread(target=serial_reader_thread, daemon=True).start()
    threading.Thread(target=run_health_server, daemon=True).start()
    asyncio.create_task(rx_dispatcher())

    print(
        "\033[92m"
        "╔══════════════════════════════════════════════════════════╗\n"
        "║              ESP32C3 Serial Bridge                       ║\n"
        "╠══════════════════════════════════════════════════════════╣\n"
        f"║  WebSocket  : ws://localhost:{WS_PORT}                        ║\n"
        f"║  App local  : http://localhost:{HTTP_PORT}/app                  ║\n"
        f"║  Backend    : {BACKEND_URL:<44} ║\n"
        "╠══════════════════════════════════════════════════════════╣\n"
        "║  1. Deja esta ventana ABIERTA                            ║\n"
        f"║  2. Abre  http://localhost:{HTTP_PORT}/app  en el navegador    ║\n"
        "║     (evita el bloqueo PNA de Chrome)                     ║\n"
        "║  3. Pulsa 'Conectar al Bridge' en la columna central     ║\n"
        "║  4. Selecciona el puerto COM y conecta                   ║\n"
        "╚══════════════════════════════════════════════════════════╝"
        "\033[0m"
    )

    try:
        server = await asyncio.start_server(tcp_client_handler, WS_HOST, WS_PORT)
    except OSError as e:
        if e.errno in (98, 10048) or "Address already in use" in str(e):
            print(f"\n[ERROR] El puerto {WS_PORT} ya esta en uso.")
            print("  Cierra otra instancia del bridge o cambia WS_PORT.")
            return
        raise

    async with server:
        print(f"[WS] Escuchando en ws://{WS_HOST}:{WS_PORT}  (Ctrl+C para salir)\n")
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[Bridge] Detenido.")
