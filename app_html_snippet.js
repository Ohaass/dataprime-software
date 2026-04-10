// ══════════════════════════════════════════════════════════════════════
//  DUAL-MODE: funciona en file:// (sin Flask) Y en http:// (con Flask)
//  Añadir este bloque AL PRINCIPIO del <script> de app.html,
//  ANTES de cualquier otra línea de código.
// ══════════════════════════════════════════════════════════════════════

const IS_FILE = location.protocol === 'file:';

// ── URL base de la API ──────────────────────────────────────────────
// En Flask:    /api/devices    → http://localhost:8082/api/devices
// En file://:  no hay API, usamos datos de demo vacíos
const API_BASE = IS_FILE ? null : '';

// ── Fetch seguro: si no hay Flask devuelve una respuesta vacía ────────
function safeFetch(path, opts) {
  if (IS_FILE) {
    // Sin Flask: devolver respuesta vacía del tipo correcto
    const empty = path.includes('/devices') ? [] : {};
    return Promise.resolve(empty);
  }
  return fetch(API_BASE + path, opts).then(r => r.json());
}

// ── Volver al dashboard ───────────────────────────────────────────────
function goHome() {
  window.location.href = IS_FILE ? 'dashboard.html' : '/';
}

// ── Reemplazar los fetch() en app.html por safeFetch() ───────────────
// Busca todas las llamadas:
//   fetch('/api/devices')               → safeFetch('/api/devices')
//   fetch(`/api/device/${imei}/data`)   → safeFetch(`/api/device/${imei}/data`)
//   fetch(`/api/device/${imei}/accelerometer`)
//   fetch(`/api/device/${imei}/stats`)
//
// INSTRUCCIONES:
//   1. Copia este bloque completo al inicio del <script> de app.html
//   2. En app.html, sustituye CADA:
//        fetch('/api/devices').then(r => r.json()).then(...)
//      por:
//        safeFetch('/api/devices').then(...)        (elimina el .then(r=>r.json()))
//
//   3. Haz lo mismo para las otras 3 rutas de API en loadOverview(),
//      loadCharts(), loadAccelerometer() y loadStatistics()
//
//   4. Reemplaza el DOMContentLoaded original por el de la guía técnica
//      (sección 4.2 del documento integracion_dataprime.docx)
//
// ── Lectura de parámetros URL ─────────────────────────────────────────
const _p      = new URLSearchParams(location.search);
const _tab    = _p.get('tab');
const _subtab = _p.get('subtab');
const _imei   = _p.get('imei');

// ── Aviso en modo file:// ─────────────────────────────────────────────
if (IS_FILE) {
  console.warn('[DataPrime] Modo local file:// — datos de la BD no disponibles. ' +
    'Arranca Flask para ver datos reales: python device_manager.py');
}

// ── DOMContentLoaded con navegación por URL ───────────────────────────
// SUSTITUYE el bloque DOMContentLoaded original en app.html por este:
document.addEventListener('DOMContentLoaded', () => {
  setupDefaultDates();

  loadDevices().then(() => {
    if (_imei) selectDeviceByIMEI(_imei);
  });

  if (_tab) {
    const btn = document.querySelector(`[data-tab="${_tab}"]`);
    if (btn) switchTab(btn, _tab);
  }

  if (_subtab && _tab === 'config') {
    setTimeout(() => {
      const sbtn = document.querySelector(
        `.config-subtab[onclick*="cs-${_subtab}"]`
      );
      if (sbtn) switchConfigTab(sbtn, `cs-${_subtab}`);
    }, 150);
  }
});

// ── loadDevices() con return de Promise ──────────────────────────────
// SUSTITUYE la función loadDevices() original por esta:
function loadDevices() {
  return safeFetch('/api/devices')
    .then(data => {
      devicesAll = data;
      renderDevices(data);
    })
    .catch(() => {
      document.getElementById('devices-list').innerHTML =
        '<div class="no-data">Sin datos — ejecuta Flask para conectar a la BD</div>';
    });
}

// ── selectDeviceByIMEI() — nueva función, añadir junto a selectDevice() ──
function selectDeviceByIMEI(imei) {
  document.querySelectorAll('.device-card').forEach(card => {
    if (card.getAttribute('onclick')?.includes(imei)) card.click();
  });
}

// ══════════════════════════════════════════════════════════════════════
//  FIN DEL BLOQUE DUAL-MODE
//  El resto del <script> de app.html va a continuación sin cambios,
//  excepto sustituir los fetch(...).then(r=>r.json()) por safeFetch(...)
// ══════════════════════════════════════════════════════════════════════
