/**
 * Cloudflare Worker: JHCIS -> EHP Cloud Pro License Server + Admin Dashboard (/admin)
 * รองรับ:
 * - อนุมัติ/ระงับสิทธิ์ใช้งานหลัก (Standard)
 * - สวิตช์เปิด/ปิด ฟังก์ชันส่วนที่ 5 (แพ็กเกจรายปี: เช็กผลเคลม FDH API + ซ่อมเคสตีกลับ) พร้อมตั้งวันหมดอายุ (+1 ปี / กำหนดเอง)
 * - Auto-migrate เพิ่มคอลัมน์ step5_enabled และ annual_expires_at ใน D1 อัตโนมัติ
 * - สร้าง Offline License Key (ทั้งแบบ Standard และแบบ Annual Pro เปิดส่วนที่ 5)
 *
 * Bindings ใน wrangler.toml:
 * - D1 Database binding: DB
 * - Env Secrets / Vars: ADMIN_PASSWORD, SECRET_KEY (ต้องตรงกับ OFFLINE_SECRET_KEY ในฝั่ง Python)
 */

function jsonRes(obj, status = 200) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: {
      "Content-Type": "application/json; charset=utf-8",
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type, Authorization, X-Admin-Password",
      "Cache-Control": "no-store",
    },
  });
}

async function ensureSchema(db) {
  await db.prepare(`
    CREATE TABLE IF NOT EXISTS licenses (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      machine_id TEXT NOT NULL,
      hcode TEXT NOT NULL,
      hosp_name TEXT DEFAULT '',
      hostname TEXT DEFAULT '',
      os_info TEXT DEFAULT '',
      status TEXT DEFAULT 'pending',
      step5_enabled INTEGER DEFAULT 0,
      annual_expires_at TEXT DEFAULT '',
      note TEXT DEFAULT '',
      created_at TEXT DEFAULT CURRENT_TIMESTAMP,
      updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
      last_seen_at TEXT DEFAULT '',
      UNIQUE(machine_id, hcode)
    )
  `).run();

  // Auto-migrate สำหรับฐาน D1 เดิมที่ยังไม่มีคอลัมน์รายปี
  const migrations = [
    "ALTER TABLE licenses ADD COLUMN step5_enabled INTEGER DEFAULT 0",
    "ALTER TABLE licenses ADD COLUMN annual_expires_at TEXT DEFAULT ''",
    "ALTER TABLE licenses ADD COLUMN note TEXT DEFAULT ''",
    "ALTER TABLE licenses ADD COLUMN last_seen_at TEXT DEFAULT ''",
  ];
  for (const sql of migrations) {
    try {
      await db.prepare(sql).run();
    } catch (_) {
      // มีคอลัมน์นี้อยู่แล้ว ข้ามได้
    }
  }
}

function isStep5Active(row) {
  if (!row || Number(row.step5_enabled || 0) !== 1) return false;
  const exp = String(row.annual_expires_at || "").trim().slice(0, 10);
  if (!exp) return true;
  const today = new Date(Date.now() + 7 * 3600 * 1000).toISOString().slice(0, 10);
  return today <= exp;
}

async function signOfflineKey(secretKey, machineId, hcode, expiresAt = "", isPro = false) {
  const mid = String(machineId || "").trim().toUpperCase();
  const hc = String(hcode || "").trim().toUpperCase();
  const exp = String(expiresAt || "").trim().slice(0, 10);
  const expToken = exp ? exp.replace(/-/g, "") : "PERM";
  const tierToken = isPro ? "PRO" : "";
  const payload = isPro ? `${mid}|${hc}|${exp}|${tierToken}` : `${mid}|${hc}|${exp}`;

  const enc = new TextEncoder();
  const key = await crypto.subtle.importKey(
    "raw",
    enc.encode(secretKey),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"]
  );
  const sigBuf = await crypto.subtle.sign("HMAC", key, enc.encode(payload));
  const sigHex = Array.from(new Uint8Array(sigBuf))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("")
    .slice(0, 16)
    .toUpperCase();

  return isPro
    ? `EHP-${hc}-${expToken}-PRO-${sigHex}`
    : `EHP-${hc}-${expToken}-${sigHex}`;
}

function checkAdminAuth(request, env) {
  const expected = String(env.ADMIN_PASSWORD || "").trim();
  if (!expected) return false;
  const headerPw = (request.headers.get("X-Admin-Password") || "").trim();
  const auth = (request.headers.get("Authorization") || "").replace(/^Bearer\s+/i, "").trim();
  return headerPw === expected || auth === expected;
}

const ADMIN_HTML = `<!DOCTYPE html>
<html lang="th">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Admin — JHCIS -> EHP License & Annual Step 5</title>
  <script src="https://cdn.tailwindcss.com"></script>
  <style>
    body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "Sarabun", sans-serif; background: #f5f5f7; }
    .card { background: #fff; border-radius: 18px; border: 1px solid rgba(15,23,42,.08); box-shadow: 0 2px 12px rgba(15,23,42,.04); }
  </style>
</head>
<body class="p-4 md:p-6 min-h-screen text-slate-900">
  <!-- Login Box -->
  <div id="loginBox" class="max-w-sm mx-auto mt-20 card p-6 space-y-4">
    <div>
      <span class="px-2.5 py-0.5 text-[11px] font-bold rounded-full bg-indigo-100 text-indigo-700">Admin Panel</span>
      <h1 class="text-lg font-bold mt-1">จัดการสิทธิ์ JHCIS → EHP Pro</h1>
      <p class="text-xs text-slate-500">อนุมัติเครื่อง & เปิด/ปิด ฟังก์ชันส่วนที่ 5 (รายปี)</p>
    </div>
    <input id="adminPw" type="password" placeholder="รหัสผ่าน Admin" onkeydown="if(event.key==='Enter') doLogin()" class="w-full px-3 py-2 text-sm border rounded-xl focus:outline-none focus:ring-2 focus:ring-blue-500" />
    <button onclick="doLogin()" class="w-full py-2.5 bg-slate-900 hover:bg-slate-800 text-white text-sm font-semibold rounded-xl">เข้าสู่ระบบ Admin</button>
    <p id="loginErr" class="text-xs text-rose-600 text-center hidden"></p>
  </div>

  <!-- Dashboard -->
  <div id="dashBox" class="max-w-7xl mx-auto space-y-4 hidden">
    <div class="card p-4 flex flex-wrap items-center justify-between gap-3">
      <div>
        <h1 class="text-lg font-bold">JHCIS → EHP Pro — Admin License Manager</h1>
        <p class="text-xs text-slate-500">ควบคุมสิทธิ์การใช้งานหลัก และเปิด/ปิดฟังก์ชันส่วนที่ 5 สำหรับหน่วยบริการแพ็กเกจรายปี</p>
      </div>
      <div class="flex flex-wrap items-center gap-2">
        <span id="statSummary" class="px-3 py-1 bg-slate-100 rounded-full text-xs font-semibold text-slate-700">ทั้งหมด 0</span>
        <button onclick="loadList()" class="px-3.5 py-1.5 bg-blue-600 hover:bg-blue-700 text-white text-xs font-semibold rounded-xl">รีเฟรช</button>
        <button onclick="logout()" class="px-3 py-1.5 bg-slate-200 hover:bg-slate-300 text-slate-700 text-xs font-semibold rounded-xl">ออกจากระบบ</button>
      </div>
    </div>

    <!-- Search & Filter -->
    <div class="card p-3 flex flex-wrap items-center gap-2">
      <input id="searchBox" type="text" placeholder="ค้นหา hcode, ชื่อหน่วยบริการ, Machine ID..." oninput="renderRows()" class="flex-1 min-w-[220px] px-3 py-1.5 text-xs border rounded-xl" />
      <select id="filterStatus" onchange="renderRows()" class="px-3 py-1.5 text-xs border rounded-xl">
        <option value="all">ทุกสถานะ</option>
        <option value="pending">รออนุมัติ (Pending)</option>
        <option value="approved">อนุมัติแล้ว (Approved)</option>
        <option value="annual">เปิดส่วนที่ 5 (รายปี)</option>
        <option value="revoked">ระงับสิทธิ์ (Revoked)</option>
      </select>
    </div>

    <!-- Table -->
    <div class="card overflow-auto">
      <table class="w-full text-xs text-left whitespace-nowrap">
        <thead class="bg-slate-50 border-b text-slate-600">
          <tr>
            <th class="p-3">หน่วยบริการ (hcode)</th>
            <th class="p-3">Machine ID / เครื่อง</th>
            <th class="p-3 text-center">สถานะหลัก</th>
            <th class="p-3 text-center text-amber-800">ฟังก์ชันส่วนที่ 5 (รายปี)</th>
            <th class="p-3 text-center">วันหมดอายุรายปี</th>
            <th class="p-3 text-center">จัดการสิทธิ์หลัก</th>
            <th class="p-3 text-center">เปิด/ปิด ส่วนที่ 5 (รายปี)</th>
            <th class="p-3 text-center">Offline Key</th>
          </tr>
        </thead>
        <tbody id="rowsBody" class="divide-y divide-slate-100"></tbody>
      </table>
    </div>
  </div>

  <script>
    let ADMIN_PW = sessionStorage.getItem('ehp_admin_pw') || '';
    let allRows = [];

    function esc(s) { return String(s || '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;'); }
    function addDaysIso(days) {
      const d = new Date();
      d.setDate(d.getDate() + days);
      return d.toISOString().slice(0, 10);
    }

    async function apiCall(path, method = 'GET', body = null) {
      const opts = { method, headers: { 'X-Admin-Password': ADMIN_PW } };
      if (body !== null) {
        opts.headers['Content-Type'] = 'application/json';
        opts.body = JSON.stringify(body);
      }
      const res = await fetch(path, opts);
      const data = await res.json();
      return { status: res.status, data };
    }

    async function doLogin() {
      ADMIN_PW = document.getElementById('adminPw').value.trim();
      const { status, data } = await apiCall('/api/admin/licenses');
      if (status !== 200 || !data.ok) {
        const err = document.getElementById('loginErr');
        err.textContent = data.message || 'รหัสผ่าน Admin ไม่ถูกต้อง';
        err.classList.remove('hidden');
        return;
      }
      sessionStorage.setItem('ehp_admin_pw', ADMIN_PW);
      document.getElementById('loginBox').classList.add('hidden');
      document.getElementById('dashBox').classList.remove('hidden');
      allRows = data.rows || [];
      renderRows();
    }

    function logout() {
      sessionStorage.removeItem('ehp_admin_pw');
      location.reload();
    }

    async function loadList() {
      const { status, data } = await apiCall('/api/admin/licenses');
      if (status === 401) { logout(); return; }
      allRows = data.rows || [];
      renderRows();
    }

    function renderRows() {
      const q = (document.getElementById('searchBox').value || '').trim().toLowerCase();
      const flt = document.getElementById('filterStatus').value;
      const today = new Date().toISOString().slice(0, 10);

      const list = allRows.filter(r => {
        const hay = `${r.hcode} ${r.hosp_name} ${r.machine_id} ${r.hostname}`.toLowerCase();
        if (q && !hay.includes(q)) return false;
        if (flt === 'annual') return Number(r.step5_enabled) === 1;
        if (flt !== 'all' && r.status !== flt) return false;
        return true;
      });

      const approvedCnt = allRows.filter(r => r.status === 'approved').length;
      const annualCnt = allRows.filter(r => Number(r.step5_enabled) === 1 && (!r.annual_expires_at || r.annual_expires_at >= today)).length;
      document.getElementById('statSummary').textContent = `ทั้งหมด ${allRows.length} | อนุมัติ ${approvedCnt} | รายปี (ส่วนที่ 5) ${annualCnt}`;

      const tbody = document.getElementById('rowsBody');
      if (!list.length) {
        tbody.innerHTML = '<tr><td colspan="8" class="p-6 text-center text-slate-400">ไม่พบรายการ</td></tr>';
        return;
      }

      tbody.innerHTML = list.map(r => {
        const stCls = r.status === 'approved'
          ? 'bg-emerald-100 text-emerald-800'
          : (r.status === 'pending' ? 'bg-amber-100 text-amber-800' : 'bg-rose-100 text-rose-700');
        const s5On = Number(r.step5_enabled) === 1;
        const s5Expired = s5On && r.annual_expires_at && r.annual_expires_at < today;
        const s5Badge = s5On
          ? (s5Expired
            ? '<span class="px-2.5 py-0.5 rounded-full bg-rose-100 text-rose-700 font-bold">หมดอายุรายปี</span>'
            : '<span class="px-2.5 py-0.5 rounded-full bg-emerald-100 text-emerald-800 font-bold">✓ เปิดส่วนที่ 5</span>')
          : '<span class="px-2.5 py-0.5 rounded-full bg-slate-100 text-slate-500 font-medium">🔒 ล็อกอยู่</span>';

        return `<tr class="hover:bg-slate-50">
          <td class="p-3">
            <div class="font-bold text-slate-900">${esc(r.hcode)}</div>
            <div class="text-[11px] text-slate-500">${esc(r.hosp_name || '-')}</div>
          </td>
          <td class="p-3">
            <div class="font-mono font-semibold text-slate-700">${esc(r.machine_id)}</div>
            <div class="text-[11px] text-slate-400">${esc(r.hostname || '')} ${r.last_seen_at ? '• ล่าสุด ' + esc(r.last_seen_at.slice(0,16)) : ''}</div>
          </td>
          <td class="p-3 text-center"><span class="px-2.5 py-0.5 rounded-full font-semibold ${stCls}">${esc(r.status)}</span></td>
          <td class="p-3 text-center">${s5Badge}</td>
          <td class="p-3 text-center">
            <input type="date" id="exp_${r.id}" value="${esc(r.annual_expires_at || '')}" onchange="updateStep5(${r.id}, ${s5On ? 1 : 0}, this.value)" class="px-2 py-1 border rounded-lg font-mono text-[11px]" />
          </td>
          <td class="p-3 text-center space-x-1">
            ${r.status !== 'approved'
              ? `<button onclick="updateStatus(${r.id}, 'approved')" class="px-2.5 py-1 bg-emerald-600 hover:bg-emerald-700 text-white rounded-lg font-semibold">อนุมัติ</button>`
              : `<button onclick="updateStatus(${r.id}, 'revoked')" class="px-2.5 py-1 bg-rose-100 hover:bg-rose-200 text-rose-700 rounded-lg font-semibold">ระงับ</button>`}
          </td>
          <td class="p-3 text-center space-x-1">
            <button onclick="enableAnnual1Year(${r.id})" class="px-2.5 py-1 bg-gradient-to-r from-amber-500 to-orange-500 hover:from-amber-600 hover:to-orange-600 text-white rounded-lg font-bold">
              เปิดส่วนที่ 5 (+1 ปี)
            </button>
            ${s5On
              ? `<button onclick="updateStep5(${r.id}, 0, '')" class="px-2.5 py-1 bg-slate-200 hover:bg-slate-300 text-slate-700 rounded-lg font-semibold">ปิดล็อก</button>`
              : ''}
          </td>
          <td class="p-3 text-center space-x-1">
            <button onclick="genKey(${r.id}, false)" class="px-2 py-1 bg-slate-100 hover:bg-slate-200 text-slate-700 rounded-lg">Key ปกติ</button>
            <button onclick="genKey(${r.id}, true)" class="px-2 py-1 bg-indigo-100 hover:bg-indigo-200 text-indigo-800 rounded-lg font-semibold">Key รายปี</button>
          </td>
        </tr>`;
      }).join('');
    }

    async function updateStatus(id, status) {
      const { data } = await apiCall('/api/admin/update', 'POST', { id, status });
      if (!data.ok) return alert(data.message || 'อัปเดตไม่สำเร็จ');
      await loadList();
    }

    async function enableAnnual1Year(id) {
      const exp = addDaysIso(365);
      const { data } = await apiCall('/api/admin/update', 'POST', {
        id,
        status: 'approved',
        step5_enabled: 1,
        annual_expires_at: exp
      });
      if (!data.ok) return alert(data.message || 'เปิดสิทธิ์รายปีไม่สำเร็จ');
      await loadList();
    }

    async function updateStep5(id, enabled, expiresAt) {
      const { data } = await apiCall('/api/admin/update', 'POST', {
        id,
        step5_enabled: enabled ? 1 : 0,
        annual_expires_at: expiresAt || ''
      });
      if (!data.ok) return alert(data.message || 'อัปเดตสิทธิ์ส่วนที่ 5 ไม่สำเร็จ');
      await loadList();
    }

    async function genKey(id, isPro) {
      const expInput = document.getElementById('exp_' + id);
      const exp = (expInput && expInput.value) ? expInput.value : (isPro ? addDaysIso(365) : '');
      const { data } = await apiCall('/api/admin/offline-key', 'POST', { id, expires_at: exp, is_pro: isPro });
      if (!data.ok) return alert(data.message || 'สร้าง Key ไม่สำเร็จ');
      try { await navigator.clipboard.writeText(data.license_key); } catch (_) {}
      alert(`สร้างและคัดลอก ${isPro ? 'Offline Key รายปี (เปิดส่วนที่ 5)' : 'Offline Key ปกติ'} แล้ว:\n\n${data.license_key}`);
    }

    if (ADMIN_PW) {
      document.getElementById('adminPw').value = ADMIN_PW;
      doLogin();
    }
  </script>
</body>
</html>`;

export default {
  async fetch(request, env) {
    if (request.method === "OPTIONS") return jsonRes({ ok: true });

    const url = new URL(request.url);
    const path = url.pathname.replace(/\/+$/, "") || "/";

    try {
      await ensureSchema(env.DB);
    } catch (e) {
      return jsonRes({ ok: false, message: "Database init error: " + e.message }, 500);
    }

    // 1) หน้า Admin Dashboard (/admin)
    if (path === "/admin" && request.method === "GET") {
      return new Response(ADMIN_HTML, {
        headers: { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store" },
      });
    }

    // 2) Client ขอลงทะเบียนใช้งาน (POST /api/register)
    if (path === "/api/register" && request.method === "POST") {
      const body = await request.json().catch(() => ({}));
      const machine_id = String(body.machine_id || "").trim().toUpperCase();
      const hcode = String(body.hcode || "").trim();
      const hosp_name = String(body.hosp_name || "").trim();
      const hostname = String(body.hostname || "").trim();
      const os_info = String(body.os_info || "").trim();
      if (!machine_id || !hcode) {
        return jsonRes({ ok: false, message: "กรุณาระบุ machine_id และ hcode" }, 400);
      }
      const nowIso = new Date().toISOString();
      await env.DB.prepare(`
        INSERT INTO licenses (machine_id, hcode, hosp_name, hostname, os_info, status, created_at, updated_at, last_seen_at)
        VALUES (?, ?, ?, ?, ?, 'pending', ?, ?, ?)
        ON CONFLICT(machine_id, hcode) DO UPDATE SET
          hosp_name = CASE WHEN excluded.hosp_name != '' THEN excluded.hosp_name ELSE licenses.hosp_name END,
          hostname = excluded.hostname,
          os_info = excluded.os_info,
          updated_at = excluded.updated_at,
          last_seen_at = excluded.last_seen_at
      `).bind(machine_id, hcode, hosp_name, hostname, os_info, nowIso, nowIso, nowIso).run();

      return jsonRes({ ok: true, message: "ส่งคำขออนุมัติแล้ว กรุณารอผู้ดูแลระบบอนุมัติผ่านหน้า Admin" });
    }

    // 3) Client ตรวจสอบสิทธิ์หลัก + สิทธิ์ส่วนที่ 5 รายปี (POST /api/verify)
    if (path === "/api/verify" && request.method === "POST") {
      const body = await request.json().catch(() => ({}));
      const machine_id = String(body.machine_id || "").trim().toUpperCase();
      const hcode = String(body.hcode || "").trim();
      if (!machine_id || !hcode) {
        return jsonRes({ allowed: false, status: "locked", step5_enabled: false, message: "ข้อมูลไม่ครบถ้วน" });
      }

      const row = await env.DB.prepare(
        "SELECT * FROM licenses WHERE machine_id = ? AND hcode = ? LIMIT 1"
      ).bind(machine_id, hcode).first();

      if (!row) {
        return jsonRes({
          allowed: false,
          status: "not_registered",
          step5_enabled: false,
          annual_expires_at: "",
          plan: "standard",
          message: "เครื่องนี้ยังไม่ได้ส่งคำขออนุมัติ"
        });
      }

      await env.DB.prepare("UPDATE licenses SET last_seen_at = ? WHERE id = ?")
        .bind(new Date().toISOString(), row.id).run();

      const allowed = row.status === "approved";
      const s5Active = allowed && isStep5Active(row);
      return jsonRes({
        allowed,
        status: row.status,
        step5_enabled: s5Active,
        annual_expires_at: row.annual_expires_at || "",
        plan: s5Active ? "annual" : "standard",
        features: { step5: s5Active },
        message: allowed
          ? (s5Active ? "อนุมัติแล้ว (แพ็กเกจรายปี — เปิดส่วนที่ 5)" : "อนุมัติการใช้งานแล้ว")
          : (row.status === "revoked" ? "สิทธิ์เครื่องนี้ถูกระงับ" : "อยู่ระหว่างรอผู้ดูแลระบบอนุมัติ")
      });
    }

    // 4) Admin API: ดูรายการทั้งหมด
    if (path === "/api/admin/licenses" && request.method === "GET") {
      if (!checkAdminAuth(request, env)) {
        return jsonRes({ ok: false, message: "รหัสผ่าน Admin ไม่ถูกต้อง" }, 401);
      }
      const { results } = await env.DB.prepare(
        "SELECT * FROM licenses ORDER BY (status = 'pending') DESC, updated_at DESC, id DESC"
      ).all();
      return jsonRes({ ok: true, rows: results || [] });
    }

    // 5) Admin API: อัปเดตสถานะหลัก + เปิด/ปิด ส่วนที่ 5 (รายปี)
    if (path === "/api/admin/update" && request.method === "POST") {
      if (!checkAdminAuth(request, env)) {
        return jsonRes({ ok: false, message: "รหัสผ่าน Admin ไม่ถูกต้อง" }, 401);
      }
      const body = await request.json().catch(() => ({}));
      const id = Number(body.id || 0);
      if (!id) return jsonRes({ ok: false, message: "ไม่พบรหัสรายการ" }, 400);

      const sets = ["updated_at = ?"];
      const vals = [new Date().toISOString()];

      if (body.status && ["pending", "approved", "revoked"].includes(body.status)) {
        sets.push("status = ?");
        vals.push(body.status);
      }
      if (body.step5_enabled !== undefined) {
        sets.push("step5_enabled = ?");
        vals.push(Number(body.step5_enabled) ? 1 : 0);
      }
      if (body.annual_expires_at !== undefined) {
        sets.push("annual_expires_at = ?");
        vals.push(String(body.annual_expires_at || "").trim().slice(0, 10));
      }
      vals.push(id);

      await env.DB.prepare(`UPDATE licenses SET ${sets.join(", ")} WHERE id = ?`).bind(...vals).run();
      return jsonRes({ ok: true, message: "อัปเดตสิทธิ์เรียบร้อยแล้ว" });
    }

    // 6) Admin API: สร้าง Offline License Key (Standard หรือ Annual Pro เปิดส่วนที่ 5)
    if (path === "/api/admin/offline-key" && request.method === "POST") {
      if (!checkAdminAuth(request, env)) {
        return jsonRes({ ok: false, message: "รหัสผ่าน Admin ไม่ถูกต้อง" }, 401);
      }
      const body = await request.json().catch(() => ({}));
      const id = Number(body.id || 0);
      const row = await env.DB.prepare("SELECT * FROM licenses WHERE id = ? LIMIT 1").bind(id).first();
      if (!row) return jsonRes({ ok: false, message: "ไม่พบเครื่องนี้ในระบบ" }, 404);

      const secret = String(env.SECRET_KEY || "CHANGE_THIS_TO_A_STRONG_SECRET_KEY_2026");
      const key = await signOfflineKey(secret, row.machine_id, row.hcode, body.expires_at || "", Boolean(body.is_pro));
      return jsonRes({ ok: true, license_key: key });
    }

    return jsonRes({ ok: false, message: "Not found" }, 404);
  },
};
