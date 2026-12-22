from flask import Flask, request, jsonify, render_template_string
import pymysql
import re
from datetime import date, datetime, timedelta

app = Flask(__name__)

HTML_TEMPLATE = r"""
<!DOCTYPE html>
<html lang="th">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>JHCIS → EHP Cloud Import Tool (02506)</title>
  <script src="https://cdn.tailwindcss.com"></script>
  <style>
    body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Sarabun", sans-serif; }
    pre, textarea, code { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; }
  </style>
</head>
<body class="bg-slate-100 text-slate-800 min-h-screen p-3 md:p-5">
  <div class="max-w-[1480px] mx-auto space-y-4">

    <!-- Header -->
    <div class="flex flex-wrap items-center justify-between gap-3 bg-white p-4 rounded-xl shadow-sm border border-slate-200">
      <div>
        <h1 class="text-lg md:text-xl font-bold text-slate-900">JHCIS → EHP Cloud SQL Generator</h1>
        <p class="text-xs text-slate-500">ดึงข้อมูลผู้มารับบริการแบบเลือกช่วงวันที่จาก JHCIS พร้อมสัญญาณชีพ, ICD-10, ค่าใช้จ่าย, เลขปิดสิทธิ์ EP และเติมสาขา/ตรวจสอบสิทธิ/เจ้าหน้าที่อัตโนมัติ</p>
      </div>
      <div class="flex items-center gap-2">
        <button onclick="resetSettings()" class="px-2.5 py-1 text-xs text-slate-500 hover:text-slate-800 border rounded-lg">รีเซ็ตค่าตั้งต้น</button>
        <span id="connBadge" class="px-3 py-1 rounded-full text-xs font-medium bg-slate-200 text-slate-600">ยังไม่เชื่อมต่อ</span>
      </div>
    </div>

    <!-- 1. Database Connection -->
    <div class="bg-white p-4 rounded-xl shadow-sm border border-slate-200">
      <div class="flex flex-wrap items-center justify-between gap-2 mb-3">
        <h2 class="font-semibold text-sm text-slate-800">1. การเชื่อมต่อฐานข้อมูล JHCIS (MySQL)</h2>
        <button onclick="testConnection()" class="px-3 py-1.5 bg-slate-800 hover:bg-slate-700 text-white text-xs font-medium rounded-lg">
          ทดสอบการเชื่อมต่อ
        </button>
      </div>
      <div class="grid grid-cols-2 md:grid-cols-5 gap-3">
        <div>
          <label class="block text-xs text-slate-500 mb-1">Host / IP</label>
          <input id="db_host" type="text" value="26.62.30.1" oninput="saveSettings()" class="w-full px-3 py-1.5 text-sm border rounded-lg" />
        </div>
        <div>
          <label class="block text-xs text-slate-500 mb-1">Port</label>
          <input id="db_port" type="number" value="3333" oninput="saveSettings()" class="w-full px-3 py-1.5 text-sm border rounded-lg" />
        </div>
        <div>
          <label class="block text-xs text-slate-500 mb-1">Database</label>
          <input id="db_name" type="text" value="jhcisdb" oninput="saveSettings()" class="w-full px-3 py-1.5 text-sm border rounded-lg" />
        </div>
        <div>
          <label class="block text-xs text-slate-500 mb-1">User</label>
          <input id="db_user" type="text" value="root" oninput="saveSettings()" class="w-full px-3 py-1.5 text-sm border rounded-lg" />
        </div>
        <div>
          <label class="block text-xs text-slate-500 mb-1">Password</label>
          <input id="db_pass" type="password" value="123456" oninput="saveSettings()" class="w-full px-3 py-1.5 text-sm border rounded-lg" />
        </div>
      </div>
      <p id="connMsg" class="text-xs mt-2 hidden"></p>
    </div>

    <!-- 2. Fetch Date Range & Preview Table -->
    <div class="bg-white p-4 rounded-xl shadow-sm border border-slate-200">
      <div class="flex flex-wrap items-end justify-between gap-3 mb-3">
        <div class="flex flex-wrap items-end gap-2">
          <div>
            <label class="block text-xs text-slate-500 mb-1">ตั้งแต่วันที่ (JHCIS)</label>
            <input id="start_date" type="date" value="{{ today }}" class="px-3 py-1.5 text-sm border rounded-lg" />
          </div>
          <div>
            <label class="block text-xs text-slate-500 mb-1">ถึงวันที่ (JHCIS)</label>
            <input id="end_date" type="date" value="{{ today }}" class="px-3 py-1.5 text-sm border rounded-lg" />
          </div>
          <div class="flex flex-wrap gap-1.5">
            <button onclick="setQuickRange(0, 0)" class="px-2.5 py-1.5 bg-slate-100 hover:bg-slate-200 text-slate-700 text-xs font-medium rounded-lg border">วันนี้</button>
            <button onclick="setQuickRange(-1, -1)" class="px-2.5 py-1.5 bg-slate-100 hover:bg-slate-200 text-slate-700 text-xs font-medium rounded-lg border">เมื่อวาน</button>
            <button onclick="setQuickRange(-6, 0)" class="px-2.5 py-1.5 bg-slate-100 hover:bg-slate-200 text-slate-700 text-xs font-medium rounded-lg border">7 วันล่าสุด</button>
            <button onclick="setThisMonth()" class="px-2.5 py-1.5 bg-slate-100 hover:bg-slate-200 text-slate-700 text-xs font-medium rounded-lg border">เดือนนี้</button>
          </div>
          <button onclick="fetchVisits()" id="btnFetch" class="px-4 py-1.5 bg-blue-600 hover:bg-blue-700 text-white text-sm font-medium rounded-lg">
            ดึงข้อมูลผู้มารับบริการ
          </button>
        </div>

        <div class="flex flex-wrap items-center gap-3 text-xs text-slate-600 bg-slate-50 px-3 py-2 rounded-lg border">
          <label class="flex items-center gap-1.5 cursor-pointer font-medium">
            <input id="checkAll" type="checkbox" checked onchange="toggleAll(this.checked)" class="rounded" />
            เลือกทั้งหมด
          </label>
          <label class="flex items-center gap-1.5 cursor-pointer text-emerald-700 font-medium">
            <input id="filterOnlyEP" type="checkbox" onchange="applyFiltersAndRender()" class="rounded" />
            เฉพาะที่มีเลข EP
          </label>
          <label class="flex items-center gap-1.5 cursor-pointer">
            <input id="allowMultiVisit" type="checkbox" onchange="applyFiltersAndRender()" class="rounded" />
            อนุญาตหลาย Visit/คน/วัน
          </label>
          <span id="summaryCount" class="font-semibold text-blue-700">แสดง 0 | เลือก 0 (มี EP 0)</span>
        </div>
      </div>

      <div class="overflow-auto border rounded-lg max-h-[320px]">
        <table class="w-full text-xs text-left whitespace-nowrap">
          <thead class="bg-slate-100 text-slate-600 sticky top-0">
            <tr>
              <th class="p-2 text-center">#</th>
              <th class="p-2">วันที่</th>
              <th class="p-2">เวลา</th>
              <th class="p-2">CID</th>
              <th class="p-2">ชื่อ-สกุล</th>
              <th class="p-2 text-emerald-700">Auth / EP Code</th>
              <th class="p-2">สิทธิ / เลขที่สิทธิ</th>
              <th class="p-2">อาการสำคัญ (CC)</th>
              <th class="p-2">BP</th>
              <th class="p-2">T / BW</th>
              <th class="p-2">Primary Dx</th>
              <th class="p-2">โรครอง</th>
              <th class="p-2 text-right">ค่าใช้จ่าย</th>
              <th class="p-2">ผู้บันทึก</th>
            </tr>
          </thead>
          <tbody id="patientBody" class="divide-y divide-slate-100">
            <tr>
              <td colspan="14" class="p-6 text-center text-slate-400">เลือกช่วงวันที่แล้วกด "ดึงข้อมูลผู้มารับบริการ"</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>

    <!-- 3. EHP Settings & SQL Output -->
    <div class="grid grid-cols-1 lg:grid-cols-12 gap-4">
      <!-- Left: EHP Parameters -->
      <div class="lg:col-span-4 bg-white p-4 rounded-xl shadow-sm border border-slate-200 space-y-3">
        <h2 class="font-semibold text-sm text-slate-800">3. ตั้งค่าพารามิเตอร์ปลายทาง EHP Cloud</h2>
        <div class="grid grid-cols-2 gap-2.5 text-xs">
          <div>
            <label class="block text-slate-500 mb-1">บังคับวันที่ลง EHP (ว่าง=ตามจริง)</label>
            <input id="ehp_override_date" type="date" value="" oninput="generateSQL()" class="w-full px-2.5 py-1.5 border rounded-lg" />
          </div>
          <div>
            <label class="block text-slate-500 mb-1">รหัสหน่วยบริการ (hcode)</label>
            <input id="ehp_hcode" type="text" value="02506" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg" />
          </div>
          <div>
            <label class="block text-slate-500 mb-1">แผนก (spclty)</label>
            <input id="ehp_spclty" type="text" value="01" placeholder="01=อายุรกรรม, 07=แผนไทย" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg" />
          </div>
          <div>
            <label class="block text-slate-500 mb-1">ห้องส่งตรวจ (main_dep)</label>
            <input id="ehp_main_dep" type="text" value="004" placeholder="004=ห้องตรวจโรค 1" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg" />
          </div>
          <div>
            <label class="block text-slate-500 mb-1">จุดบริการปัจจุบัน (cur_dep)</label>
            <input id="ehp_cur_dep" type="text" value="004" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg" />
          </div>
          <div>
            <label class="block text-slate-500 mb-1">ความเร่งด่วน (pt_priority)</label>
            <input id="ehp_priority" type="number" value="0" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg" />
          </div>
          <div>
            <label class="block text-slate-500 mb-1">รหัสแพทย์ EHP (doctor)</label>
            <input id="ehp_doctor" type="text" value="" placeholder="ว่างได้ หรือใส่รหัสแพทย์" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg" />
          </div>
          <div>
            <label class="block text-slate-500 mb-1">เจ้าหน้าที่ส่งตรวจ (ชื่อ/loginname)</label>
            <input id="ehp_staff" type="text" value="สิรภพ แก้วทิพย์" placeholder="ชื่อไทย หรือ loginname" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg" />
          </div>
          <div>
            <label class="block text-slate-500 mb-1">รหัสสาขา (ว่าง=ดึงอัตโนมัติ)</label>
            <input id="ehp_hosp_dep_id" type="number" value="" placeholder="ดึงจาก ovst_seq อัตโนมัติ" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg" />
          </div>
          <div>
            <label class="block text-slate-500 mb-1">การตรวจสอบสิทธิ</label>
            <select id="ehp_pttype_check" onchange="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg bg-white">
              <option value="Y" selected>Y (ตรวจสอบแล้ว)</option>
              <option value="N">N (ยังไม่ตรวจสอบ)</option>
            </select>
          </div>
          <div>
            <label class="block text-slate-500 mb-1">สถานะการตรวจ (ovstost)</label>
            <select id="ehp_ovstost" onchange="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg bg-white">
              <option value="auto" selected>อัตโนมัติ (มี Dx=01 / ไม่มี=00)</option>
              <option value="01">01 (ตรวจแล้วทั้งหมด)</option>
              <option value="00">00 (รอตรวจทั้งหมด)</option>
            </select>
          </div>
          <div>
            <label class="block text-slate-500 mb-1">เวลาทำการ (visit_type)</label>
            <select id="ehp_visit_type" onchange="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg bg-white">
              <option value="auto" selected>อัตโนมัติ (08:30-16:30 = I)</option>
              <option value="I">I (ในเวลาทั้งหมด)</option>
              <option value="O">O (นอกเวลาทั้งหมด)</option>
            </select>
          </div>
          <div>
            <label class="block text-slate-500 mb-1">การใช้สิทธิ์ (pttype)</label>
            <select id="ehp_pttype_mode" onchange="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg bg-white">
              <option value="ehp_patient" selected>ตามทะเบียน patient EHP</option>
              <option value="force">บังคับรหัสเดียวกันทุกคน</option>
            </select>
          </div>
          <div>
            <label class="block text-slate-500 mb-1">รหัสสิทธิ์สำรอง/บังคับ</label>
            <input id="ehp_pttype_val" type="text" value="99" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg" />
          </div>
          <div>
            <label class="block text-slate-500 mb-1">Claim Type (NHSO Agent)</label>
            <input id="ehp_claim_type" type="text" value="PG0060001" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg font-mono" />
          </div>
          <div>
            <label class="block text-slate-500 mb-1">อาการสำคัญสำรอง (ถ้าว่าง)</label>
            <input id="ehp_default_cc" type="text" value="" placeholder="ปล่อยว่างได้" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 border rounded-lg" />
          </div>
        </div>

        <div class="pt-2 border-t space-y-1.5 text-xs">
          <div class="font-medium text-slate-700 mb-1">ตารางที่ต้องการสร้างคำสั่ง SQL:</div>
          <label class="flex items-center gap-2 cursor-pointer">
            <input id="inc_ovstdiag" type="checkbox" checked onchange="onSettingChange()" class="rounded" />
            <code>ovstdiag</code> — รหัสโรค Primary Dx + โรครอง
          </label>
          <label class="flex items-center gap-2 cursor-pointer text-emerald-800 font-medium">
            <input id="inc_visit_pttype" type="checkbox" checked onchange="onSettingChange()" class="rounded" />
            <code>visit_pttype</code> — ช่อง Auth Code + Claim Code (หลัก)
          </label>
          <label class="flex items-center gap-2 cursor-pointer">
            <input id="inc_nhso_agent" type="checkbox" checked onchange="onSettingChange()" class="rounded" />
            <code>nhso_smartcard_agent</code> — บันทึกประวัติ EP Agent
          </label>
          <label class="flex items-center gap-2 cursor-pointer">
            <input id="inc_nhso_confirm" type="checkbox" checked onchange="onSettingChange()" class="rounded" />
            <code>nhso_confirm_privilege</code> — บันทึกปิดสิทธิ์ สปสช./FDH
          </label>
        </div>
      </div>

      <!-- Right: SQL Output -->
      <div class="lg:col-span-8 bg-white p-4 rounded-xl shadow-sm border border-slate-200 flex flex-col">
        <div class="flex flex-wrap items-center justify-between gap-2 mb-2.5">
          <div class="flex flex-wrap gap-1 bg-slate-100 p-1 rounded-lg text-xs">
            <button onclick="switchTab('split')" id="tab_split" class="px-2.5 py-1 rounded-md bg-white shadow-sm font-medium">แยกทีละตาราง (แนะนำ)</button>
            <button onclick="switchTab('all')" id="tab_all" class="px-2.5 py-1 rounded-md text-slate-600">รวมทุกคำสั่ง</button>
            <button onclick="switchTab('ep_sync')" id="tab_ep_sync" class="px-2.5 py-1 rounded-md text-emerald-700">เติมเฉพาะ EP ย้อนหลัง</button>
            <button onclick="switchTab('check')" id="tab_check" class="px-2.5 py-1 rounded-md text-slate-600">เช็กยอด (ปุ่ม Run)</button>
          </div>
          <div class="flex gap-2">
            <button onclick="copyMainSQL()" class="px-3 py-1.5 bg-emerald-600 hover:bg-emerald-700 text-white text-xs font-medium rounded-lg">
              คัดลอกทั้งหมด
            </button>
            <button onclick="downloadSQL()" class="px-3 py-1.5 bg-slate-700 hover:bg-slate-800 text-white text-xs font-medium rounded-lg">
              ดาวน์โหลด .sql
            </button>
          </div>
        </div>

        <div id="viewSplit" class="space-y-2.5 max-h-[540px] overflow-auto pr-1"></div>

        <div id="viewSingle" class="hidden flex-1 flex flex-col">
          <textarea id="sqlOutput" readonly class="w-full flex-1 min-h-[480px] p-3 text-xs bg-slate-900 text-emerald-300 rounded-lg border border-slate-700 focus:outline-none"></textarea>
        </div>
      </div>
    </div>
  </div>

  <script>
    const STORAGE_KEY = 'jhcis_to_ehp_settings_v3';
    const SETTING_IDS = [
      'db_host', 'db_port', 'db_name', 'db_user', 'db_pass',
      'ehp_hcode', 'ehp_spclty', 'ehp_main_dep', 'ehp_cur_dep',
      'ehp_priority', 'ehp_doctor', 'ehp_staff', 'ehp_hosp_dep_id',
      'ehp_pttype_check', 'ehp_ovstost', 'ehp_visit_type',
      'ehp_pttype_mode', 'ehp_pttype_val', 'ehp_claim_type', 'ehp_default_cc',
      'inc_ovstdiag', 'inc_visit_pttype', 'inc_nhso_agent', 'inc_nhso_confirm'
    ];

    let allVisits = [];
    let visibleVisits = [];
    let checkedMap = {};
    let doneStepMap = {};
    let currentTab = 'split';
    let parts = {};

    function saveSettings() {
      const data = {};
      SETTING_IDS.forEach(id => {
        const el = document.getElementById(id);
        if (!el) return;
        data[id] = el.type === 'checkbox' ? el.checked : el.value;
      });
      localStorage.setItem(STORAGE_KEY, JSON.stringify(data));
    }

    function loadSettings() {
      try {
        const raw = localStorage.getItem(STORAGE_KEY);
        if (!raw) return;
        const data = JSON.parse(raw);
        SETTING_IDS.forEach(id => {
          const el = document.getElementById(id);
          if (!el || !(id in data)) return;
          if (el.type === 'checkbox') el.checked = Boolean(data[id]);
          else el.value = data[id];
        });
      } catch (_) {}
    }

    function resetSettings() {
      localStorage.removeItem(STORAGE_KEY);
      location.reload();
    }

    function onSettingChange() {
      saveSettings();
      generateSQL();
    }

    function toIsoDate(d) {
      return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
    }

    function formatThaiDate(iso) {
      if (!iso || !iso.includes('-')) return iso || '-';
      const [y, m, d] = iso.split('-');
      return `${d}/${m}/${parseInt(y, 10) + 543}`;
    }

    function setQuickRange(startOffset, endOffset) {
      const s = new Date();
      s.setDate(s.getDate() + startOffset);
      const e = new Date();
      e.setDate(e.getDate() + endOffset);
      document.getElementById('start_date').value = toIsoDate(s);
      document.getElementById('end_date').value = toIsoDate(e);
      fetchVisits();
    }

    function setThisMonth() {
      const now = new Date();
      const first = new Date(now.getFullYear(), now.getMonth(), 1);
      document.getElementById('start_date').value = toIsoDate(first);
      document.getElementById('end_date').value = toIsoDate(now);
      fetchVisits();
    }

    function getDbPayload() {
      return {
        host: document.getElementById('db_host').value.trim(),
        port: parseInt(document.getElementById('db_port').value, 10) || 3333,
        database: document.getElementById('db_name').value.trim(),
        user: document.getElementById('db_user').value.trim(),
        password: document.getElementById('db_pass').value
      };
    }

    function showConnStatus(ok, msg) {
      const badge = document.getElementById('connBadge');
      const el = document.getElementById('connMsg');
      el.classList.remove('hidden', 'text-emerald-600', 'text-red-600');
      el.classList.add(ok ? 'text-emerald-600' : 'text-red-600');
      el.textContent = msg;
      badge.className = ok
        ? 'px-3 py-1 rounded-full text-xs font-medium bg-emerald-100 text-emerald-700'
        : 'px-3 py-1 rounded-full text-xs font-medium bg-red-100 text-red-700';
      badge.textContent = ok ? 'เชื่อมต่อ JHCIS แล้ว' : 'เชื่อมต่อไม่สำเร็จ';
    }

    async function testConnection() {
      saveSettings();
      const payload = { ...getDbPayload(), hcode: getCurrentHcode() };
      const res = await fetch('/api/test', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      const data = await res.json();
      if (data.ok && data.hcode) {
        syncDetectedHcode(data.hcode);
        generateSQL();
        refreshLicenseCheck(false);
      }
      showConnStatus(data.ok, data.message);
    }

    async function fetchVisits() {
      saveSettings();
      const btn = document.getElementById('btnFetch');
      btn.disabled = true;
      btn.textContent = 'กำลังดึงข้อมูล...';
      doneStepMap = {};

      let sDate = document.getElementById('start_date').value;
      let eDate = document.getElementById('end_date').value || sDate;
      if (sDate && eDate && sDate > eDate) {
        [sDate, eDate] = [eDate, sDate];
        document.getElementById('start_date').value = sDate;
        document.getElementById('end_date').value = eDate;
      }

      try {
        const payload = { ...getDbPayload(), start_date: sDate, end_date: eDate };
        const res = await fetch('/api/visits', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload)
        });
        const data = await res.json();
        if (!data.ok) {
          showConnStatus(false, data.message);
          return;
        }
        allVisits = data.rows;
        checkedMap = {};
        allVisits.forEach(r => { checkedMap[r.visit_key] = true; });
        const epCount = allVisits.filter(r => r.auth_code).length;
        const dayCount = new Set(allVisits.map(r => r.vstdate)).size;
        showConnStatus(true, `ดึงข้อมูลสำเร็จ ${allVisits.length} Visit (${dayCount} วัน | มีเลข EP ${epCount} รายการ)`);
        document.getElementById('checkAll').checked = true;
        applyFiltersAndRender();
      } catch (e) {
        showConnStatus(false, 'Error: ' + e.message);
      } finally {
        btn.disabled = false;
        btn.textContent = 'ดึงข้อมูลผู้มารับบริการ';
      }
    }

    function applyFiltersAndRender() {
      const onlyEP = document.getElementById('filterOnlyEP').checked;
      const allowMulti = document.getElementById('allowMultiVisit').checked;

      let list = allVisits.slice();
      if (onlyEP) {
        list = list.filter(v => v.auth_code && v.auth_code.toUpperCase().startsWith('EP'));
      }

      if (!allowMulti) {
        // เลือก 1 Visit ต่อคนต่อวัน โดยให้สิทธิ์ Visit ที่มีเลข EP ล่าสุดก่อน
        const bestByDayCid = new Map();
        for (const v of list) {
          const mapKey = `${v.vstdate}_${v.cid}`;
          const prev = bestByDayCid.get(mapKey);
          if (!prev) {
            bestByDayCid.set(mapKey, v);
          } else {
            const prevHasEP = Boolean(prev.auth_code);
            const currHasEP = Boolean(v.auth_code);
            if ((!prevHasEP && currHasEP) || (prevHasEP === currHasEP && v.visitno > prev.visitno)) {
              bestByDayCid.set(mapKey, v);
            }
          }
        }
        visibleVisits = Array.from(bestByDayCid.values());
      } else {
        visibleVisits = list;
      }

      renderTable();
      generateSQL();
    }

    function renderTable() {
      const tbody = document.getElementById('patientBody');
      if (!visibleVisits.length) {
        tbody.innerHTML = '<tr><td colspan="14" class="p-6 text-center text-slate-400">ไม่พบรายการตามเงื่อนไขที่เลือก</td></tr>';
        updateCount();
        return;
      }
      tbody.innerHTML = visibleVisits.map((v) => {
        const bp = (v.bps !== null && v.bpd !== null) ? `${v.bps}/${v.bpd}` : '-';
        const tbw = `${v.temperature !== null ? v.temperature : '-'} / ${v.bw !== null ? v.bw : '-'}`;
        const secDx = (v.sec_dx || []).map(d => d.icd10).join(', ') || '-';
        const isChecked = checkedMap[v.visit_key] !== false;
        const epBadge = v.auth_code
          ? `<span class="px-1.5 py-0.5 rounded bg-emerald-100 text-emerald-800 font-semibold">${v.auth_code}</span>`
          : `<span class="text-slate-400">-</span>`;
        return `
          <tr class="hover:bg-slate-50">
            <td class="p-2 text-center"><input type="checkbox" ${isChecked ? 'checked' : ''} onchange="toggleRow('${v.visit_key}', this.checked)" class="rounded" /></td>
            <td class="p-2 font-mono text-slate-700">${formatThaiDate(v.vstdate)}</td>
            <td class="p-2 font-mono text-slate-700">${v.vsttime}</td>
            <td class="p-2 font-mono">${v.cid}</td>
            <td class="p-2 font-medium">${escapeHtml(v.fullname)}</td>
            <td class="p-2 font-mono">${epBadge}</td>
            <td class="p-2 font-mono text-slate-600">${escapeHtml(v.rightcode || '-')} / ${escapeHtml(v.rightno || '-')}</td>
            <td class="p-2 max-w-[160px] truncate" title="${escapeAttr(v.symptoms)}">${escapeHtml(v.symptoms || '-')}</td>
            <td class="p-2 font-mono">${bp}</td>
            <td class="p-2 font-mono">${tbw}</td>
            <td class="p-2 font-mono font-semibold text-blue-700">${v.pdx || '-'}</td>
            <td class="p-2 font-mono text-slate-500">${secDx}</td>
            <td class="p-2 text-right font-mono">${Number(v.income || 0).toFixed(0)}</td>
            <td class="p-2 text-slate-600">${escapeHtml(v.provider_name || v.username || '-')}</td>
          </tr>
        `;
      }).join('');
      updateCount();
    }

    function escapeAttr(s) {
      return String(s || '').replace(/"/g, '&quot;');
    }

    function escapeHtml(text) {
      return String(text || '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
    }

    function toggleRow(visitKey, checked) {
      checkedMap[visitKey] = checked;
      updateCount();
      generateSQL();
    }

    function toggleAll(checked) {
      visibleVisits.forEach(v => { checkedMap[v.visit_key] = checked; });
      renderTable();
      generateSQL();
    }

    function updateCount() {
      const sel = visibleVisits.filter(v => checkedMap[v.visit_key] !== false);
      const selEP = sel.filter(v => v.auth_code).length;
      document.getElementById('summaryCount').textContent = `แสดง ${visibleVisits.length} | เลือก ${sel.length} (มี EP ${selEP})`;
    }

    function qStr(val) {
      if (val === null || val === undefined || String(val).trim() === '') return 'NULL';
      return `'${String(val).trim().replace(/\\/g, '\\\\').replace(/'/g, "''")}'`;
    }

    function qStrOrEmpty(val) {
      if (val === null || val === undefined) return "''";
      return `'${String(val).trim().replace(/\\/g, '\\\\').replace(/'/g, "''")}'`;
    }

    function qNum(val, fallback = 'NULL') {
      if (val === null || val === undefined || val === '' || isNaN(Number(val))) return fallback;
      return String(Number(val));
    }

    function makeVN(targetDate, vsttime) {
      const [y, m, d] = targetDate.split('-');
      const by = String((parseInt(y, 10) + 543) % 100).padStart(2, '0');
      const t = vsttime.replace(/:/g, '');
      return `${by}${m}${d}${t}`;
    }

    function buildSrcCTE(selected, cfg) {
      const dayCounter = {};
      return selected.map((v) => {
        const effDate = cfg.overrideDate || v.vstdate;
        dayCounter[effDate] = (dayCounter[effDate] || 0) + 1;
        const dayRn = dayCounter[effDate];
        const vn = makeVN(effDate, v.vsttime);
        const ovstost = cfg.ovstostMode === 'auto' ? (v.pdx ? '01' : '00') : cfg.ovstostMode;
        const visitType = cfg.visitTypeMode === 'auto' ? v.auto_visit_type : cfg.visitTypeMode;
        const cc = v.symptoms || cfg.defaultCC || '';
        const sec = (v.sec_dx || []).map(d => d.icd10);
        return `  SELECT ${dayRn} AS day_rn, ${qStr(vn)} AS vn, ${qStr(v.cid)} AS cid, ${qStr(effDate)} AS vstdate, ${qStr(v.vsttime)} AS vsttime, ${qStr(ovstost)} AS ovstost, ${qStr(visitType)} AS visit_type, ${qStr(v.rightno)} AS rightno, ${qStr(v.hosmain)} AS hospmain, ${qStr(v.hossub)} AS hospsub, ${qStr(v.auth_code)} AS auth_code, ${qStr(v.nhso_seq)} AS nhso_seq, ${qStr(cc)} AS cc, ${qStr(v.diagnote)} AS pe, ${qNum(v.bps)} AS bps, ${qNum(v.bpd)} AS bpd, ${qNum(v.temperature)} AS temperature, ${qNum(v.bw)} AS bw, ${qNum(v.height)} AS height, ${qNum(v.pulse)} AS pulse, ${qNum(v.rr)} AS rr, ${qNum(v.waist)} AS waist, ${qStr(v.pdx)} AS pdx, ${qStr(sec[0])} AS dx0, ${qStr(sec[1])} AS dx1, ${qStr(sec[2])} AS dx2, ${qStr(sec[3])} AS dx3, ${qStr(sec[4])} AS dx4, ${qStr(sec[5])} AS dx5, ${qNum(v.income, '0')} AS income, ${qNum(v.paid_money, '0')} AS paid_money, ${qNum(v.rcpt_money, '0')} AS rcpt_money`;
      }).join('\n  UNION ALL\n');
    }

    function generateSQL() {
      const selected = visibleVisits.filter(v => checkedMap[v.visit_key] !== false);
      const overrideDate = document.getElementById('ehp_override_date').value.trim();
      const sDateInput = document.getElementById('start_date').value;
      const eDateInput = document.getElementById('end_date').value || sDateInput;
      const allowMulti = document.getElementById('allowMultiVisit').checked;

      let minDate = overrideDate || sDateInput;
      let maxDate = overrideDate || eDateInput;
      if (selected.length && !overrideDate) {
        const effDates = selected.map(v => v.vstdate).sort();
        minDate = effDates[0];
        maxDate = effDates[effDates.length - 1];
      }

      const cfg = {
        overrideDate,
        minDate,
        maxDate,
        hcode: document.getElementById('ehp_hcode').value.trim() || '02506',
        spclty: document.getElementById('ehp_spclty').value.trim() || '01',
        mainDep: document.getElementById('ehp_main_dep').value.trim() || '004',
        curDep: document.getElementById('ehp_cur_dep').value.trim() || '004',
        priority: parseInt(document.getElementById('ehp_priority').value, 10) || 0,
        doctor: document.getElementById('ehp_doctor').value.trim(),
        staff: document.getElementById('ehp_staff').value.trim() || 'สิรภพ แก้วทิพย์',
        hospDepId: document.getElementById('ehp_hosp_dep_id').value.trim(),
        pttypeCheck: document.getElementById('ehp_pttype_check').value || 'Y',
        ovstostMode: document.getElementById('ehp_ovstost').value,
        visitTypeMode: document.getElementById('ehp_visit_type').value,
        pttypeMode: document.getElementById('ehp_pttype_mode').value,
        pttypeVal: document.getElementById('ehp_pttype_val').value.trim() || '99',
        claimType: document.getElementById('ehp_claim_type').value.trim() || 'PG0060001',
        defaultCC: document.getElementById('ehp_default_cc').value.trim(),
        incOvstDiag: document.getElementById('inc_ovstdiag').checked,
        incVisitPttype: document.getElementById('inc_visit_pttype').checked,
        incNhsoAgent: document.getElementById('inc_nhso_agent').checked,
        incNhsoConfirm: document.getElementById('inc_nhso_confirm').checked
      };

      const staffLookupSQL = `SELECT IFNULL(
    (SELECT loginname FROM opduser WHERE loginname = ${qStrOrEmpty(cfg.staff)} OR name LIKE ${qStrOrEmpty('%' + cfg.staff + '%')} LIMIT 1),
    ${qStrOrEmpty(cfg.staff)}
  ) AS staff_login`;

      parts.check = `-- เช็กยอดรวมทุกตารางในช่วง ${minDate} ถึง ${maxDate} (กดปุ่ม Run)
SELECT 'ovst' AS tbl, COUNT(*) AS total FROM ovst WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}'
UNION ALL
SELECT 'opdscreen', COUNT(*) FROM opdscreen WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}'
UNION ALL
SELECT 'ovst_seq (ตรวจสิทธิ+สาขา)', COUNT(*) FROM ovst_seq q INNER JOIN ovst o ON q.vn = o.vn WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND q.hospital_department_id IS NOT NULL
UNION ALL
SELECT 'ovstdiag', COUNT(*) FROM ovstdiag WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}'
UNION ALL
SELECT 'vn_stat', COUNT(*) FROM vn_stat WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}'
UNION ALL
SELECT 'ptdepart', COUNT(*) FROM ptdepart d INNER JOIN ovst o ON d.vn = o.vn WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
UNION ALL
SELECT 'visit_pttype (มี EP)', COUNT(*) FROM visit_pttype vp INNER JOIN ovst o ON vp.vn = o.vn WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND vp.auth_code LIKE 'EP%'
UNION ALL
SELECT 'nhso_smartcard_agent', COUNT(*) FROM nhso_smartcard_agent a INNER JOIN ovst o ON a.vn = o.vn WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
UNION ALL
SELECT 'nhso_confirm_privilege', COUNT(*) FROM nhso_confirm_privilege c INNER JOIN ovst o ON c.vn = o.vn WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}';

-- เช็กยอดแยกรายวัน (คัดลอกรันแยกด้วยปุ่ม Run):
-- SELECT vstdate, COUNT(*) AS total FROM ovst WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}' GROUP BY vstdate ORDER BY vstdate;`;

      if (!selected.length) {
        parts.ovst = parts.opdscreen = parts.ovst_seq = parts.ovstdiag = parts.vn_stat = parts.ptdepart = parts.visit_pttype = parts.nhso_agent = parts.nhso_confirm = parts.ep_sync = '';
        renderSQLView();
        return;
      }

      const srcSQL = buildSrcCTE(selected, cfg);
      const pttypeExpr = cfg.pttypeMode === 'force'
        ? qStrOrEmpty(cfg.pttypeVal)
        : `IFNULL(NULLIF(p.pttype, ''), ${qStrOrEmpty(cfg.pttypeVal)})`;
      const dupCheck = allowMulti
        ? `WHERE NOT EXISTS (SELECT 1 FROM ovst x WHERE x.vn = src.vn)`
        : `WHERE NOT EXISTS (SELECT 1 FROM ovst x WHERE x.vn = src.vn)\n  AND NOT EXISTS (SELECT 1 FROM ovst x WHERE x.hn = p.hn AND x.vstdate = src.vstdate)`;

      // 1. ovst (รันคิวแยกรายวัน + ดึง loginname เจ้าหน้าที่ส่งตรวจอัตโนมัติ)
      parts.ovst = `INSERT INTO ovst (
  hos_guid, vn, hn, vstdate, vsttime, oqueue, ovstist, ovstost,
  pttype, pttypeno, hospmain, hospsub, spclty, main_dep, cur_dep,
  main_dep_queue, pt_subtype, pt_priority, visit_type, doctor, staff, hcode
)
SELECT
  CONCAT('{', UPPER(UUID()), '}'),
  src.vn,
  p.hn,
  src.vstdate,
  src.vsttime,
  IFNULL(m.max_q, 0) + src.day_rn,
  '01',
  src.ovstost,
  ${pttypeExpr},
  IFNULL(NULLIF(src.rightno, ''), p.cid),
  src.hospmain,
  src.hospsub,
  ${qStrOrEmpty(cfg.spclty)},
  ${qStrOrEmpty(cfg.mainDep)},
  ${qStrOrEmpty(cfg.curDep)},
  IFNULL(m.max_q, 0) + src.day_rn,
  0,
  ${cfg.priority},
  src.visit_type,
  ${qStr(cfg.doctor)},
  stf.staff_login,
  ${qStrOrEmpty(cfg.hcode)}
FROM (
${srcSQL}
) src
INNER JOIN patient p ON p.cid = src.cid
LEFT JOIN (
  SELECT vstdate, IFNULL(MAX(oqueue), 0) AS max_q
  FROM ovst
  WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}'
  GROUP BY vstdate
) m ON m.vstdate = src.vstdate
CROSS JOIN (
  ${staffLookupSQL}
) stf
${dupCheck};`;

      // 2. opdscreen
      parts.opdscreen = `INSERT INTO opdscreen (
  hos_guid, vn, hn, vstdate, vsttime, cc, bps, bpd, temperature, bw, height, pulse, rr, waist, pe
)
SELECT
  CONCAT('{', UPPER(UUID()), '}'),
  o.vn, o.hn, o.vstdate, o.vsttime,
  src.cc, src.bps, src.bpd, src.temperature, src.bw, src.height, src.pulse, src.rr, src.waist, src.pe
FROM (
${srcSQL}
) src
INNER JOIN ovst o ON o.vn = src.vn
LEFT JOIN opdscreen s ON s.vn = o.vn
WHERE s.vn IS NULL;`;

      // 3. ovst_seq (เติมสาขาที่ส่งตรวจ + การตรวจสอบสิทธิอัตโนมัติ)
      const hospDepExpr = cfg.hospDepId ? String(parseInt(cfg.hospDepId, 10) || 1) : 'm.hosp_dep_id';
      const statusIdExpr = cfg.pttypeCheck === 'Y' ? 'pcs.status_id' : 'NULL';
      const checkDtExpr = cfg.pttypeCheck === 'Y' ? "CONCAT(o.vstdate, ' ', o.vsttime)" : 'NULL';
      const checkStaffExpr = cfg.pttypeCheck === 'Y' ? 'o.staff' : 'NULL';

      parts.ovst_seq = `INSERT INTO ovst_seq (
  vn, seq_id, hospital_department_id,
  pttype_check, pttype_check_status_id, pttype_check_datetime, pttype_check_staff,
  register_depcode, update_datetime, hos_guid
)
SELECT
  o.vn,
  m.max_seq + (@s := @s + 1),
  ${hospDepExpr},
  ${qStrOrEmpty(cfg.pttypeCheck)},
  ${statusIdExpr},
  ${checkDtExpr},
  ${checkStaffExpr},
  o.main_dep,
  NOW(),
  CONCAT('{', UPPER(UUID()), '}')
FROM ovst o
LEFT JOIN ovst_seq q ON o.vn = q.vn
CROSS JOIN (
  SELECT
    IFNULL(MAX(seq_id), 0) AS max_seq,
    IFNULL(MAX(hospital_department_id), 1) AS hosp_dep_id
  FROM ovst_seq
) m
CROSS JOIN (
  SELECT IFNULL(MIN(pttype_check_status_id), 1) AS status_id
  FROM pttype_check_status
  WHERE pttype_check_status_name LIKE '%ตรวจสอบแล้ว%'
) pcs
CROSS JOIN (SELECT @s := 0) vars
WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND q.vn IS NULL;`;

      // 4. ovstdiag
      const diagRows = [];
      selected.forEach(v => {
        const effDate = cfg.overrideDate || v.vstdate;
        const vn = makeVN(effDate, v.vsttime);
        if (v.pdx) {
          diagRows.push(`  SELECT ${qStr(vn)} AS vn, ${qStr(v.pdx)} AS icd10, '1' AS diagtype`);
        }
        (v.sec_dx || []).forEach(d => {
          if (d.icd10) {
            diagRows.push(`  SELECT ${qStr(vn)} AS vn, ${qStr(d.icd10)} AS icd10, ${qStr(d.diagtype || '2')} AS diagtype`);
          }
        });
      });

      if (cfg.incOvstDiag && diagRows.length) {
        parts.ovstdiag = `INSERT INTO ovstdiag (
  ovst_diag_id, vn, icd10, hn, vstdate, vsttime, diagtype, doctor, hos_guid
)
SELECT
  m.max_id + (@d := @d + 1),
  o.vn,
  src.icd10,
  o.hn,
  o.vstdate,
  o.vsttime,
  src.diagtype,
  ${qStr(cfg.doctor)},
  CONCAT('{', UPPER(UUID()), '}')
FROM (
${diagRows.join('\n  UNION ALL\n')}
) src
INNER JOIN ovst o ON o.vn = src.vn
CROSS JOIN (SELECT IFNULL(MAX(ovst_diag_id), 0) AS max_id FROM ovstdiag) m
CROSS JOIN (SELECT @d := 0) vars
WHERE NOT EXISTS (
  SELECT 1 FROM ovstdiag x WHERE x.vn = o.vn AND x.icd10 = src.icd10
);`;
      } else {
        parts.ovstdiag = '';
      }

      // 5. vn_stat
      parts.vn_stat = `INSERT INTO vn_stat (
  vn, hn, vstdate, pttype, pttypeno, hospmain, hospsub, cid, sex,
  age_y, age_m, age_d, count_in_day, count_in_month, count_in_year,
  pdx, dx0, dx1, dx2, dx3, dx4, dx5, dx_doctor, spclty,
  income, uc_money, paid_money, rcpt_money, hcode
)
SELECT
  o.vn,
  o.hn,
  o.vstdate,
  o.pttype,
  o.pttypeno,
  o.hospmain,
  o.hospsub,
  p.cid,
  p.sex,
  IFNULL(TIMESTAMPDIFF(YEAR, p.birthday, o.vstdate), 0),
  IFNULL(TIMESTAMPDIFF(MONTH, p.birthday, o.vstdate) % 12, 0),
  IFNULL(DATEDIFF(o.vstdate, DATE_ADD(DATE_ADD(p.birthday, INTERVAL TIMESTAMPDIFF(YEAR, p.birthday, o.vstdate) YEAR), INTERVAL (TIMESTAMPDIFF(MONTH, p.birthday, o.vstdate) % 12) MONTH)), 0),
  (SELECT COUNT(*) FROM ovst c WHERE c.hn = o.hn AND c.vstdate = o.vstdate),
  (SELECT COUNT(*) FROM ovst c WHERE c.hn = o.hn AND YEAR(c.vstdate) = YEAR(o.vstdate) AND MONTH(c.vstdate) = MONTH(o.vstdate)),
  (SELECT COUNT(*) FROM ovst c WHERE c.hn = o.hn AND YEAR(c.vstdate) = YEAR(o.vstdate)),
  src.pdx, src.dx0, src.dx1, src.dx2, src.dx3, src.dx4, src.dx5,
  ${qStr(cfg.doctor)},
  o.spclty,
  src.income,
  GREATEST(src.income - src.paid_money, 0),
  src.paid_money,
  src.rcpt_money,
  o.hcode
FROM (
${srcSQL}
) src
INNER JOIN ovst o ON o.vn = src.vn
INNER JOIN patient p ON p.hn = o.hn
LEFT JOIN vn_stat v ON v.vn = o.vn
WHERE v.vn IS NULL;`;

      // 6. ptdepart
      parts.ptdepart = `INSERT INTO ptdepart (vn, depcode, intime, status, outdepcode, hos_guid)
SELECT
  o.vn,
  o.main_dep,
  o.vsttime,
  '1',
  o.cur_dep,
  CONCAT('{', UPPER(UUID()), '}')
FROM ovst o
LEFT JOIN ptdepart d ON o.vn = d.vn
WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND d.vn IS NULL;`;

      // 7. visit_pttype (หลักสำหรับแสดง Auth Code + Claim Code โดยไม่ทับ pttypeno)
      if (cfg.incVisitPttype) {
        parts.visit_pttype = `INSERT INTO visit_pttype (
  vn, pttype, pttype_number, pttype_order, staff,
  pttypeno, hospmain, hospsub, auth_code, claim_code,
  rcpt_amount, debt_amount, paid_amount, update_datetime, hos_guid
)
SELECT
  o.vn,
  o.pttype,
  1,
  1,
  o.staff,
  o.pttypeno,
  o.hospmain,
  o.hospsub,
  LEFT(src.auth_code, 15),
  LEFT(src.auth_code, 25),
  src.rcpt_money,
  GREATEST(src.income - src.paid_money, 0),
  src.paid_money,
  NOW(),
  CONCAT('{', UPPER(UUID()), '}')
FROM (
${srcSQL}
) src
INNER JOIN ovst o ON o.vn = src.vn
ON DUPLICATE KEY UPDATE
  auth_code = IF(VALUES(auth_code) IS NOT NULL AND VALUES(auth_code) != '', VALUES(auth_code), visit_pttype.auth_code),
  claim_code = IF(VALUES(claim_code) IS NOT NULL AND VALUES(claim_code) != '', VALUES(claim_code), visit_pttype.claim_code),
  update_datetime = NOW();`;
      } else {
        parts.visit_pttype = '';
      }

      const withEP = selected.filter(v => v.auth_code);

      // 8. nhso_smartcard_agent
      if (cfg.incNhsoAgent && withEP.length) {
        parts.nhso_agent = `INSERT INTO nhso_smartcard_agent (
  nhso_smartcard_agent_id, vn, pid, claim_type, created_datetime, claim_code
)
SELECT
  m.max_id + (@nsa := @nsa + 1),
  o.vn,
  src.cid,
  ${qStrOrEmpty(cfg.claimType)},
  CONCAT(o.vstdate, ' ', o.vsttime),
  src.auth_code
FROM (
${srcSQL}
) src
INNER JOIN ovst o ON o.vn = src.vn
CROSS JOIN (SELECT IFNULL(MAX(nhso_smartcard_agent_id), 0) AS max_id FROM nhso_smartcard_agent) m
CROSS JOIN (SELECT @nsa := 0) vars
WHERE src.auth_code IS NOT NULL
  AND src.auth_code != ''
  AND NOT EXISTS (SELECT 1 FROM nhso_smartcard_agent x WHERE x.vn = o.vn);`;
      } else {
        parts.nhso_agent = '';
      }

      // 9. nhso_confirm_privilege
      if (cfg.incNhsoConfirm && withEP.length) {
        parts.nhso_confirm = `INSERT INTO nhso_confirm_privilege (
  nhso_confirm_privilege_id, vn, nhso_seq, nhso_authen_code,
  nhso_requst_datetime, nhso_response_datetime,
  confirm_staff, nhso_status,
  nhso_total_amount, nhso_privilege_amount, nhso_cash_amount, pttype
)
SELECT
  m.max_id + (@ncp := @ncp + 1),
  o.vn,
  src.nhso_seq,
  LEFT(src.auth_code, 20),
  CONCAT(o.vstdate, ' ', o.vsttime),
  CONCAT(o.vstdate, ' ', o.vsttime),
  o.staff,
  'Y',
  src.income,
  GREATEST(src.income - src.paid_money, 0),
  src.paid_money,
  o.pttype
FROM (
${srcSQL}
) src
INNER JOIN ovst o ON o.vn = src.vn
CROSS JOIN (SELECT IFNULL(MAX(nhso_confirm_privilege_id), 0) AS max_id FROM nhso_confirm_privilege) m
CROSS JOIN (SELECT @ncp := 0) vars
WHERE src.auth_code IS NOT NULL
  AND src.auth_code != ''
  AND NOT EXISTS (SELECT 1 FROM nhso_confirm_privilege x WHERE x.vn = o.vn);`;
      } else {
        parts.nhso_confirm = '';
      }

      // เติมเฉพาะ EP ย้อนหลัง (จับคู่จาก CID + vstdate รองรับหลายวัน)
      if (withEP.length) {
        const epDedup = new Map();
        withEP.forEach(v => {
          const effDate = cfg.overrideDate || v.vstdate;
          epDedup.set(`${effDate}_${v.cid}`, { vstdate: effDate, cid: v.cid, auth_code: v.auth_code });
        });
        const epMapRows = Array.from(epDedup.values())
          .map(e => `  SELECT ${qStr(e.vstdate)} AS vstdate, ${qStr(e.cid)} AS cid, ${qStr(e.auth_code)} AS auth_code`)
          .join('\n  UNION ALL\n');

        parts.ep_sync = `INSERT INTO visit_pttype (
  vn, pttype, pttype_number, pttype_order, staff,
  pttypeno, hospmain, hospsub, auth_code, claim_code, update_datetime, hos_guid
)
SELECT
  o.vn,
  o.pttype,
  1,
  1,
  o.staff,
  o.pttypeno,
  o.hospmain,
  o.hospsub,
  LEFT(ep.auth_code, 15),
  LEFT(ep.auth_code, 25),
  NOW(),
  CONCAT('{', UPPER(UUID()), '}')
FROM ovst o
INNER JOIN patient p ON p.hn = o.hn
INNER JOIN (
${epMapRows}
) ep ON ep.cid = p.cid AND ep.vstdate = o.vstdate
WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
ON DUPLICATE KEY UPDATE
  auth_code = VALUES(auth_code),
  claim_code = VALUES(claim_code),
  update_datetime = NOW();`;
      } else {
        parts.ep_sync = '-- ไม่มีรายการที่มีเลข EP ในช่วงวันที่เลือก';
      }

      renderSQLView();
    }

    function getCombinedSQL() {
      const list = [
        parts.ovst, parts.opdscreen, parts.ovst_seq, parts.ovstdiag,
        parts.vn_stat, parts.ptdepart, parts.visit_pttype,
        parts.nhso_agent, parts.nhso_confirm
      ].filter(Boolean);
      return list.length ? list.join('\n\n') : '-- ยังไม่มีรายการที่เลือก';
    }

    function switchTab(tab) {
      currentTab = tab;
      ['split', 'all', 'ep_sync', 'check'].forEach(t => {
        const el = document.getElementById('tab_' + t);
        if (t === tab) {
          el.className = 'px-2.5 py-1 rounded-md bg-white shadow-sm font-medium ' + (t === 'ep_sync' ? 'text-emerald-700' : 'text-slate-900');
        } else {
          el.className = 'px-2.5 py-1 rounded-md ' + (t === 'ep_sync' ? 'text-emerald-700 hover:bg-white/60' : 'text-slate-600 hover:bg-white/60');
        }
      });
      renderSQLView();
    }

    function renderSQLView() {
      const viewSingle = document.getElementById('viewSingle');
      const viewSplit = document.getElementById('viewSplit');

      if (currentTab === 'split') {
        viewSingle.classList.add('hidden');
        viewSplit.classList.remove('hidden');
        const steps = [
          { key: 'ovst', title: '1. ovst — ทะเบียนส่งตรวจหลัก + เจ้าหน้าที่ส่งตรวจ (Execute)' },
          { key: 'opdscreen', title: '2. opdscreen — อาการสำคัญ + สัญญาณชีพ (Execute)' },
          { key: 'ovst_seq', title: '3. ovst_seq — ลำดับ Visit + สาขาที่ส่งตรวจ + การตรวจสอบสิทธิ (Execute)' },
          { key: 'ovstdiag', title: '4. ovstdiag — รหัสโรค Primary + โรครอง (Execute)' },
          { key: 'vn_stat', title: '5. vn_stat — สรุปอายุ + นับครั้ง + ค่าใช้จ่าย (Execute)' },
          { key: 'ptdepart', title: '6. ptdepart — คิวจุดรับบริการ (Execute)' },
          { key: 'visit_pttype', title: '7. visit_pttype — Auth Code / EP (หลักหน้าส่งตรวจ) (Execute)' },
          { key: 'nhso_agent', title: '8. nhso_smartcard_agent — ประวัติ EP Agent (Execute)' },
          { key: 'nhso_confirm', title: '9. nhso_confirm_privilege — ปิดสิทธิ์ สปสช./FDH (Execute)' }
        ];
        viewSplit.innerHTML = steps.map(s => {
          const hasSQL = Boolean(parts[s.key]);
          const isDone = Boolean(doneStepMap[s.key]);
          return `
            <div class="border rounded-lg overflow-hidden ${isDone ? 'border-emerald-400 ring-1 ring-emerald-200' : 'border-slate-200'}">
              <div class="flex items-center justify-between ${isDone ? 'bg-emerald-50' : 'bg-slate-100'} px-3 py-1.5 text-xs font-medium">
                <label class="flex items-center gap-2 cursor-pointer">
                  <input type="checkbox" ${isDone ? 'checked' : ''} onchange="markDone('${s.key}', this.checked)" class="rounded text-emerald-600" />
                  <span class="${isDone ? 'text-emerald-800 line-through' : 'text-slate-800'}">${s.title}</span>
                </label>
                <button ${hasSQL ? '' : 'disabled'} onclick="copyStep('${s.key}', this)" class="px-2.5 py-0.5 ${hasSQL ? 'bg-emerald-600 hover:bg-emerald-700 text-white' : 'bg-slate-300 text-slate-500 cursor-not-allowed'} rounded">
                  ${hasSQL ? 'คัดลอก SQL' : 'ไม่มีข้อมูล'}
                </button>
              </div>
              <pre class="p-2.5 text-[11px] bg-slate-900 text-emerald-300 overflow-x-auto max-h-36">${escapeHtml(parts[s.key] || '-- ไม่มีข้อมูลในชุดนี้')}</pre>
            </div>
          `;
        }).join('');
      } else {
        viewSplit.classList.add('hidden');
        viewSingle.classList.remove('hidden');
        if (currentTab === 'check') document.getElementById('sqlOutput').value = parts.check || '';
        else if (currentTab === 'ep_sync') document.getElementById('sqlOutput').value = parts.ep_sync || '';
        else document.getElementById('sqlOutput').value = getCombinedSQL();
      }
    }

    function markDone(key, checked) {
      doneStepMap[key] = checked;
      renderSQLView();
    }

    async function copyStep(key, btn) {
      if (!parts[key]) return;
      await navigator.clipboard.writeText(parts[key]);
      doneStepMap[key] = true;
      btn.textContent = 'คัดลอกแล้ว ✓';
      setTimeout(() => renderSQLView(), 450);
    }

    async function copyMainSQL() {
      let text = getCombinedSQL();
      if (currentTab === 'check') text = parts.check;
      else if (currentTab === 'ep_sync') text = parts.ep_sync;
      if (!text || text.startsWith('--')) return;
      await navigator.clipboard.writeText(text);
      alert('คัดลอกคำสั่ง SQL เรียบร้อยแล้ว');
    }

    function downloadSQL() {
      const text = currentTab === 'ep_sync' ? parts.ep_sync : getCombinedSQL();
      if (!text || text.startsWith('--')) return;
      const s = document.getElementById('start_date').value || 'start';
      const e = document.getElementById('end_date').value || s;
      const rangeTag = s === e ? s : `${s}_to_${e}`;
      const prefix = currentTab === 'ep_sync' ? 'ehp_ep_sync_' : 'ehp_full_import_';
      const blob = new Blob([text], { type: 'text/sql;charset=utf-8' });
      const a = document.createElement('a');
      a.href = URL.createObjectURL(blob);
      a.download = `${prefix}${rangeTag}.sql`;
      a.click();
      URL.revokeObjectURL(a.href);
    }

    loadSettings();
    generateSQL();
  </script>
</body>
</html>
"""

def connect_mysql(cfg):
    return pymysql.connect(
        host=cfg.get("host", "26.62.30.1"),
        port=int(cfg.get("port", 3333)),
        user=cfg.get("user", "root"),
        password=cfg.get("password", ""),
        database=cfg.get("database", "jhcisdb"),
        charset="utf8",
        connect_timeout=5,
        cursorclass=pymysql.cursors.DictCursor
    )

def parse_bp(pressure_str):
    if not pressure_str:
        return None, None
    m = re.search(r"(\d+(?:\.\d+)?)\s*/\s*(\d+(?:\.\d+)?)", str(pressure_str))
    if m:
        return float(m.group(1)), float(m.group(2))
    return None, None

def clean_icd10(code):
    if not code:
        return ""
    return re.sub(r"[^A-Za-z0-9]", "", str(code).upper().replace(".", ""))

def extract_ep_code(*candidates):
    for val in candidates:
        if not val:
            continue
        m = re.search(r"\b(EP[0-9A-Za-z]+)\b", str(val).strip(), re.IGNORECASE)
        if m:
            return m.group(1).upper()
    return ""

def to_float_or_none(val):
    if val is None or str(val).strip() == "":
        return None
    try:
        n = float(val)
        return n if n > 0 else None
    except ValueError:
        return None

def normalize_date_str(val):
    if isinstance(val, datetime):
        return val.date().isoformat()
    if isinstance(val, date):
        return val.isoformat()
    return str(val or "").strip()[:10]

def normalize_time_str(val):
    if val is None:
        return "08:30:00"
    if isinstance(val, timedelta):
        total = int(val.total_seconds()) % 86400
        h, rem = divmod(total, 3600)
        m, s = divmod(rem, 60)
        return f"{h:02d}:{m:02d}:{s:02d}"
    s = str(val).strip()
    m = re.match(r"^(\d{1,2}):(\d{2})(?::(\d{2}))?", s)
    if m:
        return f"{int(m.group(1)):02d}:{int(m.group(2)):02d}:{int(m.group(3) or 0):02d}"
    return "08:30:00"

def is_office_hours(visit_date_str, time_str):
    try:
        dt = datetime.strptime(visit_date_str, "%Y-%m-%d")
        if dt.weekday() >= 5:
            return "O"
        h, m, _ = map(int, time_str.split(":"))
        mins = h * 60 + m
        return "I" if (8 * 60 + 30) <= mins <= (16 * 60 + 30) else "O"
    except Exception:
        return "I"

@app.route("/")
def index():
    return render_template_string(HTML_TEMPLATE, today=date.today().isoformat())

@app.route("/api/test", methods=["POST"])
def api_test():
    cfg = request.get_json(force=True)
    try:
        conn = connect_mysql(cfg)
        with conn.cursor() as cur:
            cur.execute("SELECT DATABASE() AS db, VERSION() AS ver")
            info = cur.fetchone()
        conn.close()
        return jsonify({"ok": True, "message": f"เชื่อมต่อสำเร็จ: {info['db']} (MySQL {info['ver']})"})
    except Exception as e:
        return jsonify({"ok": False, "message": f"เชื่อมต่อไม่สำเร็จ: {str(e)}"})

@app.route("/api/visits", methods=["POST"])
def api_visits():
    cfg = request.get_json(force=True)
    today_iso = date.today().isoformat()
    start_date = cfg.get("start_date") or cfg.get("visit_date") or today_iso
    end_date = cfg.get("end_date") or start_date
    if start_date > end_date:
        start_date, end_date = end_date, start_date

    try:
        conn = connect_mysql(cfg)
        with conn.cursor() as cur:
            cur.execute("SHOW COLUMNS FROM visit")
            vcols = {row["Field"].lower() for row in cur.fetchall()}

            claimcode_expr = "IFNULL(v.claimcode_nhso, '')" if "claimcode_nhso" in vcols else "''"
            closed_expr = "IFNULL(v.nhso_authencode_closed, '')" if "nhso_authencode_closed" in vcols else "''"
            hici_expr = "IFNULL(v.hiciauthen_nhso, '')" if "hiciauthen_nhso" in vcols else "''"
            seq_expr = "IFNULL(v.nhso_seq_closed, '')" if "nhso_seq_closed" in vcols else "''"
            diagnote_expr = "IFNULL(v.diagnote, '')" if "diagnote" in vcols else "''"
            waist_expr = "v.waist" if "waist" in vcols else "NULL"
            money1_expr = "IFNULL(v.money1, 0)" if "money1" in vcols else "0"
            money2_expr = "IFNULL(v.money2, 0)" if "money2" in vcols else "0"
            money3_expr = "IFNULL(v.money3, 0)" if "money3" in vcols else "0"

            sql_visit = f"""
                SELECT
                    v.pcucode,
                    v.visitno,
                    v.visitdate,
                    v.timestart,
                    TRIM(p.idcard) AS cid,
                    CONCAT(IFNULL(p.fname, ''), ' ', IFNULL(p.lname, '')) AS fullname,
                    IFNULL(v.rightcode, '') AS rightcode,
                    IFNULL(v.rightno, '') AS rightno,
                    IFNULL(v.hosmain, '') AS hosmain,
                    IFNULL(v.hossub, '') AS hossub,
                    {claimcode_expr} AS claimcode_nhso,
                    {closed_expr} AS nhso_authencode_closed,
                    {hici_expr} AS hiciauthen_nhso,
                    {seq_expr} AS nhso_seq_closed,
                    IFNULL(v.symptoms, '') AS symptoms,
                    {diagnote_expr} AS diagnote,
                    v.pressure,
                    v.temperature,
                    v.weight,
                    v.height,
                    v.pulse,
                    v.respri,
                    {waist_expr} AS waist,
                    {money1_expr} AS money1,
                    {money2_expr} AS money2,
                    {money3_expr} AS money3,
                    IFNULL(v.username, '') AS username,
                    CONCAT(IFNULL(u.fname, ''), ' ', IFNULL(u.lname, '')) AS provider_name
                FROM visit v
                INNER JOIN person p
                    ON v.pcucodeperson = p.pcucodeperson
                   AND v.pid = p.pid
                LEFT JOIN `user` u
                    ON u.username = v.username
                WHERE v.visitdate BETWEEN %s AND %s
                  AND p.idcard IS NOT NULL
                  AND LENGTH(TRIM(p.idcard)) = 13
                ORDER BY v.visitdate ASC, v.timestart ASC, v.visitno ASC
            """
            cur.execute(sql_visit, (start_date, end_date))
            visit_rows = cur.fetchall()

            if not visit_rows:
                conn.close()
                return jsonify({"ok": True, "rows": []})

            # ดึงรหัสวินิจฉัยโรคทั้งช่วงวันที่
            cur.execute(
                """
                SELECT d.pcucode, d.visitno, d.diagcode, d.dxtype
                FROM visitdiag d
                INNER JOIN visit v
                    ON v.pcucode = d.pcucode
                   AND v.visitno = d.visitno
                WHERE v.visitdate BETWEEN %s AND %s
                ORDER BY d.dxtype ASC
                """,
                (start_date, end_date)
            )
            diag_map = {}
            for d in cur.fetchall():
                key = (d["pcucode"], d["visitno"])
                diag_map.setdefault(key, []).append({
                    "icd10": clean_icd10(d["diagcode"]),
                    "dxtype": str(d["dxtype"] or "01").strip()
                })

            # ดึงยอดรวมค่ายา/ค่าบริการทั้งช่วงวันที่
            cur.execute(
                """
                SELECT d.pcucode, d.visitno, SUM(IFNULL(d.unit, 0) * IFNULL(d.realprice, 0)) AS drug_total
                FROM visitdrug d
                INNER JOIN visit v
                    ON v.pcucode = d.pcucode
                   AND v.visitno = d.visitno
                WHERE v.visitdate BETWEEN %s AND %s
                GROUP BY d.pcucode, d.visitno
                """,
                (start_date, end_date)
            )
            drug_map = {(d["pcucode"], d["visitno"]): float(d["drug_total"] or 0) for d in cur.fetchall()}

        conn.close()

        used_times_by_date = {}
        rows = []

        for r in visit_rows:
            vdate = normalize_date_str(r["visitdate"])
            used_times = used_times_by_date.setdefault(vdate, set())

            t_str = normalize_time_str(r["timestart"])
            h, m, s = map(int, t_str.split(":"))
            sec_total = h * 3600 + m * 60 + s
            while sec_total in used_times:
                sec_total = (sec_total + 1) % 86400
            used_times.add(sec_total)
            uh, rem = divmod(sec_total, 3600)
            um, us = divmod(rem, 60)
            unique_time = f"{uh:02d}:{um:02d}:{us:02d}"

            key = (r["pcucode"], r["visitno"])
            diags = [d for d in diag_map.get(key, []) if d["icd10"]]
            pdx = ""
            sec_dx = []
            for d in diags:
                if d["dxtype"] in ("01", "1") and not pdx:
                    pdx = d["icd10"]
                else:
                    dt_num = d["dxtype"].lstrip("0") or "2"
                    if dt_num not in ("1", "2", "3", "4", "5"):
                        dt_num = "2"
                    sec_dx.append({"icd10": d["icd10"], "diagtype": dt_num})
            if not pdx and sec_dx:
                pdx = sec_dx.pop(0)["icd10"]

            bps, bpd = parse_bp(r["pressure"])
            m1 = float(r["money1"] or 0)
            income = m1 if m1 > 0 else round(drug_map.get(key, 0.0), 2)
            ep_code = extract_ep_code(
                r["claimcode_nhso"],
                r["nhso_authencode_closed"],
                r["hiciauthen_nhso"]
            )

            rows.append({
                "visit_key": f"{r['pcucode']}_{r['visitno']}",
                "visitno": r["visitno"],
                "vstdate": vdate,
                "cid": r["cid"],
                "fullname": (r["fullname"] or "").strip(),
                "vsttime": unique_time,
                "auto_visit_type": is_office_hours(vdate, unique_time),
                "rightcode": r["rightcode"],
                "rightno": r["rightno"],
                "hosmain": r["hosmain"],
                "hossub": r["hossub"],
                "auth_code": ep_code,
                "nhso_seq": (r["nhso_seq_closed"] or "").strip(),
                "symptoms": (r["symptoms"] or "").strip(),
                "diagnote": (r["diagnote"] or "").strip(),
                "bps": bps,
                "bpd": bpd,
                "temperature": to_float_or_none(r["temperature"]),
                "bw": to_float_or_none(r["weight"]),
                "height": to_float_or_none(r["height"]),
                "pulse": to_float_or_none(r["pulse"]),
                "rr": to_float_or_none(r["respri"]),
                "waist": to_float_or_none(r["waist"]),
                "pdx": pdx,
                "sec_dx": sec_dx,
                "income": income,
                "paid_money": float(r["money2"] or 0),
                "rcpt_money": float(r["money3"] or 0),
                "username": r["username"],
                "provider_name": (r["provider_name"] or "").strip()
            })

        return jsonify({"ok": True, "rows": rows})
    except Exception as e:
        return jsonify({"ok": False, "message": f"ดึงข้อมูลไม่สำเร็จ: {str(e)}"})

if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5050, debug=True)