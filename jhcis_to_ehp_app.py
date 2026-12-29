import os
import re
import sys
import json
import hmac
import time
import queue
import socket
import hashlib
import platform
import subprocess
import threading
import urllib.request
import urllib.error
import webbrowser
import ast
import gzip
import base64
import shutil
import zipfile
import tempfile
from collections import defaultdict
from pathlib import Path
from datetime import date, datetime, timedelta

if sys.stdout is None:
    sys.stdout = open(os.devnull, "w", encoding="utf-8")
if sys.stderr is None:
    sys.stderr = open(os.devnull, "w", encoding="utf-8")

from flask import Flask, request, jsonify, render_template_string
import pymysql

CREATE_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)
DETACHED_PROCESS = getattr(subprocess, "DETACHED_PROCESS", 0)
CREATE_NEW_PROCESS_GROUP = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
ACTIVE_SERVER_PORT = 5050
_CLIENT_RECONNECTED = False


def _load_qr_data_uri() -> str:
    candidates = [
        "line.png",
        "qr.png",
    ]
    search_dirs = []
    if getattr(sys, "frozen", False) and hasattr(sys, "_MEIPASS"):
        search_dirs.append(sys._MEIPASS)
        search_dirs.append(os.path.dirname(os.path.abspath(sys.executable)))
    search_dirs.append(os.path.dirname(os.path.abspath(__file__)))
    search_dirs.append(os.getcwd())

    for d in search_dirs:
        for fname in candidates:
            fpath = os.path.join(d, fname)
            if os.path.isfile(fpath):
                try:
                    with open(fpath, "rb") as f:
                        b64 = base64.b64encode(f.read()).decode("ascii").strip()
                    if b64:
                        ext = os.path.splitext(fname)[1].lower()
                        mime = "image/jpeg" if ext in (".jpg", ".jpeg") else "image/png"
                        return f"data:{mime};base64,{b64}"
                except Exception:
                    pass
    return ""


LINE_QR_SRC = _load_qr_data_uri()

app = Flask(__name__)

# ================= ตั้งค่า License Server & ไฟล์ระบบ =================
APP_VERSION = "2.18.4"
APP_NAME = "JHCIS -> EHP Cloud Pro"
LICENSE_SERVER_URL = os.environ.get(
    "EHP_LICENSE_SERVER",
    "https://jhcis-ehp-license-server.sirapop-nick.workers.dev"
).rstrip("/")
# ตั้งค่า GitHub Releases สำหรับอัปเดตอัตโนมัติ (แนะนำให้สร้าง Repo แบบ Public เฉพาะปล่อยไฟล์ .exe เพื่อไม่ต้องใส่ Token ในเครื่องลูกค้า)
GITHUB_OWNER = os.environ.get("EHP_GITHUB_OWNER", "Nicksira").strip()
GITHUB_REPO = os.environ.get("EHP_GITHUB_REPO", "jhcis-ehp-pro-releases").strip()
GITHUB_API_LATEST_URL = f"https://api.github.com/repos/{GITHUB_OWNER}/{GITHUB_REPO}/releases/latest"
GITHUB_WEB_LATEST_URL = f"https://github.com/{GITHUB_OWNER}/{GITHUB_REPO}/releases/latest"
UPDATE_MANIFEST_URL = os.environ.get("EHP_UPDATE_URL", GITHUB_API_LATEST_URL).strip()
UPDATE_STATE_FILE = os.path.join(os.path.expanduser("~"), ".jhcis_ehp_update_state.json")
# ต้องตรงกับ SECRET_KEY ใน Cloudflare Worker
OFFLINE_SECRET_KEY = os.environ.get("EHP_OFFLINE_SECRET", "CHANGE_THIS_TO_A_STRONG_SECRET_KEY_2026")
LICENSE_CACHE_FILE = os.environ.get("EHP_LICENSE_CACHE_FILE", "").strip() or os.path.join(os.path.expanduser("~"), ".jhcis_ehp_license.json")
IS_TEST_SANDBOX = os.environ.get("EHP_TEST_MODE", "").strip().lower() in ("1", "true", "yes")
SETTINGS_FILE = os.path.join(os.path.expanduser("~"), ".jhcis_ehp_settings.json")
ITEM_MAP_FILE = os.path.join(os.path.expanduser("~"), ".jhcis_ehp_item_map.json")
USER_CATALOG_CACHE = os.path.join(os.path.expanduser("~"), ".jhcis_ehp_nhso_catalog.json.gz")
CHROME_PROFILE_DIR = str(Path.home() / ".jhcis_ehp_chrome_profile")
CDP_PORT_FILE = os.path.join(os.path.expanduser("~"), ".jhcis_ehp_cdp_port.txt")
DEFAULT_EHP_URL = "https://sso.moph.go.th/admin/home"
FDH_PORTAL_URL = "https://fdh.moph.go.th/hospital/"
GRACE_DAYS = 7

DEFAULT_SETTINGS = {
    "db_host": "127.0.0.1",
    "db_port": "3333",
    "db_name": "jhcisdb",
    "db_user": "root",
    "db_pass": "123456",
    "ehp_url": DEFAULT_EHP_URL,
    "ehp_cid_pass": "",
    "ehp_hcode": "",
    "ehp_spclty": "98",
    "ehp_main_dep": "004",
    "ehp_cur_dep": "004",
    "ehp_priority": "0",
    "ehp_doctor": "",
    "ehp_staff": "",
    "ehp_hosp_dep_id": "",
    "ehp_pttype_check": "Y",
    "ehp_ovstost": "auto",
    "ehp_visit_type": "auto",
    "ehp_pttype_mode": "ehp_patient",
    "ehp_pttype_val": "99",
    "ehp_claim_type": "PG0060001",
    "ehp_default_cc": "",
    "ehp_default_icode": "",
    "ehp_default_price": "0",
    "ehp_charge_mode": "auto",
    "ehp_drug_tmt_col": "sks_drug_code",
    "ehp_step_delay": "0.2",
    "ehp_speed_mode": "turbo",
    "inc_ovstdiag": True,
    "inc_opitemrece": True,
    "inc_visit_pttype": True,
    "inc_nhso_agent": True,
    "inc_nhso_confirm": True,
}


def find_free_port(preferred=5050, retry_preferred_sec: float = 0.0):
    if retry_preferred_sec > 0 and preferred and preferred > 0:
        deadline = time.time() + retry_preferred_sec
        while time.time() < deadline:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                try:
                    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    s.bind(("127.0.0.1", preferred))
                    return s.getsockname()[1]
                except OSError:
                    time.sleep(0.25)
    for port in (preferred, preferred + 1, preferred + 2, 0):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            try:
                s.bind(("127.0.0.1", port))
                return s.getsockname()[1]
            except OSError:
                continue
    return preferred


def load_app_settings() -> dict:
    merged = dict(DEFAULT_SETTINGS)
    if os.path.exists(SETTINGS_FILE):
        try:
            with open(SETTINGS_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
            if isinstance(saved, dict):
                merged.update(saved)
        except Exception:
            pass
    return merged


def save_app_settings(data: dict):
    if not isinstance(data, dict):
        return
    try:
        current = load_app_settings()
        for k, v in data.items():
            if k in DEFAULT_SETTINGS:
                current[k] = v
        with open(SETTINGS_FILE, "w", encoding="utf-8") as f:
            json.dump(current, f, ensure_ascii=False, indent=2)
    except Exception:
        pass


# ================= License & Hardware Binding =================
def get_hardware_uuid() -> str:
    sys_name = platform.system().lower()
    try:
        if "windows" in sys_name:
            out = subprocess.check_output(
                ["wmic", "csproduct", "get", "uuid"],
                text=True, stderr=subprocess.DEVNULL, timeout=4,
                creationflags=CREATE_NO_WINDOW
            )
            lines = [line.strip() for line in out.splitlines() if line.strip() and "UUID" not in line]
            if lines:
                return lines[0]
        elif "darwin" in sys_name:
            out = subprocess.check_output(
                ["ioreg", "-rd1", "-c", "IOPlatformExpertDevice"],
                text=True, stderr=subprocess.DEVNULL, timeout=4
            )
            m = re.search(r'"IOPlatformUUID"\s*=\s*"([^"]+)"', out)
            if m:
                return m.group(1)
        else:
            for path in ("/etc/machine-id", "/var/lib/dbus/machine-id"):
                if os.path.exists(path):
                    with open(path, "r", encoding="utf-8") as f:
                        val = f.read().strip()
                        if val:
                            return val
    except Exception:
        pass
    return f"{platform.node()}-{platform.machine()}"


_CACHED_MACHINE_ID = ""


def get_machine_id() -> str:
    global _CACHED_MACHINE_ID
    if _CACHED_MACHINE_ID:
        return _CACHED_MACHINE_ID
    raw = f"{get_hardware_uuid()}|{platform.node()}|{platform.system()}|{platform.machine()}"
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16].upper()
    _CACHED_MACHINE_ID = f"MID-{digest[:4]}-{digest[4:8]}-{digest[8:12]}-{digest[12:16]}"
    return _CACHED_MACHINE_ID


def calc_binding_hash(machine_id: str, hcode: str) -> str:
    msg = f"{machine_id.strip().upper()}|{(hcode or '').strip()}|{OFFLINE_SECRET_KEY}"
    return hashlib.sha256(msg.encode("utf-8")).hexdigest()


def calc_step5_hash(machine_id: str, hcode: str, step5_enabled: bool, annual_expires_at: str = "") -> str:
    flag = "1" if step5_enabled else "0"
    exp = (annual_expires_at or "").strip()[:10]
    msg = f"STEP5|{machine_id.strip().upper()}|{(hcode or '').strip()}|{flag}|{exp}|{OFFLINE_SECRET_KEY}"
    return hashlib.sha256(msg.encode("utf-8")).hexdigest()


def _is_annual_date_active(expires_at: str) -> bool:
    exp = (expires_at or "").strip()[:10]
    if not exp:
        return True
    try:
        return date.today() <= datetime.strptime(exp, "%Y-%m-%d").date()
    except ValueError:
        return False


def _extract_step5_from_server(res: dict) -> tuple:
    """อ่านสิทธิ์ฟังก์ชันส่วนที่ 5 (แพ็กเกจรายปี) จากคำตอบของ License Server"""
    if not isinstance(res, dict):
        return False, "", "standard"
    features = res.get("features") if isinstance(res.get("features"), dict) else {}
    raw_flag = (
        res.get("step5_enabled")
        if "step5_enabled" in res else
        features.get("step5", res.get("annual_active", res.get("is_annual", False)))
    )
    if isinstance(raw_flag, str):
        flag = raw_flag.strip().lower() in ("1", "true", "yes", "y", "on", "active")
    else:
        flag = bool(raw_flag)
    exp = str(res.get("annual_expires_at") or res.get("step5_expires_at") or "").strip()[:10]
    plan = str(res.get("plan") or ("annual" if flag else "standard")).strip().lower()
    if flag and exp and not _is_annual_date_active(exp):
        flag = False
    return flag, exp, plan


def verify_offline_key(license_key: str, machine_id: str, hcode: str):
    """
    รองรับ Offline Key ทั้ง 2 แบบ:
    - มาตรฐาน (4 ส่วน): EHP-<HCODE>-<YYYYMMDD|PERM>-<SIG16>
    - รายปีเปิดส่วนที่ 5 (5 ส่วน): EHP-<HCODE>-<YYYYMMDD|PERM>-PRO-<SIG16>
    คืนค่า (ok, message, step5_enabled, annual_expires_at)
    """
    parts = (license_key or "").strip().upper().split("-")
    if len(parts) < 4 or parts[0] != "EHP":
        return False, "รูปแบบ License Key ไม่ถูกต้อง", False, ""

    key_hcode = parts[1].strip()
    exp_token = parts[2].strip()
    has_pro_tier = (len(parts) >= 5 and parts[3].strip() in ("PRO", "ANNUAL"))
    tier_token = parts[3].strip() if has_pro_tier else ""
    key_sig = parts[4].strip() if has_pro_tier else parts[3].strip()
    clean_hcode = (hcode or "").strip()

    if not clean_hcode:
        return False, "กรุณาระบุรหัสหน่วยบริการ (hcode) ก่อนยืนยันคีย์", False, ""
    if key_hcode != clean_hcode:
        return False, f"License Key นี้ผูกกับรหัสหน่วยบริการ {key_hcode} ไม่ตรงกับ {clean_hcode}", False, ""

    expires_at = ""
    if exp_token != "PERM":
        if len(exp_token) != 8 or not exp_token.isdigit():
            return False, "รูปแบบวันหมดอายุใน License Key ไม่ถูกต้อง", False, ""
        expires_at = f"{exp_token[:4]}-{exp_token[4:6]}-{exp_token[6:8]}"
        try:
            exp_date = datetime.strptime(expires_at, "%Y-%m-%d").date()
            if date.today() > exp_date:
                return False, f"License Key หมดอายุเมื่อวันที่ {expires_at}", False, expires_at
        except ValueError:
            return False, "วันหมดอายุใน License Key ไม่ถูกต้อง", False, ""

    payload = (
        f"{machine_id.strip().upper()}|{clean_hcode}|{expires_at}|{tier_token}"
        if has_pro_tier else
        f"{machine_id.strip().upper()}|{clean_hcode}|{expires_at}"
    )
    expected_sig = hmac.new(OFFLINE_SECRET_KEY.encode("utf-8"), payload.encode("utf-8"), hashlib.sha256).hexdigest()[:16].upper()
    if not hmac.compare_digest(key_sig, expected_sig):
        return False, "License Key ไม่ถูกต้องหรือไม่ตรงกับรหัสเครื่องนี้", False, ""

    tier_label = " + รายปี (เปิดส่วนที่ 5)" if has_pro_tier else ""
    return True, f"ยืนยัน License Key สำเร็จ (ผูกเครื่อง + hcode {clean_hcode}{tier_label})", has_pro_tier, (expires_at if has_pro_tier else "")


def load_license_cache() -> dict:
    if not os.path.exists(LICENSE_CACHE_FILE):
        return {}
    try:
        with open(LICENSE_CACHE_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_license_cache(data: dict):
    try:
        with open(LICENSE_CACHE_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    except Exception:
        pass


def http_post_json(url: str, payload: dict, timeout: int = 6) -> dict:
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) JHCIS-EHP-Client/2.0"
        },
        method="POST"
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _read_verified_cached_step5(cache: dict, mid: str, clean_hcode: str) -> tuple:
    raw_flag = bool(cache.get("step5_enabled", False))
    exp = str(cache.get("annual_expires_at") or "").strip()[:10]
    expected_s5 = calc_step5_hash(mid, clean_hcode, raw_flag, exp)
    if cache.get("step5_hash") != expected_s5:
        return False, ""
    if raw_flag and exp and not _is_annual_date_active(exp):
        return False, exp
    return raw_flag, exp


def check_license_state(hcode: str, force_online: bool = False) -> dict:
    mid = get_machine_id()
    cache = load_license_cache()
    clean_hcode = (hcode or "").strip()
    if not clean_hcode and cache.get("machine_id") == mid:
        clean_hcode = (cache.get("hcode") or "").strip()

    expected_bind = calc_binding_hash(mid, clean_hcode)
    valid_cache = (
        bool(clean_hcode)
        and cache.get("bind_hash") == expected_bind
        and cache.get("machine_id") == mid
        and (cache.get("hcode") or "").strip() == clean_hcode
    )

    if valid_cache and cache.get("mode") == "offline" and cache.get("license_key"):
        ok, msg, key_s5, key_exp = verify_offline_key(cache["license_key"], mid, clean_hcode)
        if ok:
            s5_enabled, s5_exp = key_s5, key_exp
            if not s5_enabled:
                cached_s5, cached_exp = _read_verified_cached_step5(cache, mid, clean_hcode)
                s5_enabled, s5_exp = cached_s5, cached_exp
                # หากเปิดเน็ตและกดรีเฟรช/ครบกำหนด 15 นาที ให้ดึงสถานะเปิดส่วนที่ 5 จากหน้า Admin ออนไลน์มาอัปเดตได้ด้วย
                need_sync = force_online
                if not need_sync and LICENSE_SERVER_URL:
                    try:
                        last_dt = datetime.fromisoformat(cache.get("last_verified") or "2000-01-01T00:00:00")
                        if (datetime.utcnow() - last_dt).total_seconds() >= 900:
                            need_sync = True
                    except Exception:
                        need_sync = True
                if need_sync and LICENSE_SERVER_URL:
                    try:
                        res = http_post_json(f"{LICENSE_SERVER_URL}/api/verify", {"machine_id": mid, "hcode": clean_hcode})
                        srv_s5, srv_exp, _ = _extract_step5_from_server(res)
                        s5_enabled, s5_exp = srv_s5, srv_exp
                        updated_cache = dict(cache)
                        updated_cache.update({
                            "step5_enabled": s5_enabled,
                            "annual_expires_at": s5_exp,
                            "step5_hash": calc_step5_hash(mid, clean_hcode, s5_enabled, s5_exp),
                            "last_verified": datetime.utcnow().isoformat()
                        })
                        save_license_cache(updated_cache)
                    except Exception:
                        pass
            return {
                "allowed": True,
                "mode": "offline",
                "machine_id": mid,
                "hcode": clean_hcode,
                "step5_enabled": bool(s5_enabled),
                "annual_expires_at": s5_exp,
                "plan": "annual" if s5_enabled else "standard",
                "message": msg
            }

    if LICENSE_SERVER_URL and clean_hcode:
        if not force_online and valid_cache and cache.get("mode") == "online" and cache.get("last_verified"):
            try:
                last_dt = datetime.fromisoformat(cache["last_verified"])
                # รีเช็กสิทธิ์ออนไลน์อัตโนมัติทุก 15 นาที (หรือทันทีเมื่อผู้ใช้กดปุ่มตรวจสอบสิทธิ์)
                if (datetime.utcnow() - last_dt).total_seconds() < 900:
                    s5_enabled, s5_exp = _read_verified_cached_step5(cache, mid, clean_hcode)
                    return {
                        "allowed": True,
                        "mode": "online",
                        "machine_id": mid,
                        "hcode": clean_hcode,
                        "step5_enabled": bool(s5_enabled),
                        "annual_expires_at": s5_exp,
                        "plan": "annual" if s5_enabled else "standard",
                        "message": "ยืนยันสิทธิ์ออนไลน์แล้ว"
                    }
            except Exception:
                pass

        try:
            res = http_post_json(f"{LICENSE_SERVER_URL}/api/verify", {"machine_id": mid, "hcode": clean_hcode})
            s5_enabled, s5_exp, plan = _extract_step5_from_server(res)
            if res.get("allowed"):
                save_license_cache({
                    "mode": "online",
                    "machine_id": mid,
                    "hcode": clean_hcode,
                    "bind_hash": expected_bind,
                    "step5_enabled": bool(s5_enabled),
                    "annual_expires_at": s5_exp,
                    "step5_hash": calc_step5_hash(mid, clean_hcode, bool(s5_enabled), s5_exp),
                    "plan": plan,
                    "last_verified": datetime.utcnow().isoformat()
                })
                return {
                    "allowed": True,
                    "mode": "online",
                    "machine_id": mid,
                    "hcode": clean_hcode,
                    "step5_enabled": bool(s5_enabled),
                    "annual_expires_at": s5_exp,
                    "plan": plan,
                    "message": res.get("message", "อนุมัติการใช้งานแล้ว")
                }
            return {
                "allowed": False,
                "status": res.get("status", "pending"),
                "machine_id": mid,
                "hcode": clean_hcode,
                "step5_enabled": False,
                "annual_expires_at": "",
                "plan": "standard",
                "message": res.get("message", "ยังไม่ได้รับการอนุมัติ")
            }
        except (urllib.error.URLError, TimeoutError, Exception):
            if valid_cache and cache.get("mode") == "online" and cache.get("last_verified"):
                try:
                    last_dt = datetime.fromisoformat(cache["last_verified"])
                    if datetime.utcnow() - last_dt <= timedelta(days=GRACE_DAYS):
                        s5_enabled, s5_exp = _read_verified_cached_step5(cache, mid, clean_hcode)
                        return {
                            "allowed": True,
                            "mode": "online_grace",
                            "machine_id": mid,
                            "hcode": clean_hcode,
                            "step5_enabled": bool(s5_enabled),
                            "annual_expires_at": s5_exp,
                            "plan": "annual" if s5_enabled else "standard",
                            "message": f"ใช้งานโหมดออฟไลน์ชั่วคราว (ยืนยันล่าสุดเมื่อ {cache['last_verified'][:10]})"
                        }
                except Exception:
                    pass

    return {
        "allowed": False,
        "status": "locked",
        "machine_id": mid,
        "hcode": clean_hcode,
        "step5_enabled": False,
        "annual_expires_at": "",
        "plan": "standard",
        "server_enabled": bool(LICENSE_SERVER_URL),
        "message": "กรุณากรอก License Key หรือส่งคำขออนุมัติสำหรับเครื่องและหน่วยบริการนี้"
    }


# ================= Auto-Update Engine (GitHub Releases Native + Rate-Limit Fallback) =================
class AutoUpdater:
    """
    ระบบตรวจสอบและอัปเดตโปรแกรมอัตโนมัติผ่าน GitHub Releases:
    - ใช้ GitHub Releases API (/releases/latest) พร้อมส่ง ETag (304 Not Modified ไม่กินโควตา API)
    - มีระบบสำรองอัตโนมัติหากติด Rate Limit 403 (ดึงเวอร์ชันจาก Redirect ของ github.com/.../releases/latest)
    - อ่านรายละเอียดการอัปเดตจากช่อง Release Notes บน GitHub มาแสดงใน Pop-up อัตโนมัติ
    - รองรับแท็ก [FORCE] หรือ [บังคับอัปเดต] ใน Release Notes เพื่อบังคับอัปเดตสำหรับเวอร์ชันสำคัญ
    - รองรับการตรวจสอบ SHA-256 จากบรรทัด SHA256: <hash> ใน Release Notes
    - รองรับทั้งไฟล์ .exe (PyInstaller onefile), Setup.exe (Inno Setup), .zip และ .py
    """

    def __init__(self, current_version: str, manifest_url: str, state_file: str,
                 github_owner: str = "", github_repo: str = ""):
        self.current_version = current_version
        self.manifest_url = (manifest_url or "").strip()
        self.state_file = state_file
        self.github_owner = (github_owner or "").strip()
        self.github_repo = (github_repo or "").strip()
        self._lock = threading.Lock()
        self._latest_info = None
        self._status = {
            "state": "idle",        # idle | checking | downloading | verifying | installing | restarting | error | done
            "progress": 0,
            "downloaded_bytes": 0,
            "total_bytes": 0,
            "message": "",
            "error": "",
            "restarting": False,
        }

    @staticmethod
    def parse_version(ver: str) -> tuple:
        nums = re.findall(r"\d+", str(ver or ""))
        if not nums:
            return (0, 0, 0)
        parts = [int(x) for x in nums[:4]]
        while len(parts) < 3:
            parts.append(0)
        return tuple(parts)

    @classmethod
    def is_newer(cls, remote_ver: str, local_ver: str) -> bool:
        return cls.parse_version(remote_ver) > cls.parse_version(local_ver)

    def _load_state(self) -> dict:
        if not os.path.exists(self.state_file):
            return {}
        try:
            with open(self.state_file, "r", encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _save_state(self, patch: dict):
        try:
            cur = self._load_state()
            cur.update(patch)
            with open(self.state_file, "w", encoding="utf-8") as f:
                json.dump(cur, f, ensure_ascii=False, indent=2)
        except Exception:
            pass

    def get_post_update_notice(self) -> dict:
        """ตรวจว่าเพิ่งอัปเดตเสร็จและรีสตาร์ตเข้าเวอร์ชันใหม่หรือไม่ เพื่อแสดง Pop-up แจ้งรายละเอียดการอัปเดต"""
        st = self._load_state()
        pending = st.get("post_update_notice")
        if isinstance(pending, dict):
            target_v = str(pending.get("version") or "").strip()
            if target_v and self.parse_version(self.current_version) >= self.parse_version(target_v):
                self._save_state({"post_update_notice": None, "last_seen_version": self.current_version})
                return {"show": True, "notice": pending}
        return {"show": False, "notice": None}

    def dismiss_version(self, version: str):
        v = str(version or "").strip().lstrip("vV")
        if v:
            self._save_state({"skipped_version": v})
        return {"ok": True}

    def get_status(self) -> dict:
        with self._lock:
            return dict(self._status, current_version=self.current_version)

    def _set_status(self, **kwargs):
        with self._lock:
            self._status.update(kwargs)

    @staticmethod
    def _clean_markdown_line(line: str) -> str:
        s = str(line or "").strip()
        s = re.sub(r"^(?:#+\s*|>\s*|[-*•]\s+)", "", s).strip()
        s = re.sub(r"\*\*([^*]+)\*\*", r"\1", s)
        s = re.sub(r"`([^`]+)`", r"\1", s)
        s = re.sub(r"\[(?:FORCE|บังคับอัปเดต)\]", "", s, flags=re.IGNORECASE).strip()
        return s

    @classmethod
    def _normalize_changelog(cls, raw) -> list:
        if isinstance(raw, list):
            out = []
            for x in raw:
                c = cls._clean_markdown_line(x)
                if c and not re.match(r"^sha256\s*[=:]", c, re.IGNORECASE):
                    out.append(c)
            return out
        if isinstance(raw, str):
            out = []
            for line in raw.splitlines():
                raw_s = line.strip()
                if not raw_s:
                    continue
                if re.match(r"^(?:sha256|checksum)\s*[=:]", raw_s, re.IGNORECASE):
                    continue
                if re.fullmatch(r"[-_=*]{3,}", raw_s):
                    continue
                c = cls._clean_markdown_line(raw_s)
                if c:
                    out.append(c)
            return out
        return []

    @staticmethod
    def _extract_sha256_from_body(body: str) -> str:
        if not body:
            return ""
        m = re.search(r"sha256\s*[=:]\s*([0-9a-fA-F]{64})", body, re.IGNORECASE)
        return m.group(1).lower() if m else ""

    @staticmethod
    def _has_force_flag(title: str, body: str) -> bool:
        blob = f"{title or ''} {body or ''}"
        return bool(re.search(r"\[(?:FORCE|บังคับอัปเดต)\]|#force\b", blob, re.IGNORECASE))

    @classmethod
    def parse_manifest(cls, raw_obj: dict) -> dict:
        if not isinstance(raw_obj, dict):
            return {}

        # 1) รูปแบบ GitHub Releases API (/repos/{owner}/{repo}/releases/latest)
        if "tag_name" in raw_obj and "version" not in raw_obj:
            ver = str(raw_obj.get("tag_name") or "").strip().lstrip("vV")
            raw_title = str(raw_obj.get("name") or f"อัปเดตใหม่เวอร์ชัน v{ver}").strip()
            raw_body = str(raw_obj.get("body") or "")
            force_upd = cls._has_force_flag(raw_title, raw_body)
            clean_title = cls._clean_markdown_line(raw_title) or f"อัปเดตใหม่เวอร์ชัน v{ver}"
            body_sha = cls._extract_sha256_from_body(raw_body)

            assets = raw_obj.get("assets") or []
            portable_exe, installer_exe, dl_zip, dl_py = "", "", "", ""
            asset_sizes = {}
            for a in assets:
                if not isinstance(a, dict):
                    continue
                aname = str(a.get("name") or "").lower()
                aurl = str(a.get("browser_download_url") or "").strip()
                asize = int(a.get("size") or 0)
                if not aurl:
                    continue
                asset_sizes[aurl] = asize
                if aname.endswith(".exe"):
                    if any(k in aname for k in ("setup", "install")):
                        if not installer_exe:
                            installer_exe = aurl
                    elif not portable_exe:
                        portable_exe = aurl
                elif aname.endswith(".zip") and not dl_zip:
                    dl_zip = aurl
                elif aname.endswith(".py") and not dl_py:
                    dl_py = aurl

            dl_exe = portable_exe or installer_exe
            changelog = cls._normalize_changelog(raw_body)
            return {
                "version": ver,
                "title": clean_title,
                "release_date": str(raw_obj.get("published_at") or "")[:10],
                "changelog": changelog or ["ปรับปรุงประสิทธิภาพและความเสถียรของระบบ"],
                "download_url": dl_exe or dl_zip or dl_py or str(raw_obj.get("html_url") or ""),
                "exe_url": dl_exe,
                "installer_url": installer_exe,
                "portable_exe_url": portable_exe,
                "zip_url": dl_zip,
                "py_url": dl_py,
                "asset_sizes": asset_sizes,
                "update_type": "auto",
                "sha256": body_sha,
                "sha256_py": "",
                "force_update": force_upd,
                "release_page_url": str(raw_obj.get("html_url") or ""),
                "source": "github_releases",
            }

        # 2) รูปแบบ Manifest JSON มาตรฐาน (version.json / Cloudflare Worker)
        ver = str(raw_obj.get("version") or raw_obj.get("latest_version") or "").strip().lstrip("vV")
        changelog = cls._normalize_changelog(
            raw_obj.get("changelog") or raw_obj.get("notes") or raw_obj.get("release_notes") or []
        )
        return {
            "version": ver,
            "title": str(raw_obj.get("title") or f"มีเวอร์ชันใหม่ v{ver} พร้อมใช้งาน").strip(),
            "release_date": str(raw_obj.get("release_date") or raw_obj.get("date") or "")[:10],
            "changelog": changelog or ["ปรับปรุงประสิทธิภาพและความเสถียรของระบบ"],
            "download_url": str(raw_obj.get("download_url") or raw_obj.get("exe_url") or raw_obj.get("url") or "").strip(),
            "exe_url": str(raw_obj.get("exe_url") or raw_obj.get("download_url") or "").strip(),
            "installer_url": str(raw_obj.get("installer_url") or "").strip(),
            "portable_exe_url": str(raw_obj.get("portable_exe_url") or "").strip(),
            "zip_url": str(raw_obj.get("zip_url") or "").strip(),
            "py_url": str(raw_obj.get("py_url") or "").strip(),
            "asset_sizes": {},
            "update_type": str(raw_obj.get("update_type") or "auto").strip().lower(),
            "sha256": str(raw_obj.get("sha256") or "").strip().lower(),
            "sha256_py": str(raw_obj.get("sha256_py") or "").strip().lower(),
            "force_update": bool(raw_obj.get("force_update", False)),
            "release_page_url": str(raw_obj.get("release_page_url") or raw_obj.get("download_url") or "").strip(),
            "source": "manifest_json",
        }

    def _pick_download_target(self, info: dict) -> tuple:
        """เลือก URL และโหมดอัปเดตให้ตรงกับรูปแบบที่รันอยู่ (.exe vs .py)"""
        is_frozen = bool(getattr(sys, "frozen", False))
        utype = (info.get("update_type") or "auto").lower()

        if is_frozen:
            url = info.get("portable_exe_url") or info.get("exe_url") or info.get("installer_url") or info.get("download_url") or info.get("zip_url") or ""
            sha = info.get("sha256") or ""
            low = url.lower().split("?")[0]
            if utype == "auto":
                if low.endswith(".zip"):
                    utype = "zip"
                elif low.endswith(".exe") and any(k in os.path.basename(low) for k in ("setup", "install")):
                    utype = "installer"
                elif low.endswith(".exe"):
                    utype = "exe"
                else:
                    utype = "manual"
            return url, utype, sha
        else:
            py_url = info.get("py_url") or ""
            dl_url = info.get("download_url") or ""
            if py_url:
                return py_url, "py", info.get("sha256_py") or info.get("sha256") or ""
            if dl_url.lower().split("?")[0].endswith(".py"):
                return dl_url, "py", info.get("sha256_py") or info.get("sha256") or ""
            if dl_url.lower().split("?")[0].endswith(".zip"):
                return dl_url, "zip", info.get("sha256") or ""
            inst_url = info.get("installer_url") or ""
            if inst_url:
                return inst_url, "installer", info.get("sha256") or ""
            return dl_url, "manual", info.get("sha256") or ""

    def _fetch_github_fallback(self) -> dict:
        """ระบบสำรองเมื่อ GitHub API ติด Rate Limit (403) — ดึงจาก Redirect ของหน้าเว็บ GitHub โดยตรง (ไม่ติดโควตา)"""
        if not self.github_owner or not self.github_repo:
            return {}
        web_latest = f"https://github.com/{self.github_owner}/{self.github_repo}/releases/latest"
        # 1) ลองดึงไฟล์ version.json ที่แนบไว้ใน Latest Release ก่อน (ถ้ามี)
        try:
            vjson_url = f"{web_latest}/download/version.json"
            req = urllib.request.Request(
                vjson_url,
                headers={"User-Agent": f"JHCIS-EHP-Pro/{self.current_version}"},
                method="GET"
            )
            with urllib.request.urlopen(req, timeout=6) as resp:
                if resp.status == 200:
                    return json.loads(resp.read().decode("utf-8", errors="ignore"))
        except Exception:
            pass

        # 2) อ่านเลขเวอร์ชันจาก URL Redirect ของ /releases/latest -> /releases/tag/vX.Y.Z
        try:
            req = urllib.request.Request(
                web_latest,
                headers={"User-Agent": f"JHCIS-EHP-Pro/{self.current_version}"},
                method="HEAD"
            )
            with urllib.request.urlopen(req, timeout=6) as resp:
                final_url = resp.geturl() or ""
            m = re.search(r"/releases/tag/v?([0-9][0-9A-Za-z._-]*)", final_url)
            if m:
                ver = m.group(1)
                return {
                    "version": ver,
                    "title": f"อัปเดตใหม่เวอร์ชัน v{ver}",
                    "release_date": "",
                    "changelog": ["พบเวอร์ชันใหม่บน GitHub Releases (กดดูรายละเอียดหรืออัปเดตได้ทันที)"],
                    "download_url": final_url,
                    "release_page_url": final_url,
                    "update_type": "manual",
                }
        except Exception:
            pass
        return {}

    def check_update(self, manual: bool = False, override_url: str = "") -> dict:
        target_url = (override_url or self.manifest_url or "").strip()
        if not target_url:
            return {
                "ok": False,
                "has_update": False,
                "current_version": self.current_version,
                "message": "ยังไม่ได้ตั้งค่า GitHub Releases URL สำหรับเช็กอัปเดต"
            }

        st = self._load_state()
        headers = {
            "Accept": "application/vnd.github+json, application/json",
            "User-Agent": f"JHCIS-EHP-Pro/{self.current_version}",
        }
        # ส่ง ETag เฉพาะ URL เดิม เพื่อใช้โควตา 304 Not Modified ฟรีบน GitHub API
        cached_etag = st.get("etag") if st.get("etag_url") == target_url else ""
        cached_manifest = st.get("cached_manifest") if st.get("etag_url") == target_url else None
        if cached_etag and isinstance(cached_manifest, dict):
            headers["If-None-Match"] = cached_etag

        raw_obj = None
        try:
            req = urllib.request.Request(target_url, headers=headers, method="GET")
            with urllib.request.urlopen(req, timeout=7) as resp:
                raw_text = resp.read().decode("utf-8", errors="ignore")
                raw_obj = json.loads(raw_text)
                new_etag = resp.headers.get("ETag") or ""
                if new_etag and isinstance(raw_obj, dict):
                    self._save_state({
                        "etag": new_etag,
                        "etag_url": target_url,
                        "cached_manifest": raw_obj
                    })
        except urllib.error.HTTPError as he:
            if he.code == 304 and isinstance(cached_manifest, dict):
                raw_obj = cached_manifest
            elif he.code == 404 and "api.github.com" in target_url:
                return {
                    "ok": True,
                    "has_update": False,
                    "current_version": self.current_version,
                    "message": f"ยังไม่มี Release เผยแพร่บน GitHub ({self.github_owner}/{self.github_repo}) — ปัจจุบันใช้ v{self.current_version}"
                }
            elif he.code == 403 and "api.github.com" in target_url:
                raw_obj = self._fetch_github_fallback()
                if not raw_obj:
                    return {
                        "ok": False,
                        "has_update": False,
                        "current_version": self.current_version,
                        "message": "GitHub API ติดจำกัดคำขอชั่วคราว (403) กรุณาลองเช็กใหม่อีกครั้งในภายหลัง"
                    }
            else:
                return {
                    "ok": False,
                    "has_update": False,
                    "current_version": self.current_version,
                    "message": f"ไม่สามารถติดต่อ GitHub Releases ได้ (HTTP {he.code})"
                }
        except Exception as e:
            return {
                "ok": False,
                "has_update": False,
                "current_version": self.current_version,
                "message": f"ไม่สามารถเชื่อมต่อเซิร์ฟเวอร์อัปเดตได้ ({e})"
            }

        info = self.parse_manifest(raw_obj)
        remote_ver = info.get("version") or ""
        if not remote_ver:
            return {
                "ok": False,
                "has_update": False,
                "current_version": self.current_version,
                "message": "ไม่พบเลขเวอร์ชันในข้อมูล GitHub Release"
            }

        has_update = self.is_newer(remote_ver, self.current_version)
        dl_url, dl_mode, dl_sha = self._pick_download_target(info)
        asset_bytes = int((info.get("asset_sizes") or {}).get(dl_url) or 0)
        info["resolved_url"] = dl_url
        info["resolved_mode"] = dl_mode
        info["resolved_sha256"] = dl_sha
        info["resolved_size_mb"] = round(asset_bytes / (1024 * 1024), 1) if asset_bytes > 0 else 0
        info["can_auto_install"] = bool(dl_url and dl_mode in ("exe", "installer", "py", "zip"))

        with self._lock:
            self._latest_info = info

        skipped = str(st.get("skipped_version") or "").strip().lstrip("vV")
        should_popup = bool(has_update and (manual or info.get("force_update") or skipped != remote_ver))

        return {
            "ok": True,
            "has_update": has_update,
            "should_popup": should_popup,
            "current_version": self.current_version,
            "is_frozen": bool(getattr(sys, "frozen", False)),
            "update": info,
            "message": (
                f"พบเวอร์ชันใหม่ v{remote_ver} บน GitHub Releases (ปัจจุบัน v{self.current_version})"
                if has_update else
                f"โปรแกรมเป็นเวอร์ชันล่าสุดแล้ว (v{self.current_version})"
            )
        }

    def start_auto_update(self) -> dict:
        with self._lock:
            if self._status["state"] in ("downloading", "verifying", "installing", "restarting"):
                return {"ok": False, "message": "กำลังดำเนินการอัปเดตอยู่ กรุณารอสักครู่"}
            info = dict(self._latest_info) if isinstance(self._latest_info, dict) else None

        if not info:
            chk = self.check_update(manual=True)
            if not chk.get("ok") or not chk.get("has_update"):
                return {"ok": False, "message": chk.get("message") or "ไม่พบข้อมูลอัปเดต"}
            info = chk["update"]

        dl_url, dl_mode, expected_sha = self._pick_download_target(info)
        if not dl_url:
            return {"ok": False, "message": "ไม่พบไฟล์แนบ (.exe / .py / .zip) ใน GitHub Release นี้"}
        if dl_mode == "manual":
            return {
                "ok": False,
                "manual_only": True,
                "download_url": dl_url,
                "message": "กรุณากดปุ่ม 'ดาวน์โหลดเอง' เพื่อเปิดหน้า GitHub Release"
            }

        self._set_status(
            state="downloading",
            progress=1,
            downloaded_bytes=0,
            total_bytes=0,
            message=f"กำลังเริ่มดาวน์โหลด v{info.get('version')} จาก GitHub Releases...",
            error="",
            restarting=False
        )
        t = threading.Thread(
            target=self._run_update_worker,
            args=(info, dl_url, dl_mode, expected_sha),
            daemon=True
        )
        t.start()
        return {"ok": True, "message": "เริ่มดาวน์โหลดและอัปเดตอัตโนมัติแล้ว"}

    def _download_with_progress(self, url: str, dest_path: str) -> str:
        req = urllib.request.Request(
            url,
            headers={"User-Agent": f"JHCIS-EHP-Pro/{self.current_version}"},
            method="GET"
        )
        hasher = hashlib.sha256()
        with urllib.request.urlopen(req, timeout=60) as resp:
            clen = resp.headers.get("Content-Length")
            total = int(clen) if (clen and clen.isdigit()) else 0
            done = 0
            with open(dest_path, "wb") as f:
                while True:
                    chunk = resp.read(65536)
                    if not chunk:
                        break
                    f.write(chunk)
                    hasher.update(chunk)
                    done += len(chunk)
                    pct = min(92, int((done / total) * 90)) if total > 0 else min(85, 10 + int(done / 200000))
                    mb_done = done / (1024 * 1024)
                    mb_tot = total / (1024 * 1024) if total > 0 else 0
                    msg = (
                        f"กำลังดาวน์โหลด... {pct}% ({mb_done:.1f} / {mb_tot:.1f} MB)"
                        if total > 0 else
                        f"กำลังดาวน์โหลด... ({mb_done:.1f} MB)"
                    )
                    self._set_status(
                        state="downloading",
                        progress=pct,
                        downloaded_bytes=done,
                        total_bytes=total,
                        message=msg
                    )
        return hasher.hexdigest().lower()

    def _run_update_worker(self, info: dict, dl_url: str, dl_mode: str, expected_sha: str):
        tmp_dir = tempfile.mkdtemp(prefix="jhcis_ehp_upd_")
        try:
            ext = ".py" if dl_mode == "py" else (".zip" if dl_mode == "zip" else ".exe")
            tmp_file = os.path.join(tmp_dir, f"update_pkg{ext}")

            actual_sha = self._download_with_progress(dl_url, tmp_file)
            self._set_status(state="verifying", progress=94, message="กำลังตรวจสอบความสมบูรณ์ของไฟล์...")

            if expected_sha and not hmac.compare_digest(actual_sha, expected_sha.lower()):
                raise RuntimeError("รหัสตรวจสอบ SHA-256 ไม่ตรงกัน ยกเลิกการติดตั้งเพื่อความปลอดภัย")

            fsize = os.path.getsize(tmp_file)
            if dl_mode in ("exe", "installer"):
                with open(tmp_file, "rb") as f:
                    sig = f.read(2)
                if sig != b"MZ" or fsize < 50_000:
                    raise RuntimeError("ไฟล์ที่ดาวน์โหลดไม่ใช่ไฟล์โปรแกรม Windows (.exe) ที่สมบูรณ์")
            elif dl_mode == "py":
                with open(tmp_file, "r", encoding="utf-8") as f:
                    py_code = f.read()
                if len(py_code) < 5000:
                    raise RuntimeError("ไฟล์สคริปต์ .py ที่ดาวน์โหลดมีขนาดผิดปกติ")
                ast.parse(py_code)
            elif dl_mode == "zip":
                if not zipfile.is_zipfile(tmp_file):
                    raise RuntimeError("ไฟล์ที่ดาวน์โหลดไม่ใช่ไฟล์ .zip ที่สมบูรณ์")
                with zipfile.ZipFile(tmp_file, "r") as zf:
                    bad = zf.testzip()
                    if bad is not None:
                        raise RuntimeError(f"ไฟล์ใน .zip เสียหาย: {bad}")

            self._save_state({
                "post_update_notice": {
                    "version": info.get("version"),
                    "previous_version": self.current_version,
                    "title": info.get("title"),
                    "release_date": info.get("release_date"),
                    "changelog": info.get("changelog") or [],
                    "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M")
                },
                "skipped_version": ""
            })

            self._set_status(state="installing", progress=97, message="กำลังติดตั้งเวอร์ชันใหม่และเตรียมรีสตาร์ต...")

            if dl_mode == "installer":
                self._apply_installer(tmp_file)
            elif dl_mode == "exe":
                self._apply_single_exe(tmp_file)
            elif dl_mode == "py":
                self._apply_py_script(tmp_file)
            elif dl_mode == "zip":
                self._apply_zip_bundle(tmp_file, tmp_dir)

            self._set_status(
                state="restarting",
                progress=100,
                restarting=True,
                message=f"ติดตั้ง v{info.get('version')} สำเร็จ กำลังรีสตาร์ตโปรแกรมอัตโนมัติ..."
            )

            def _exit_now():
                try:
                    ehp_bot.call("close", timeout=2)
                except Exception:
                    pass
                os._exit(0)

            threading.Timer(1.4, _exit_now).start()
        except Exception as e:
            self._set_status(
                state="error",
                progress=0,
                error=str(e),
                message=f"อัปเดตไม่สำเร็จ: {e}",
                restarting=False
            )

    @staticmethod
    def _clean_relaunch_env(preserve_port: int = 0) -> dict:
        """ล้างตัวแปร PyInstaller (_PYI_*, _MEIPASS*) ทั้งหมด เพื่อไม่ให้ .exe ตัวใหม่ติด Security validation failure"""
        env = {}
        drop_prefixes = ("_PYI_", "_MEIPASS", "PYINSTALLER_")
        drop_exact = {
            "PYTHONHOME", "PYTHONPATH", "PYTHONEXECUTABLE",
            "TCL_LIBRARY", "TK_LIBRARY", "TIX_LIBRARY", "LD_LIBRARY_PATH"
        }
        for k, v in os.environ.items():
            ku = k.upper()
            if any(ku.startswith(p) for p in drop_prefixes) or ku in drop_exact:
                continue
            env[k] = v
        if preserve_port and int(preserve_port) > 0:
            env["EHP_RELAUNCH_PORT"] = str(int(preserve_port))
        env["EHP_RELAUNCHED_UPDATE"] = "1"
        return env

    @staticmethod
    def _bat_pyi_env_reset_lines(preserve_port: int = 0) -> str:
        lines = [
            'set "_PYI_APPLICATION_HOME_DIR="',
            'set "_PYI_ARCHIVE_FILE="',
            'set "_PYI_PARENT_PROCESS_LEVEL="',
            'set "_PYI_SPLASH_IPC="',
            'set "_PYI_MOUNTED_ARCHIVE="',
            'set "_MEIPASS="',
            'set "_MEIPASS2="',
            'set "PYTHONHOME="',
            'set "PYTHONPATH="',
            'set "TCL_LIBRARY="',
            'set "TK_LIBRARY="',
            'set "EHP_RELAUNCHED_UPDATE=1"',
        ]
        if preserve_port and int(preserve_port) > 0:
            lines.append(f'set "EHP_RELAUNCH_PORT={int(preserve_port)}"')
        return "\r\n".join(lines) + "\r\n"

    @staticmethod
    def _windows_detached_flags() -> int:
        # ห้ามรวม DETACHED_PROCESS กับ CREATE_NO_WINDOW บน Windows (จะติด WinError 87)
        return CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP

    @staticmethod
    def _get_wait_pids() -> list:
        pids = [os.getpid()]
        if getattr(sys, "frozen", False):
            try:
                ppid = os.getppid()
                if ppid and ppid > 4 and ppid != os.getpid():
                    pids.append(ppid)
            except Exception:
                pass
        return pids

    def _apply_installer(self, installer_path: str):
        clean_env = self._clean_relaunch_env(ACTIVE_SERVER_PORT)
        if "windows" in platform.system().lower():
            subprocess.Popen(
                [installer_path, "/SILENT", "/CLOSEAPPLICATIONS", "/RESTARTAPPLICATIONS"],
                env=clean_env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
                creationflags=self._windows_detached_flags()
            )
        else:
            subprocess.Popen(["open", installer_path], env=clean_env, close_fds=True)

    def _apply_single_exe(self, new_exe_path: str):
        cur_exe = os.path.abspath(sys.executable)
        exe_dir = os.path.dirname(cur_exe)
        exe_name = os.path.basename(cur_exe)
        pid = os.getpid()
        staged = f"{cur_exe}.new"
        bak = f"{cur_exe}.old_{pid}"

        # ตรวจสิทธิ์เขียนไฟล์ในโฟลเดอร์โปรแกรมก่อนสลับไฟล์
        try:
            shutil.copy2(new_exe_path, staged)
        except PermissionError:
            raise RuntimeError(f"ไม่มีสิทธิ์เขียนไฟล์ในโฟลเดอร์ {exe_dir} กรุณาย้ายโปรแกรมไปไว้ที่ Desktop หรือคลิกขวา Run as Administrator")

        tmp_dir = tempfile.gettempdir()
        bat_path = os.path.join(tmp_dir, f"jhcis_ehp_swap_{pid}.bat")
        log_path = os.path.join(tmp_dir, "jhcis_ehp_updater.log")
        wait_pids = self._get_wait_pids()
        kill_pid_cmds = "".join(
            f'taskkill /F /PID {wpid} >nul 2>&1\r\n'
            for wpid in wait_pids
        )

        bat_content = (
            "@echo off\r\n"
            "setlocal\r\n"
            + self._bat_pyi_env_reset_lines(ACTIVE_SERVER_PORT)
            + f'echo [%DATE% %TIME%] Start swap exe="{cur_exe}" pids={wait_pids} port={ACTIVE_SERVER_PORT} > "{log_path}"\r\n'
            + "ping 127.0.0.1 -n 3 >nul\r\n"
            + kill_pid_cmds
            + f'taskkill /F /IM "{exe_name}" >nul 2>&1\r\n'
            + "ping 127.0.0.1 -n 2 >nul\r\n"
            + "set /a tries=0\r\n"
            + ":swaploop\r\n"
            + "set /a tries+=1\r\n"
            + f'move /Y "{cur_exe}" "{bak}" >> "{log_path}" 2>&1\r\n'
            + f'if exist "{cur_exe}" (\r\n'
            + "  if %tries% LSS 15 (\r\n"
            + f'    taskkill /F /IM "{exe_name}" >nul 2>&1\r\n'
            + "    ping 127.0.0.1 -n 2 >nul\r\n"
            + "    goto swaploop\r\n"
            + "  )\r\n"
            + ")\r\n"
            + "set /a tries2=0\r\n"
            + ":stage_move\r\n"
            + "set /a tries2+=1\r\n"
            + f'move /Y "{staged}" "{cur_exe}" >> "{log_path}" 2>&1\r\n'
            + f'if exist "{staged}" (\r\n'
            + "  if %tries2% LSS 10 (\r\n"
            + "    ping 127.0.0.1 -n 2 >nul\r\n"
            + "    goto stage_move\r\n"
            + "  )\r\n"
            + ")\r\n"
            + f'if not exist "{cur_exe}" move /Y "{bak}" "{cur_exe}" >> "{log_path}" 2>&1\r\n'
            + f'del /F /Q "{bak}" >nul 2>&1\r\n'
            + f'del /F /Q "{cur_exe}.bak" >nul 2>&1\r\n'
            + f'echo [%DATE% %TIME%] Launching "{cur_exe}" >> "{log_path}"\r\n'
            + "ping 127.0.0.1 -n 2 >nul\r\n"
            + f'start "" /D "{exe_dir}" "{cur_exe}"\r\n'
            + 'del "%~f0" >nul 2>&1\r\n'
        )
        with open(bat_path, "w", encoding="mbcs" if "windows" in platform.system().lower() else "utf-8", errors="ignore") as f:
            f.write(bat_content)
        subprocess.Popen(
            ["cmd.exe", "/C", bat_path],
            env=self._clean_relaunch_env(ACTIVE_SERVER_PORT),
            cwd=tmp_dir,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            close_fds=True,
            creationflags=self._windows_detached_flags()
        )

    def _apply_py_script(self, new_py_path: str):
        cur_script = os.path.abspath(__file__)
        script_dir = os.path.dirname(cur_script)
        bak_script = cur_script + ".bak"
        try:
            shutil.copy2(cur_script, bak_script)
        except Exception:
            pass
        shutil.copy2(new_py_path, cur_script)

        py_exe = sys.executable
        clean_env = self._clean_relaunch_env(ACTIVE_SERVER_PORT)
        if "windows" in platform.system().lower():
            bat_path = os.path.join(tempfile.gettempdir(), f"jhcis_ehp_py_relaunch_{os.getpid()}.bat")
            bat_content = (
                "@echo off\r\n"
                "setlocal\r\n"
                + self._bat_pyi_env_reset_lines(ACTIVE_SERVER_PORT)
                + "ping 127.0.0.1 -n 3 >nul\r\n"
                + f'start "" /D "{script_dir}" "{py_exe}" "{cur_script}"\r\n'
                + 'del "%~f0" >nul 2>&1\r\n'
            )
            with open(bat_path, "w", encoding="mbcs", errors="ignore") as f:
                f.write(bat_content)
            subprocess.Popen(
                ["cmd.exe", "/C", bat_path],
                env=clean_env,
                cwd=tempfile.gettempdir(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
                creationflags=self._windows_detached_flags()
            )
        else:
            subprocess.Popen(
                ["/bin/sh", "-c", f'sleep 2 && "{py_exe}" "{cur_script}" &'],
                env=clean_env,
                close_fds=True,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
            )

    def _apply_zip_bundle(self, zip_path: str, tmp_dir: str):
        extract_dir = os.path.join(tmp_dir, "extracted")
        with zipfile.ZipFile(zip_path, "r") as zf:
            zf.extractall(extract_dir)
        is_frozen = bool(getattr(sys, "frozen", False))
        app_dir = os.path.dirname(os.path.abspath(sys.executable if is_frozen else __file__))
        launch_target = os.path.abspath(sys.executable if is_frozen else __file__)

        entries = [x for x in os.listdir(extract_dir) if not x.startswith("__MACOSX")]
        if len(entries) == 1 and os.path.isdir(os.path.join(extract_dir, entries[0])):
            extract_dir = os.path.join(extract_dir, entries[0])

        clean_env = self._clean_relaunch_env(ACTIVE_SERVER_PORT)
        if "windows" in platform.system().lower():
            wait_pids = self._get_wait_pids()
            bat_path = os.path.join(tempfile.gettempdir(), f"jhcis_ehp_zip_{os.getpid()}.bat")
            wait_blocks = []
            for idx_p, wpid in enumerate(wait_pids):
                wait_blocks.append(
                    f"set /a wtry_{idx_p}=0\r\n"
                    f":waitloop_{idx_p}\r\n"
                    f"set /a wtry_{idx_p}+=1\r\n"
                    f'tasklist /FI "PID eq {wpid}" /FO CSV /NH 2>nul | findstr /C:",\\"{wpid}\\"," >nul\r\n'
                    "if not errorlevel 1 (\r\n"
                    f"  if %wtry_{idx_p}% LSS 20 (\r\n"
                    "    ping 127.0.0.1 -n 2 >nul\r\n"
                    f"    goto waitloop_{idx_p}\r\n"
                    "  )\r\n"
                    ")\r\n"
                )
            relaunch = (
                f'start "" /D "{app_dir}" "{launch_target}"'
                if is_frozen else
                f'start "" /D "{app_dir}" "{sys.executable}" "{launch_target}"'
            )
            bat_content = (
                "@echo off\r\n"
                "setlocal\r\n"
                + self._bat_pyi_env_reset_lines(ACTIVE_SERVER_PORT)
                + "".join(wait_blocks)
                + "ping 127.0.0.1 -n 2 >nul\r\n"
                + f'xcopy /E /Y /I "{extract_dir}\\*" "{app_dir}\\" >nul 2>&1\r\n'
                + f"{relaunch}\r\n"
                + 'del "%~f0" >nul 2>&1\r\n'
            )
            with open(bat_path, "w", encoding="mbcs", errors="ignore") as f:
                f.write(bat_content)
            subprocess.Popen(
                ["cmd.exe", "/C", bat_path],
                env=clean_env,
                cwd=tempfile.gettempdir(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
                creationflags=self._windows_detached_flags()
            )
        else:
            for root, dirs, files in os.walk(extract_dir):
                rel = os.path.relpath(root, extract_dir)
                dst_root = app_dir if rel == "." else os.path.join(app_dir, rel)
                os.makedirs(dst_root, exist_ok=True)
                for fn in files:
                    shutil.copy2(os.path.join(root, fn), os.path.join(dst_root, fn))
            subprocess.Popen(
                ["/bin/sh", "-c", f'sleep 2 && "{sys.executable}" "{launch_target}" &'],
                env=clean_env,
                close_fds=True,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
            )


auto_updater = AutoUpdater(APP_VERSION, UPDATE_MANIFEST_URL, UPDATE_STATE_FILE, GITHUB_OWNER, GITHUB_REPO)


# ================= EHP Cloud Automation Bot (Real Chrome via CDP) =================
class EHPBotWorker:
    """
    เปิด Google Chrome ตัวจริงผ่าน subprocess + remote-debugging-port
    เพื่อให้เชื่อมต่อ EHP Agent (localhost) ได้ปกติโดยไม่มีแถบ --no-sandbox
    แล้วควบคุมผ่าน Playwright CDP บน Dedicated Thread
    """

    def __init__(self):
        self._cmd_q = queue.Queue()
        self._lock = threading.Lock()
        self._cancel_event = threading.Event()
        self._pw = None
        self._browser = None
        self._context = None
        self._page = None
        self._chrome_proc = None
        self._active_cdp_port = 0
        self._started = False
        self._captured_fdh_logs = {}
        self._fdh_portal_headers = {}
        self._sniffed_contexts = set()
        self._job = {
            "running": False,
            "done": False,
            "total": 0,
            "current": 0,
            "current_title": "",
            "success_count": 0,
            "error_count": 0,
            "logs": [],
            "summary": ""
        }

    def _ensure_thread(self):
        with self._lock:
            if not self._started:
                t = threading.Thread(target=self._loop, daemon=True)
                t.start()
                self._started = True

    def call(self, action: str, payload: dict = None, timeout: int = 90) -> dict:
        self._ensure_thread()
        ev = threading.Event()
        box = {}
        self._cmd_q.put((action, payload or {}, ev, box))
        if not ev.wait(timeout=timeout):
            return {"ok": False, "message": "หมดเวลารอการตอบสนองจากหน้าต่าง EHP"}
        return box.get("result", {"ok": False, "message": "ไม่มีผลลัพธ์"})

    def start_batch(self, steps: list, cid_password: str, stop_on_error: bool = False, step_delay: float = 0.25, speed_mode: str = "turbo", verify_range: dict = None) -> dict:
        self._ensure_thread()
        smode = (speed_mode or "turbo").strip().lower()
        if smode not in ("turbo", "normal", "safe"):
            smode = "turbo"
        with self._lock:
            if self._job["running"]:
                return {"ok": False, "message": "กำลังส่งข้อมูลชุดก่อนหน้าอยู่ กรุณารอสักครู่หรือกดหยุด"}
            self._cancel_event.clear()
            self._job = {
                "running": True,
                "done": False,
                "total": len(steps),
                "current": 0,
                "current_title": "กำลังเตรียมการส่งเข้า EHP...",
                "success_count": 0,
                "error_count": 0,
                "started_ts": time.time(),
                "elapsed_sec": 0.0,
                "eta_sec": 0.0,
                "speed_mode": smode,
                "logs": [],
                "summary": ""
            }
        self._cmd_q.put(("run_batch", {
            "steps": steps,
            "cid_password": cid_password,
            "stop_on_error": stop_on_error,
            "step_delay": max(0.1, min(5.0, float(step_delay if step_delay is not None else 0.25))),
            "speed_mode": smode,
            "verify_range": verify_range if isinstance(verify_range, dict) else None
        }, None, None))
        return {"ok": True, "message": "เริ่มส่งข้อมูลอัตโนมัติแล้ว"}

    def cancel_batch(self):
        self._cancel_event.set()
        return {"ok": True, "message": "ส่งคำสั่งหยุดแล้ว"}

    def get_job_status(self) -> dict:
        with self._lock:
            return dict(self._job, logs=list(self._job["logs"]))

    def _update_job(self, **kwargs):
        with self._lock:
            self._job.update(kwargs)

    def _append_log(self, entry: dict):
        with self._lock:
            self._job["logs"].append(entry)

    def _loop(self):
        while True:
            action, payload, ev, box = self._cmd_q.get()
            try:
                if action == "open_browser":
                    res = self._do_open_browser(payload.get("url") or DEFAULT_EHP_URL)
                elif action == "status":
                    res = self._do_status(bool(payload.get("try_reconnect", False)))
                elif action == "scan_ehp":
                    res = self._do_scan_ehp(payload.get("cid_password") or "")
                elif action == "scan_existing_visits":
                    res = self._do_scan_existing_visits(
                        payload.get("start_date") or "",
                        payload.get("end_date") or "",
                        payload.get("cid_password") or ""
                    )
                elif action == "open_fdh":
                    res = self._do_open_fdh(payload.get("url") or FDH_PORTAL_URL)
                elif action == "scan_fdh_portal":
                    res = self._do_scan_fdh_portal(
                        payload.get("start_date") or "",
                        payload.get("end_date") or "",
                        bool(payload.get("filter_by_date", True)),
                        bool(payload.get("sent_only", True))
                    )
                elif action == "scan_fdh_errors":
                    res = self._do_scan_fdh_errors(
                        payload.get("start_date") or "",
                        payload.get("end_date") or "",
                        payload.get("cid_password") or "",
                        bool(payload.get("sent_only", True))
                    )
                elif action == "run_batch":
                    self._do_run_batch(
                        payload.get("steps") or [],
                        payload.get("cid_password") or "",
                        bool(payload.get("stop_on_error", False)),
                        float(payload.get("step_delay", 0.25)),
                        str(payload.get("speed_mode") or "turbo"),
                        payload.get("verify_range")
                    )
                    res = {"ok": True}
                elif action == "close":
                    self._do_close()
                    res = {"ok": True}
                else:
                    res = {"ok": False, "message": f"ไม่รู้จักคำสั่ง {action}"}
            except Exception as e:
                res = {"ok": False, "message": str(e)}
            if ev is not None and box is not None:
                box["result"] = res
                ev.set()

    def _find_chrome_exe(self):
        candidates = [
            r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
            os.path.expandvars(r"%LOCALAPPDATA%\Google\Chrome\Application\chrome.exe"),
            r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
            "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
            "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
        ]
        for p in candidates:
            if os.path.isfile(p):
                label = "Google Chrome" if "chrome" in os.path.basename(p).lower() else "Microsoft Edge"
                return p, label
        return None, ""

    def _tcp_port_open(self, port: int, timeout: float = 0.15) -> bool:
        if not port or port <= 0:
            return False
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(timeout)
        try:
            return s.connect_ex(("127.0.0.1", int(port))) == 0
        except Exception:
            return False
        finally:
            try:
                s.close()
            except Exception:
                pass

    def _cdp_port_alive(self, port: int, require_page: bool = False) -> bool:
        if not self._tcp_port_open(port, timeout=0.15):
            return False
        try:
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            with opener.open(f"http://127.0.0.1:{port}/json/version", timeout=0.8) as resp:
                if resp.status != 200:
                    return False
                body = resp.read().decode("utf-8", errors="ignore")
                if "webSocketDebuggerUrl" not in body and "Browser" not in body:
                    return False
            if require_page:
                with opener.open(f"http://127.0.0.1:{port}/json/list", timeout=0.8) as r2:
                    if r2.status != 200:
                        return False
                    targets = json.loads(r2.read().decode("utf-8", errors="ignore") or "[]")
                    has_page = any(isinstance(t, dict) and t.get("type") == "page" for t in targets)
                    if not has_page:
                        return False
            return True
        except Exception:
            return False

    def _save_cdp_port(self, port: int):
        self._active_cdp_port = int(port)
        try:
            with open(CDP_PORT_FILE, "w", encoding="utf-8") as f:
                f.write(str(int(port)))
        except Exception:
            pass

    def _get_candidate_cdp_ports(self) -> list:
        ports = []
        def add_p(val):
            try:
                p = int(str(val).strip())
                if 1024 <= p <= 65535 and p not in ports:
                    ports.append(p)
            except Exception:
                pass

        if self._active_cdp_port:
            add_p(self._active_cdp_port)

        dt_file = os.path.join(CHROME_PROFILE_DIR, "DevToolsActivePort")
        if os.path.isfile(dt_file):
            try:
                with open(dt_file, "r", encoding="utf-8", errors="ignore") as f:
                    add_p(f.readline())
            except Exception:
                pass

        if os.path.isfile(CDP_PORT_FILE):
            try:
                with open(CDP_PORT_FILE, "r", encoding="utf-8", errors="ignore") as f:
                    add_p(f.read())
            except Exception:
                pass

        add_p(9222)
        return ports

    def _find_active_cdp_port(self, require_page: bool = True) -> int:
        for p in self._get_candidate_cdp_ports():
            if self._cdp_port_alive(p, require_page=require_page):
                return p
        return 0

    def _try_attach_existing_cdp(self, url: str = "") -> bool:
        port = self._find_active_cdp_port(require_page=True)
        if not port:
            return False
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            return False

        try:
            if self._pw is None:
                self._pw = sync_playwright().start()
            self._browser = self._pw.chromium.connect_over_cdp(f"http://127.0.0.1:{port}", timeout=8000)
            self._context = self._browser.contexts[0] if self._browser.contexts else None
            self._page = self._get_live_page()
            self._save_cdp_port(port)
            if self._page is None and self._context is not None and url:
                self._page = self._context.new_page()
                self._page.goto(url, wait_until="commit", timeout=20000)
            return self._page is not None
        except Exception:
            self._browser = None
            self._context = None
            self._page = None
            return False

    def _kill_stale_profile_chrome(self):
        """ปิดเฉพาะโปรเซส Chrome ที่ค้างล็อกโปรไฟล์ .jhcis_ehp_chrome_profile (ไม่กระทบ Chrome ปกติของผู้ใช้)"""
        try:
            if "windows" in platform.system().lower():
                ps_cmd = (
                    "Get-CimInstance Win32_Process | "
                    "Where-Object { $_.CommandLine -like '*jhcis_ehp_chrome_profile*' } | "
                    "ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }"
                )
                subprocess.run(
                    ["powershell", "-NoProfile", "-Command", ps_cmd],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    timeout=8, creationflags=CREATE_NO_WINDOW
                )
            else:
                subprocess.run(
                    ["pkill", "-f", "jhcis_ehp_chrome_profile"],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5
                )
            time.sleep(0.8)
        except Exception:
            pass

    @staticmethod
    def _extract_fdh_records_from_text(raw_text: str) -> dict:
        if not raw_text:
            return {}
        markers = ("status-tracks", "transaction_uid", "e2e_id", "e2eId", "allow_claim", "allowClaim")
        if not any(m in raw_text for m in markers):
            return {}

        candidates = [raw_text]
        if r'\"seq\"' in raw_text or r'\"e2e_id\"' in raw_text or r'\"e2eId\"' in raw_text:
            try:
                unesc = (
                    raw_text
                    .replace(r'\r\n', '\n')
                    .replace(r'\n', '\n')
                    .replace(r'\t', '\t')
                    .replace(r'\"', '"')
                    .replace(r'\/', '/')
                )
                candidates.append(unesc)
            except Exception:
                pass

        decoder = json.JSONDecoder()
        by_seq = {}

        for text_blob in candidates:
            idx = 0
            n = len(text_blob)
            while idx < n:
                pos = text_blob.find("{", idx)
                if pos == -1:
                    break
                try:
                    obj, end_pos = decoder.raw_decode(text_blob, pos)
                    idx = end_pos
                except Exception:
                    idx = pos + 1
                    continue

                if not isinstance(obj, dict):
                    continue
                data_list = obj.get("data")
                if not isinstance(data_list, list):
                    continue
                for rec in data_list:
                    if not isinstance(rec, dict):
                        continue
                    seq = str(rec.get("seq") or "").strip()
                    if not seq:
                        continue
                    hn = str(rec.get("hn") or "").strip()
                    inscl = str(rec.get("inscl") or "").strip()
                    permit_no = str(rec.get("permit_no") or "").strip()
                    st_raw = rec.get("status")
                    fdh_st = st_raw if isinstance(st_raw, str) else (str((st_raw or {}).get("code") or "") if isinstance(st_raw, dict) else "")
                    status_code = str(rec.get("status_code") or (st_raw.get("code") if isinstance(st_raw, dict) else "") or "").strip()
                    res_list = rec.get("result") or rec.get("results") or []
                    if not isinstance(res_list, list):
                        res_list = []

                    vstdate = ""
                    if len(seq) >= 6 and seq[:6].isdigit():
                        yy = int(seq[:2])
                        mm = seq[2:4]
                        dd = seq[4:6]
                        ce_y = (2500 + yy) - 543
                        vstdate = f"{ce_y:04d}-{mm}-{dd}"

                    entry = by_seq.setdefault(seq, {
                        "vstdate": vstdate,
                        "vn": seq,
                        "hn": hn,
                        "inscl": inscl,
                        "permit_no": permit_no,
                        "fdh_st": fdh_st or status_code or "rejected",
                        "results": []
                    })
                    if hn and not entry["hn"]:
                        entry["hn"] = hn
                    if inscl and not entry["inscl"]:
                        entry["inscl"] = inscl
                    if permit_no and not entry["permit_no"]:
                        entry["permit_no"] = permit_no
                    if fdh_st and fdh_st.lower() in ("rejected", "canceled", "cancelled", "approved", "waited"):
                        entry["fdh_st"] = fdh_st

                    seen_msg = {(x.get("code"), x.get("message")) for x in entry["results"]}
                    for item in res_list:
                        if not isinstance(item, dict):
                            continue
                        k = (str(item.get("code") or "").strip(), str(item.get("message") or "").strip())
                        if k not in seen_msg and (k[0] or k[1]):
                            seen_msg.add(k)
                            entry["results"].append({
                                "code": k[0],
                                "message": k[1],
                                "solution": str(item.get("solution") or "").strip()
                            })
        return by_seq

    def _merge_captured_fdh(self, found: dict):
        if not found:
            return
        with self._lock:
            for seq, ent in found.items():
                cur = self._captured_fdh_logs.get(seq)
                if not cur:
                    self._captured_fdh_logs[seq] = ent
                else:
                    if ent.get("fdh_st"):
                        cur["fdh_st"] = ent["fdh_st"]
                    if ent.get("hn") and not cur.get("hn"):
                        cur["hn"] = ent["hn"]
                    if ent.get("inscl") and not cur.get("inscl"):
                        cur["inscl"] = ent["inscl"]
                    if ent.get("permit_no") and not cur.get("permit_no"):
                        cur["permit_no"] = ent["permit_no"]
                    seen = {(x.get("code"), x.get("message")) for x in cur.get("results", [])}
                    for it in ent.get("results", []):
                        k = (it.get("code"), it.get("message"))
                        if k not in seen:
                            seen.add(k)
                            cur.setdefault("results", []).append(it)

    def _attach_fdh_sniffer(self):
        """ปิดการดัก resp.text() แบบ sync บน Playwright CDP เพื่อไม่ให้ขวางการโหลดแท็บเว็บ FDH/EHP"""
        return

    def _harvest_fdh_logs_from_open_tabs(self):
        """กวาดอ่าน Log status-tracks ที่ค้างอยู่ในหน้าต่าง Chrome EHP (ถ้าผู้ใช้เปิดดูไว้) แบบอัตโนมัติ"""
        try:
            pages = []
            if self._browser is not None:
                for ctx in self._browser.contexts:
                    for p in ctx.pages:
                        if not p.is_closed():
                            pages.append(p)
            elif self._context is not None:
                pages = [p for p in self._context.pages if not p.is_closed()]
            for p in pages:
                try:
                    blobs = p.evaluate("""() => {
                        const out = [];
                        for (const ta of document.querySelectorAll('textarea, pre')) {
                            const v = (ta.value !== undefined ? ta.value : ta.innerText) || '';
                            if (v && (v.includes('status-tracks') || v.includes('transaction_uid') || v.includes('e2e_id'))) {
                                out.push(v.slice(0, 600000));
                            }
                        }
                        if (window.Ext && Ext.ComponentQuery) {
                            for (const f of Ext.ComponentQuery.query('textarea, textareafield')) {
                                try {
                                    const v = f.getValue && String(f.getValue() || '');
                                    if (v && (v.includes('status-tracks') || v.includes('transaction_uid') || v.includes('e2e_id'))) {
                                        out.push(v.slice(0, 600000));
                                    }
                                } catch (_) {}
                            }
                        }
                        return out;
                    }""")
                    for b in (blobs or []):
                        found = self._extract_fdh_records_from_text(b)
                        if found:
                            self._merge_captured_fdh(found)
                except Exception:
                    continue
        except Exception:
            pass

    def _get_live_page(self):
        pages = []
        try:
            if self._browser is not None:
                for ctx in self._browser.contexts:
                    for p in ctx.pages:
                        if not p.is_closed():
                            pages.append(p)
            elif self._context is not None:
                pages = [p for p in self._context.pages if not p.is_closed()]
        except Exception:
            self._browser = None
            self._context = None
            self._page = None
            return None

        if not pages:
            return None

        ehp_pages = [p for p in pages if "/ehp" in (p.url or "").lower()]
        if ehp_pages:
            self._page = ehp_pages[-1]
            return self._page

        non_fdh = [p for p in pages if "fdh.moph.go.th" not in (p.url or "").lower()]
        if non_fdh:
            if self._page is None or self._page.is_closed() or "fdh.moph.go.th" in (self._page.url or "").lower():
                self._page = non_fdh[-1]
            return self._page

        if self._page is None or self._page.is_closed():
            self._page = pages[-1]
        return self._page

    def _launch_chrome_with_cdp(self, exe_path: str, url: str) -> tuple:
        dt_file = os.path.join(CHROME_PROFILE_DIR, "DevToolsActivePort")
        try:
            if os.path.isfile(dt_file):
                os.remove(dt_file)
        except Exception:
            pass

        debug_port = find_free_port(9222)
        cmd = [
            exe_path,
            f"--remote-debugging-port={debug_port}",
            f"--user-data-dir={CHROME_PROFILE_DIR}",
            "--start-maximized",
            "--no-first-run",
            "--no-default-browser-check",
            "--ignore-certificate-errors",
            "--allow-insecure-localhost",
            "--allow-running-insecure-content",
            "--disable-features=BlockInsecurePrivateNetworkRequests,PrivateNetworkAccessSendPreflights,PrivateNetworkAccessRespectPreflightResults,LocalNetworkAccessChecks",
            url,
        ]
        # เปิด Chrome GUI ปกติ (ไม่ใส่ CREATE_NO_WINDOW เพื่อไม่ให้กระทบการเปิดหน้าต่าง Chrome)
        self._chrome_proc = subprocess.Popen(cmd)
        deadline = time.time() + 12.0
        early_exit_at = None
        while time.time() < deadline:
            if self._cdp_port_alive(debug_port, require_page=False):
                return debug_port, True, False
            # หาก Chrome ส่งต่อ URL ไปหน้าต่างเก่าที่ไม่มีพอร์ตควบคุมแล้วปิดตัวลงทันที
            if self._chrome_proc.poll() is not None:
                if early_exit_at is None:
                    early_exit_at = time.time()
                elif (time.time() - early_exit_at) >= 1.5:
                    # เช็กเผื่อ Chrome เก่าเปิดพอร์ตควบคุมไว้อยู่แล้ว
                    alt = self._find_active_cdp_port(require_page=False)
                    if alt:
                        return alt, True, False
                    return debug_port, False, True
            time.sleep(0.25)
        return debug_port, False, False

    def _do_open_browser(self, url: str) -> dict:
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            return {
                "ok": False,
                "message": "ไม่พบไลบรารี playwright กรุณาติดตั้งด้วยคำสั่ง pip install playwright"
            }

        page = self._get_live_page()
        if page is not None:
            try:
                page.bring_to_front()
                return {"ok": True, "message": "ดึงหน้าต่าง EHP (Chrome) ที่เปิดอยู่ขึ้นมาแล้ว", "url": page.url}
            except Exception:
                self._do_close()

        # 1) เชื่อมต่อกับหน้าต่าง Chrome ของ EHP เดิมที่เปิดค้างอยู่ (เฉพาะพอร์ตที่ยืนยันแล้วว่ามีหน้าเว็บจริง)
        if self._try_attach_existing_cdp(url=url):
            try:
                if self._page is not None:
                    self._page.bring_to_front()
            except Exception:
                pass
            return {
                "ok": True,
                "message": f"เชื่อมต่อกับหน้าต่าง Google Chrome ของ EHP เดิมสำเร็จ (พอร์ต {self._active_cdp_port})"
            }

        os.makedirs(CHROME_PROFILE_DIR, exist_ok=True)
        exe_path, used_label = self._find_chrome_exe()
        if not exe_path:
            return {"ok": False, "message": "ไม่พบ Google Chrome หรือ Microsoft Edge ในเครื่อง"}

        try:
            debug_port, ready, exited_early = self._launch_chrome_with_cdp(exe_path, url)
        except Exception as e:
            return {"ok": False, "message": f"ไม่สามารถเปิด {used_label} ได้: {e}"}

        # 2) หาก Chrome เปิดแล้วปิดตัวทันทีโดยไม่เปิดพอร์ต แสดงว่ามีโปรเซสเก่าค้างล็อกโปรไฟล์ EHP ไว้
        #    ให้ปิดเฉพาะโปรเซสที่ล็อก .jhcis_ehp_chrome_profile แล้วเปิดใหม่ 1 ครั้ง
        if not ready and exited_early:
            self._kill_stale_profile_chrome()
            try:
                debug_port, ready, _ = self._launch_chrome_with_cdp(exe_path, url)
            except Exception as e:
                return {"ok": False, "message": f"ไม่สามารถเปิด {used_label} ใหม่ได้: {e}"}

        if not ready:
            return {
                "ok": False,
                "message": f"เปิด {used_label} แล้วแต่เชื่อมพอร์ตควบคุมไม่สำเร็จ กรุณาปิดหน้าต่าง Chrome ของ EHP ที่ค้างอยู่ทั้งหมดแล้วกดเปิดใหม่"
            }

        try:
            if self._pw is None:
                self._pw = sync_playwright().start()
            self._browser = self._pw.chromium.connect_over_cdp(f"http://127.0.0.1:{debug_port}", timeout=12000)
            self._context = self._browser.contexts[0] if self._browser.contexts else None
            self._save_cdp_port(debug_port)
            for _ in range(15):
                self._page = self._get_live_page()
                if self._page is not None:
                    break
                time.sleep(0.2)
            if self._page is None and self._context is not None:
                self._page = self._context.new_page()
                self._page.goto(url, wait_until="commit", timeout=20000)
        except Exception as e:
            return {"ok": False, "message": f"เปิด {used_label} แล้วแต่เชื่อมต่อไม่สำเร็จ: {e}"}

        return {
            "ok": True,
            "message": f"เปิด EHP ด้วย {used_label} ตัวจริงแล้ว (พอร์ต {debug_port}) กรุณาล็อกอินและเปิดเมนู 'SQL Query Statement'"
        }

    def _check_sql_ready(self, page) -> dict:
        try:
            info = page.evaluate("""() => {
                const isVis = (el) => {
                    if (!el || el.offsetParent === null) return false;
                    const st = window.getComputedStyle(el);
                    if (st.display === 'none' || st.visibility === 'hidden' || parseFloat(st.opacity) === 0) return false;
                    const r = el.getBoundingClientRect();
                    return r.width > 10 && r.height > 10 && r.right > 0 && r.bottom > 0 && r.left < window.innerWidth && r.top < window.innerHeight;
                };
                const hasCM = Array.from(document.querySelectorAll('.CodeMirror')).some(el => isVis(el) && el.CodeMirror);
                const hasAce = Array.from(document.querySelectorAll('.ace_editor')).some(el => isVis(el));
                const hasTA = Array.from(document.querySelectorAll('textarea')).some(el => isVis(el));
                const btns = Array.from(document.querySelectorAll('.x-btn, button'))
                    .filter(el => isVis(el) && !el.closest('.x-window'))
                    .map(b => (b.innerText || '').trim());
                const hasRun = btns.some(t => t === 'Run');
                const hasExec = btns.some(t => t === 'Execute');
                const hasReset = btns.some(t => t === 'Reset');
                return {
                    url: location.href,
                    has_editor: hasCM || hasAce || hasTA,
                    editor_type: hasCM ? 'codemirror' : (hasAce ? 'ace' : (hasTA ? 'textarea' : 'none')),
                    has_run: hasRun,
                    has_execute: hasExec,
                    has_reset: hasReset,
                    ready: (hasRun || hasExec) && (hasCM || hasAce || hasTA || hasReset)
                };
            }""")
            return info
        except Exception:
            return {"ready": False, "url": "", "editor_type": "none"}

    def _do_status(self, try_reconnect: bool = False) -> dict:
        page = self._get_live_page()
        if page is None and try_reconnect:
            if self._try_attach_existing_cdp():
                page = self._get_live_page()
        if page is None:
            return {"ok": True, "browser_open": False, "sql_ready": False, "message": "ยังไม่เปิดหน้าต่าง EHP"}
        info = self._check_sql_ready(page)
        if info.get("ready"):
            msg = f"EHP พร้อมส่งอัตโนมัติ ({info.get('editor_type')})"
        else:
            msg = "เปิด EHP แล้ว — กรุณาล็อกอินและเปิดเมนู 'SQL Query Statement'"
        return {
            "ok": True,
            "browser_open": True,
            "sql_ready": bool(info.get("ready")),
            "url": info.get("url", ""),
            "message": msg
        }

    def _click_toolbar_btn(self, page, label: str):
        pos = page.evaluate("""(targetLabel) => {
            const isVis = (el) => {
                if (!el || el.offsetParent === null) return false;
                const st = window.getComputedStyle(el);
                if (st.display === 'none' || st.visibility === 'hidden' || parseFloat(st.opacity) === 0) return false;
                const r = el.getBoundingClientRect();
                return r.width > 5 && r.height > 5 && r.right > 0 && r.bottom > 0 && r.left < window.innerWidth && r.top < window.innerHeight;
            };
            const all = Array.from(document.querySelectorAll('.x-btn, a.x-btn, button'))
                .filter(el => isVis(el) && !el.closest('.x-window'));
            const exact = all.filter(el => (el.innerText || '').trim() === targetLabel);
            const match = exact.length ? exact[exact.length - 1]
                : all.filter(el => (el.innerText || '').trim().includes(targetLabel)).pop();
            if (!match) return null;
            const r = match.getBoundingClientRect();
            return { x: r.left + r.width / 2, y: r.top + r.height / 2 };
        }""", label)
        if not pos:
            raise RuntimeError(f"หาปุ่ม '{label}' บนหน้า SQL Query Statement ไม่พบ")
        page.mouse.click(pos["x"], pos["y"])

    def _set_sql_text(self, page, sql: str, speed_mode: str = "turbo") -> str:
        # 1) หา Editor ในครึ่งบนของหน้าจอเท่านั้น (ไม่ลงกล่องข้อความด้านล่าง)
        mode = page.evaluate("""(sqlText) => {
            const isTopVis = (el) => {
                if (!el || el.offsetParent === null) return false;
                const st = window.getComputedStyle(el);
                if (st.display === 'none' || st.visibility === 'hidden' || parseFloat(st.opacity) === 0) return false;
                const r = el.getBoundingClientRect();
                return r.width > 120 && r.height > 40 && r.top >= 0 && r.top < window.innerHeight * 0.55 && r.left > 120;
            };

            if (window.Ext && Ext.ComponentQuery) {
                const comps = Ext.ComponentQuery.query('component')
                    .filter(c => c && c.isVisible && c.isVisible(true) && !c.up('window') && c.el && isTopVis(c.el.dom));
                for (const c of comps) {
                    const cm = c.codeMirror || (c.el.dom.querySelector && (c.el.dom.querySelector('.CodeMirror') || {}).CodeMirror);
                    if (cm && typeof cm.setValue === 'function') {
                        cm.setValue(sqlText);
                        if (typeof cm.save === 'function') cm.save();
                        cm.focus();
                        return 'ext_codemirror';
                    }
                    const ed = c.editor;
                    if (ed && typeof ed.setValue === 'function') {
                        ed.setValue(sqlText, 1);
                        if (typeof ed.focus === 'function') ed.focus();
                        return 'ext_editor';
                    }
                }
            }

            const cms = Array.from(document.querySelectorAll('.CodeMirror'))
                .filter(el => isTopVis(el) && el.CodeMirror && !el.closest('.x-window'));
            if (cms.length > 0) {
                const cm = cms[0].CodeMirror;
                cm.setValue(sqlText);
                if (typeof cm.save === 'function') cm.save();
                cm.focus();
                return 'codemirror';
            }

            const aces = Array.from(document.querySelectorAll('.ace_editor'))
                .filter(el => isTopVis(el) && !el.closest('.x-window'));
            if (aces.length > 0) {
                const el = aces[0];
                const ed = (el.env && el.env.editor) || (window.ace && window.ace.edit(el));
                if (ed && typeof ed.setValue === 'function') {
                    ed.setValue(sqlText, 1);
                    ed.focus();
                    return 'ace';
                }
            }
            return 'none';
        }""", sql)

        if mode != "none":
            p_cfg = self._speed_profile(speed_mode)
            time.sleep(p_cfg["key_wait"])
            page.keyboard.press("Space")
            page.keyboard.press("Backspace")
            time.sleep(p_cfg["blur_wait"])
            page.evaluate("() => { if (document.activeElement && document.activeElement.blur) document.activeElement.blur(); }")
            self._wait_ehp_idle(page, min_wait=p_cfg["set_wait"], stable_sec=p_cfg["stable"], timeout_sec=20)
            return mode

        # 2) กรณี Editor อยู่ใน iframe
        for frame in page.frames:
            if frame == page.main_frame:
                continue
            try:
                fmode = frame.evaluate("""(sqlText) => {
                    const cmEl = document.querySelector('.CodeMirror');
                    if (cmEl && cmEl.CodeMirror) {
                        cmEl.CodeMirror.setValue(sqlText);
                        if (cmEl.CodeMirror.save) cmEl.CodeMirror.save();
                        cmEl.CodeMirror.focus();
                        return 'iframe_codemirror';
                    }
                    const aceEl = document.querySelector('.ace_editor');
                    if (aceEl && ((aceEl.env && aceEl.env.editor) || window.ace)) {
                        const ed = (aceEl.env && aceEl.env.editor) || window.ace.edit(aceEl);
                        ed.setValue(sqlText, 1);
                        ed.focus();
                        return 'iframe_ace';
                    }
                    return 'none';
                }""", sql)
                if fmode != "none":
                    page.keyboard.press("Space")
                    page.keyboard.press("Backspace")
                    time.sleep(0.4)
                    return fmode
            except Exception:
                continue

        # 3) Fallback: คลิกกล่อง SQL ด้านบนแล้ววางด้วย insert_text
        box = page.evaluate("""() => {
            const isTopVis = (el) => {
                if (!el || el.offsetParent === null) return false;
                const st = window.getComputedStyle(el);
                if (st.display === 'none' || st.visibility === 'hidden' || parseFloat(st.opacity) === 0) return false;
                const r = el.getBoundingClientRect();
                return r.width > 180 && r.height > 45 && r.top >= 40 && r.top < window.innerHeight * 0.50 && r.left > 140;
            };
            const selectors = ['.CodeMirror-scroll', '.CodeMirror-lines', '.ace_content', '.ace_scroller', 'iframe', 'textarea'];
            for (const sel of selectors) {
                const els = Array.from(document.querySelectorAll(sel))
                    .filter(el => isTopVis(el) && !el.closest('.x-window'))
                    .sort((a, b) => a.getBoundingClientRect().top - b.getBoundingClientRect().top);
                if (els.length > 0) {
                    const r = els[0].getBoundingClientRect();
                    return { sel, x: r.left + Math.min(120, r.width / 2), y: r.top + Math.min(35, r.height / 2) };
                }
            }
            return null;
        }""")
        if not box:
            raise RuntimeError("ไม่พบช่องพิมพ์ SQL ด้านบน (กรุณาเปิดแท็บ 'SQL Query Statement' บนหน้าต่าง Chrome ค้างไว้)")

        clean_sql = " ".join(line.strip() for line in sql.splitlines() if line.strip() and not line.strip().startswith("--"))
        page.mouse.click(box["x"], box["y"])
        time.sleep(0.15)
        page.keyboard.press("Control+a")
        page.keyboard.press("Backspace")
        page.keyboard.insert_text(clean_sql)
        time.sleep(0.35)
        return f"mouse_{box['sel']}"

    def _is_ehp_busy(self, page) -> bool:
        try:
            return bool(page.evaluate("""() => {
                const isVis = (el) => {
                    if (!el || el.offsetParent === null) return false;
                    const st = window.getComputedStyle(el);
                    if (st.display === 'none' || st.visibility === 'hidden' || parseFloat(st.opacity) === 0) return false;
                    const r = el.getBoundingClientRect();
                    return r.width > 5 && r.height > 5;
                };
                let ajaxBusy = false;
                if (window.Ext && Ext.Ajax) {
                    if (typeof Ext.Ajax.isLoading === 'function' && Ext.Ajax.isLoading()) ajaxBusy = true;
                    else if (Ext.Ajax.requests && Object.keys(Ext.Ajax.requests).length > 0) ajaxBusy = true;
                }
                const maskMsgVis = Array.from(document.querySelectorAll('.x-mask-msg')).some(isVis);
                if (ajaxBusy || maskMsgVis) return true;
                const hasVisWin = Array.from(document.querySelectorAll('.x-window, .x-message-box')).some(isVis);
                if (!hasVisWin) {
                    const bareMask = Array.from(document.querySelectorAll('.x-mask')).some(isVis);
                    if (bareMask) return true;
                }
                return false;
            }"""))
        except Exception:
            return False

    def _wait_ehp_idle(self, page, min_wait: float = 0.15, stable_sec: float = 0.15, timeout_sec: int = 45, poll_sec: float = 0.06) -> bool:
        t_end_min = time.time() + max(0.0, min_wait)
        while time.time() < t_end_min:
            if self._cancel_event.is_set():
                return False
            time.sleep(min(0.06, max(0.02, t_end_min - time.time())))
        deadline = time.time() + timeout_sec
        idle_since = None
        while time.time() < deadline:
            if self._cancel_event.is_set():
                return False
            if self._is_ehp_busy(page):
                idle_since = None
            else:
                if idle_since is None:
                    idle_since = time.time()
                elif (time.time() - idle_since) >= stable_sec:
                    return True
            time.sleep(poll_sec)
        return not self._is_ehp_busy(page)

    def _wait_loading_done(self, page, timeout_sec: int = 45) -> bool:
        return self._wait_ehp_idle(page, min_wait=0.45, stable_sec=0.4, timeout_sec=timeout_sec)

    def _click_confirm_yes_if_present(self, page, wait_sec: float = 1.5) -> bool:
        """ตรวจจับกล่องยืนยัน 'ยืนยันรันคำสั่ง ? ใช่ (Y) ไม่ใช่ (N)' โดยเช็กเฉพาะ input ที่มองเห็นจริง"""
        deadline = time.time() + wait_sec
        while time.time() < deadline:
            pos = page.evaluate("""() => {
                const isVis = (el) => {
                    if (!el || el.offsetParent === null) return false;
                    const st = window.getComputedStyle(el);
                    if (st.display === 'none' || st.visibility === 'hidden' || parseFloat(st.opacity) === 0) return false;
                    const r = el.getBoundingClientRect();
                    return r.width > 10 && r.height > 10 && r.right > 0 && r.bottom > 0;
                };
                const wins = Array.from(document.querySelectorAll('.x-message-box, .x-window'))
                    .filter(isVis)
                    .sort((a, b) => (parseInt(getComputedStyle(a).zIndex, 10) || 0) - (parseInt(getComputedStyle(b).zIndex, 10) || 0));
                if (!wins.length) return null;
                const top = wins[wins.length - 1];
                const hasVisInput = Array.from(top.querySelectorAll("input[type='text'], input[type='password'], textarea"))
                    .some(isVis);
                if (hasVisInput) return null;
                const btns = Array.from(top.querySelectorAll('.x-btn, a.x-btn, button')).filter(isVis);
                const yesBtn = btns.find(b => {
                    const t = (b.innerText || '').trim();
                    return t === 'ใช่ (Y)' || t.startsWith('ใช่') || t === 'Yes' || t.includes('(Y)');
                });
                if (!yesBtn) return null;
                const r = yesBtn.getBoundingClientRect();
                return { x: r.left + r.width / 2, y: r.top + r.height / 2 };
            }""")
            if pos:
                page.mouse.click(pos["x"], pos["y"])
                time.sleep(0.4)
                still_open = page.evaluate("""() => {
                    const isVis = (el) => {
                        if (!el || el.offsetParent === null) return false;
                        const st = window.getComputedStyle(el);
                        if (st.display === 'none' || st.visibility === 'hidden' || parseFloat(st.opacity) === 0) return false;
                        const r = el.getBoundingClientRect();
                        return r.width > 10 && r.height > 10 && r.right > 0 && r.bottom > 0;
                    };
                    const wins = Array.from(document.querySelectorAll('.x-message-box, .x-window'))
                        .filter(isVis)
                        .sort((a, b) => (parseInt(getComputedStyle(a).zIndex, 10) || 0) - (parseInt(getComputedStyle(b).zIndex, 10) || 0));
                    if (!wins.length) return false;
                    const top = wins[wins.length - 1];
                    const hasVisInput = Array.from(top.querySelectorAll("input[type='text'], input[type='password'], textarea")).some(isVis);
                    if (hasVisInput) return false;
                    const btns = Array.from(top.querySelectorAll('.x-btn, a.x-btn, button')).filter(isVis);
                    const yesBtn = btns.find(b => {
                        const t = (b.innerText || '').trim();
                        return t === 'ใช่ (Y)' || t.startsWith('ใช่') || t === 'Yes' || t.includes('(Y)');
                    });
                    if (yesBtn) { yesBtn.click(); return true; }
                    return false;
                }""")
                if still_open:
                    time.sleep(0.35)
                return True
            time.sleep(0.15)
        return False

    def _dismiss_any_alerts(self, page, close_input_form: bool = False) -> str:
        messages = []
        for _ in range(4):
            info = page.evaluate("""(closeInputForm) => {
                const isVis = (el) => {
                    if (!el || el.offsetParent === null) return false;
                    const st = window.getComputedStyle(el);
                    if (st.display === 'none' || st.visibility === 'hidden' || parseFloat(st.opacity) === 0) return false;
                    const r = el.getBoundingClientRect();
                    return r.width > 10 && r.height > 10 && r.right > 0 && r.bottom > 0;
                };
                const wins = Array.from(document.querySelectorAll('.x-message-box, .x-window'))
                    .filter(isVis)
                    .sort((a, b) => (parseInt(getComputedStyle(a).zIndex, 10) || 0) - (parseInt(getComputedStyle(b).zIndex, 10) || 0));
                if (!wins.length) return null;
                const top = wins[wins.length - 1];
                const txt = (top.innerText || '').trim().replace(/\\s+/g, ' ');
                const hasVisInput = Array.from(top.querySelectorAll("input[type='text'], input[type='password'], textarea")).some(isVis);
                const isPwdWin = hasVisInput || txt.includes('InputQueryForm') || txt.includes('เลขบัตรประชาชน') || txt.includes('Password');
                const isConfirmWin = !hasVisInput && (txt.includes('ยืนยันรันคำสั่ง') || (txt.includes('ใช่ (Y)') && txt.includes('ไม่ใช่ (N)')));
                if ((isPwdWin || isConfirmWin) && !closeInputForm) return null;
                const btns = Array.from(top.querySelectorAll('.x-btn, a.x-btn, button')).filter(isVis);
                const targets = (isPwdWin || isConfirmWin) ? ['ไม่ใช่', 'ปิด', 'Cancel', 'ยกเลิก'] : ['ตกลง', 'OK', 'ปิด'];
                let btnEl = null;
                for (const t of targets) {
                    btnEl = btns.find(el => (el.innerText || '').trim() === t || (el.innerText || '').trim().includes(t));
                    if (btnEl) break;
                }
                if (!btnEl) btnEl = top.querySelector('.x-tool-close');
                if (!btnEl) return null;
                const r = btnEl.getBoundingClientRect();
                return { x: r.left + r.width / 2, y: r.top + r.height / 2, text: (isPwdWin || isConfirmWin) ? '' : txt };
            }""", close_input_form)
            if not info:
                break
            if info.get("text"):
                messages.append(info["text"])
            page.mouse.click(info["x"], info["y"])
            time.sleep(0.3)
        return " || ".join(messages)

    def _fill_visible_password_dialog(self, page, cid_password: str) -> tuple:
        dlg = page.evaluate("""() => {
            const isVis = (el) => {
                if (!el || el.offsetParent === null) return false;
                const st = window.getComputedStyle(el);
                if (st.display === 'none' || st.visibility === 'hidden' || parseFloat(st.opacity) === 0) return false;
                const r = el.getBoundingClientRect();
                return r.width > 10 && r.height > 10 && r.right > 0 && r.bottom > 0;
            };
            const wins = Array.from(document.querySelectorAll('.x-window'))
                .filter(isVis)
                .sort((a, b) => (parseInt(getComputedStyle(a).zIndex, 10) || 0) - (parseInt(getComputedStyle(b).zIndex, 10) || 0));
            for (let i = wins.length - 1; i >= 0; i--) {
                const w = wins[i];
                const inp = Array.from(w.querySelectorAll("input[type='text'], input[type='password']")).find(isVis);
                if (!inp) continue;
                const ir = inp.getBoundingClientRect();
                const wr = w.getBoundingClientRect();
                const btns = Array.from(w.querySelectorAll('.x-btn, a.x-btn, button')).filter(isVis);
                const ok = btns.find(b => {
                    const t = (b.innerText || '').trim();
                    return t === 'ตกลง' || t === 'OK' || t.includes('ตกลง');
                });
                const okr = ok ? ok.getBoundingClientRect() : null;
                return {
                    inpX: ir.left + ir.width / 2,
                    inpY: ir.top + ir.height / 2,
                    blurX: wr.left + 30,
                    blurY: wr.top + 15,
                    okX: okr ? okr.left + okr.width / 2 : null,
                    okY: okr ? okr.top + okr.height / 2 : null
                };
            }
            return null;
        }""")
        if not dlg:
            return False, True, ""

        if not (cid_password or "").strip():
            self._dismiss_any_alerts(page, close_input_form=True)
            return True, False, "EHP ถามรหัสผ่าน กรุณากรอกเลขบัตรประชาชนผู้ล็อกอินในข้อ 3 ก่อนครับ"

        pwd = cid_password.strip()
        page.mouse.click(dlg["inpX"], dlg["inpY"])
        time.sleep(0.15)
        page.keyboard.press("Control+a")
        page.keyboard.press("Backspace")
        page.keyboard.insert_text(pwd)
        time.sleep(0.2)

        page.evaluate("""(pwd) => {
            const isVis = (el) => {
                if (!el || el.offsetParent === null) return false;
                const r = el.getBoundingClientRect();
                return r.width > 10 && r.height > 10;
            };
            const wins = Array.from(document.querySelectorAll('.x-window'))
                .filter(isVis)
                .sort((a, b) => (parseInt(getComputedStyle(a).zIndex, 10) || 0) - (parseInt(getComputedStyle(b).zIndex, 10) || 0));
            const top = wins[wins.length - 1];
            if (!top) return;
            const inp = Array.from(top.querySelectorAll("input[type='text'], input[type='password']")).find(isVis);
            if (inp && inp.value !== pwd) {
                inp.value = pwd;
                inp.dispatchEvent(new Event('input', { bubbles: true }));
                inp.dispatchEvent(new Event('change', { bubbles: true }));
            }
            if (window.Ext && Ext.ComponentQuery) {
                const fields = Ext.ComponentQuery.query('window textfield').filter(f => f.isVisible && f.isVisible(true));
                if (fields.length) {
                    const f = fields[fields.length - 1];
                    if (f.getValue && f.getValue() !== pwd) f.setValue(pwd);
                    if (f.checkChange) f.checkChange();
                }
            }
        }""", pwd)

        page.mouse.click(dlg["blurX"], dlg["blurY"])
        time.sleep(0.45)

        if dlg.get("okX") is not None and dlg.get("okY") is not None:
            page.mouse.click(dlg["okX"], dlg["okY"])
        else:
            page.keyboard.press("Enter")

        return True, True, ""

    def _handle_ehp_dialogs(self, page, cid_password: str, wait_sec: float = 8.0, stop_when_grid_headers: list = None, max_total_sec: float = 55.0) -> tuple:
        err_keywords = (
            "invalid", "security key", "ไม่อนุญาต", "error", "sql syntax",
            "denied", "unknown column", "doesn't exist", "duplicate",
            "fail", "exception", "ผิดพลาด", "ไม่สำเร็จ", "cannot", "timeout", "lock wait",
            "incorrect", "truncated", "data too long", "column count", "ambiguous"
        )
        handled_pwd = False
        handled_any = False
        confirm_tries = 0
        pwd_tries = 0
        alert_tries = 0
        last_action_ts = 0.0
        last_msg = ""
        now = time.time()
        deadline = now + wait_sec
        hard_deadline = now + max_total_sec

        while time.time() < deadline and time.time() < hard_deadline:
            if self._cancel_event.is_set():
                self._dismiss_any_alerts(page, close_input_form=True)
                return handled_pwd, False, "ยกเลิกโดยผู้ใช้"

            if confirm_tries < 3 and self._click_confirm_yes_if_present(page, wait_sec=0.15):
                confirm_tries += 1
                handled_any = True
                rem = max(5, int(hard_deadline - time.time()))
                if not self._wait_loading_done(page, timeout_sec=min(40, rem)):
                    return handled_pwd, False, "EHP รันคำสั่งนานเกิน 40 วินาที (Loading ไม่ปิด)"
                last_action_ts = time.time()
                deadline = min(hard_deadline, max(deadline, time.time() + 3.0))
                continue

            if pwd_tries < 2:
                pwd_found, pwd_ok, pwd_err = self._fill_visible_password_dialog(page, cid_password)
                if pwd_found:
                    if not pwd_ok:
                        return True, False, pwd_err
                    pwd_tries += 1
                    handled_pwd = True
                    handled_any = True
                    rem = max(5, int(hard_deadline - time.time()))
                    if not self._wait_loading_done(page, timeout_sec=min(40, rem)):
                        return handled_pwd, False, "EHP รันคำสั่งนานเกิน 40 วินาทีหลังยืนยันรหัสผ่าน"
                    last_action_ts = time.time()
                    deadline = min(hard_deadline, max(deadline, time.time() + 3.0))
                    continue

            if alert_tries < 4:
                alert_msg = self._dismiss_any_alerts(page, close_input_form=False)
                if alert_msg:
                    alert_tries += 1
                    last_msg = alert_msg
                    if any(k in alert_msg.lower() for k in err_keywords):
                        return handled_pwd, False, alert_msg
                    handled_any = True
                    self._wait_ehp_idle(page, min_wait=0.25, stable_sec=0.3, timeout_sec=10)
                    last_action_ts = time.time()
                    deadline = min(hard_deadline, max(deadline, time.time() + 1.2))
                    continue

            if stop_when_grid_headers:
                res = self._read_result_grid(page, stop_when_grid_headers)
                if res and res.get("rows"):
                    return handled_pwd, True, last_msg or "สำเร็จ"

            if handled_any and (time.time() - last_action_ts) >= 1.6:
                if not self._is_ehp_busy(page):
                    has_open_win = False
                    try:
                        has_open_win = bool(page.evaluate("""() => {
                            return Array.from(document.querySelectorAll('.x-message-box, .x-window')).some(el => {
                                if (!el || el.offsetParent === null) return false;
                                const st = window.getComputedStyle(el);
                                const r = el.getBoundingClientRect();
                                return st.display !== 'none' && st.visibility !== 'hidden' && r.width > 10 && r.height > 10;
                            });
                        }"""))
                    except Exception:
                        has_open_win = False
                    if not has_open_win:
                        break

            time.sleep(0.2)

        timed_out = time.time() >= hard_deadline
        final_alert = self._dismiss_any_alerts(page, close_input_form=True)
        if final_alert:
            last_msg = final_alert
            if any(k in final_alert.lower() for k in err_keywords):
                return handled_pwd, False, final_alert
        # ตรวจข้อความ Error ที่หน้า EHP แสดงในแผงด้านล่าง (กรณีไม่เด้ง Popup)
        panel_msg = self._read_ehp_sql_panel_msg(page)
        if panel_msg:
            if any(k in panel_msg.lower() for k in err_keywords):
                return handled_pwd, False, panel_msg[:260]
            if not last_msg:
                last_msg = panel_msg[:180]
        if timed_out:
            return handled_pwd, False, last_msg or "หมดเวลารอการตอบสนองจาก EHP (55 วินาที)"
        return handled_pwd, True, last_msg or "สำเร็จ"

    def _read_result_grid(self, page, expected_headers: list) -> dict:
        return page.evaluate("""(expectedHeaders) => {
            const want = (expectedHeaders || []).map(h => h.toLowerCase());
            const cleanText = (s) => String(s || '').replace(/<[^>]*>/g, '').replace(/\\u00a0/g, ' ').trim().toLowerCase();
            const isVis = (el) => {
                if (!el || el.offsetParent === null) return false;
                const st = window.getComputedStyle(el);
                if (st.display === 'none' || st.visibility === 'hidden' || parseFloat(st.opacity) === 0) return false;
                const r = el.getBoundingClientRect();
                return r.width > 40 && r.height > 30 && r.right > 0 && r.bottom > 0 && r.left < window.innerWidth && r.top < window.innerHeight;
            };
            const scoreHeaders = (headers) => want.reduce((acc, w) => acc + (headers.some(h => h === w || h.includes(w)) ? 1 : 0), 0);

            let bestMatch = null;
            let bestFallback = null;
            let visibleGridCount = 0;

            if (window.Ext && Ext.ComponentQuery) {
                const grids = Ext.ComponentQuery.query('gridpanel, grid')
                    .filter(g => g.isVisible && g.isVisible(true) && g.el && isVis(g.el.dom) && !g.up('window'));
                visibleGridCount = grids.length;
                for (const g of grids) {
                    try {
                        const rawCols = (g.columnManager && g.columnManager.getColumns)
                            ? g.columnManager.getColumns()
                            : (g.getColumns ? g.getColumns() : (g.columns || []));
                        const cols = rawCols.filter(c => c && !c.hidden && c.dataIndex !== undefined && c.dataIndex !== null && c.dataIndex !== '');
                        if (cols.length < 2) continue;
                        const headers = cols.map(c => cleanText(c.text || c.dataIndex));
                        const st = g.getStore && g.getStore();
                        const recs = st ? (st.getRange ? st.getRange() : (st.data && st.data.items ? st.data.items : [])) : [];
                        if (!recs || !recs.length) continue;
                        const rows = [];
                        for (const rec of recs) {
                            const obj = {};
                            const arr = [];
                            cols.forEach((c, idx) => {
                                const key = headers[idx] || String(idx);
                                const raw = rec.get ? rec.get(c.dataIndex) : (rec.data ? rec.data[c.dataIndex] : '');
                                const val = (raw === null || raw === undefined) ? '' : String(raw).trim();
                                obj[key] = val;
                                arr.push(val);
                            });
                            rows.push({ obj, arr });
                        }
                        if (!rows.length) continue;
                        const sc = scoreHeaders(headers);
                        if (sc > 0 && (!bestMatch || sc > bestMatch.score)) {
                            bestMatch = { score: sc, source: 'extjs', headers, rows, visibleGridCount };
                        } else if (!bestFallback || rows.length > bestFallback.rows.length) {
                            bestFallback = { score: 0, source: 'extjs_fallback', headers, rows, visibleGridCount };
                        }
                    } catch (e) {}
                }
            }
            if (bestMatch) return bestMatch;

            const panels = Array.from(document.querySelectorAll('.x-grid')).filter(el => isVis(el) && !el.closest('.x-window'));
            if (!visibleGridCount) visibleGridCount = panels.length;
            for (const panel of panels) {
                const headers = Array.from(panel.querySelectorAll('.x-column-header-text, .x-column-header-text-inner'))
                    .filter(isVis)
                    .map(h => cleanText(h.innerText))
                    .filter(Boolean);
                if (headers.length < 2) continue;
                const trs = Array.from(panel.querySelectorAll('tr.x-grid-row, .x-grid-item tr')).filter(isVis);
                const rows = [];
                for (const tr of trs) {
                    const cells = Array.from(tr.querySelectorAll('td .x-grid-cell-inner'))
                        .map(c => (c.innerText || '').trim());
                    if (cells.length >= 2) {
                        const obj = {};
                        headers.forEach((h, idx) => { obj[h] = cells[idx] || ''; });
                        rows.push({ obj, arr: cells });
                    }
                }
                if (!rows.length) continue;
                const sc = scoreHeaders(headers);
                if (sc > 0 && (!bestMatch || sc > bestMatch.score)) {
                    bestMatch = { score: sc, source: 'dom', headers, rows, visibleGridCount };
                } else if (!bestFallback) {
                    bestFallback = { score: 0, source: 'dom_fallback', headers, rows, visibleGridCount };
                }
            }
            return bestMatch || bestFallback || { source: 'none', headers: [], rows: [], visibleGridCount };
        }""", expected_headers)

    def _run_select_table(self, page, sql: str, expected_headers: list, cid_password: str = "") -> tuple:
        editor_mode = "none"
        last_res = {"source": "none", "visibleGridCount": 0, "headers": []}

        for attempt in range(2):
            self._dismiss_any_alerts(page, close_input_form=True)
            if attempt == 0:
                self._click_toolbar_btn(page, "Reset")
                self._wait_loading_done(page, timeout_sec=15)
                time.sleep(0.35)
                editor_mode = self._set_sql_text(page, sql)
            self._click_toolbar_btn(page, "Run")

            handled_pwd, ok, msg = self._handle_ehp_dialogs(
                page, cid_password, wait_sec=5.5, stop_when_grid_headers=expected_headers
            )
            if not ok:
                raise RuntimeError(msg)
            self._wait_loading_done(page, timeout_sec=45)

            deadline = time.time() + 6.0
            while time.time() < deadline:
                p_found, p_ok, p_err = self._fill_visible_password_dialog(page, cid_password)
                if p_found:
                    if not p_ok:
                        raise RuntimeError(p_err)
                    handled_pwd = True
                    self._wait_loading_done(page, timeout_sec=45)
                    continue
                res = self._read_result_grid(page, expected_headers)
                if res:
                    last_res = res
                    if res.get("rows"):
                        return res["rows"], f"editor={editor_mode}, src={res.get('source')}"
                time.sleep(0.35)

            if not handled_pwd:
                break

        return [], f"editor={editor_mode}, grids={last_res.get('visibleGridCount', 0)}, headers={last_res.get('headers', [])[:4]}"

    def _do_scan_ehp(self, cid_password: str = "") -> dict:
        page = self._get_live_page()
        if page is None:
            return {"ok": False, "message": "กรุณากด 'เปิดหน้าต่าง EHP (Chrome)' และล็อกอินก่อนสแกน"}
        info = self._check_sql_ready(page)
        if not info.get("ready"):
            return {"ok": False, "message": "กรุณาเปิดเมนู 'SQL Query Statement' บนหน้าต่าง EHP ก่อนกดสแกน"}

        doc_sql = (
            "SELECT code, IFNULL(name,'') AS name, IFNULL(cid,'') AS cid, IFNULL(licenseno,'') AS licenseno "
            "FROM doctor "
            "WHERE active = 'Y' "
            "ORDER BY (IFNULL(TRIM(cid), '') != '' AND IFNULL(TRIM(licenseno), '') != '') DESC, "
            "(IFNULL(TRIM(cid), '') != '') DESC, code ASC LIMIT 40;"
        )
        item_sql = (
            "SELECT icode, IFNULL(name,'') AS name, IFNULL(price,0) AS price, "
            "IFNULL(income,'') AS income, IFNULL(nhso_adp_code,'') AS nhso_adp_code "
            "FROM nondrugitems "
            "WHERE istatus = 'Y' AND IFNULL(TRIM(income), '') != '' "
            "AND IFNULL(TRIM(nhso_adp_code), '') != '' "
            "AND income NOT IN ('01', '02') "
            "AND IFNULL(nhso_adp_code, '') != '55010' "
            "AND IFNULL(name, '') NOT LIKE '%IPD%' "
            "AND IFNULL(name, '') NOT LIKE '%ผู้ป่วยใน%' "
            "ORDER BY (nhso_adp_code IN ('55020','55021')) DESC, "
            "(IFNULL(TRIM(nhso_adp_code), '') != '') DESC, "
            "(name LIKE '%ค่าบริการผู้ป่วยนอก%' OR name LIKE '%ผู้ป่วยนอก%' OR name LIKE '%คัดกรอง%' OR name LIKE '%นวด%' OR name LIKE '%ประคบ%' OR name LIKE '%พอก%' OR name LIKE '%หลังคลอด%') DESC, "
            "income ASC, icode ASC LIMIT 45;"
        )

        doc_rows, doc_diag = self._run_select_table(page, doc_sql, ["code", "licenseno"], cid_password)
        doctors = []
        for row in doc_rows:
            obj, arr = row.get("obj", {}), row.get("arr", [])
            code = obj.get("code") or (arr[0] if len(arr) > 0 else "")
            if not code:
                continue
            doctors.append({
                "code": code,
                "name": obj.get("name") or (arr[1] if len(arr) > 1 else ""),
                "cid": obj.get("cid") or (arr[2] if len(arr) > 2 else ""),
                "licenseno": obj.get("licenseno") or (arr[3] if len(arr) > 3 else ""),
            })

        item_rows, _ = self._run_select_table(page, item_sql, ["icode", "nhso_adp_code"], cid_password)
        items = []
        for row in item_rows:
            obj, arr = row.get("obj", {}), row.get("arr", [])
            icode = obj.get("icode") or (arr[0] if len(arr) > 0 else "")
            if not icode:
                continue
            items.append({
                "icode": icode,
                "name": obj.get("name") or (arr[1] if len(arr) > 1 else ""),
                "price": obj.get("price") or (arr[2] if len(arr) > 2 else "0"),
                "income": obj.get("income") or (arr[3] if len(arr) > 3 else ""),
                "adp": obj.get("nhso_adp_code") or (arr[4] if len(arr) > 4 else ""),
            })

        if not doctors and not items:
            return {
                "ok": False,
                "doctors": [],
                "items": [],
                "message": f"สั่ง Run แล้วไม่พบแถวผลลัพธ์ ({doc_diag})"
            }

        tmt_col = ""
        try:
            col_sql = (
                "SELECT column_name, data_type FROM information_schema.columns "
                "WHERE table_schema = DATABASE() AND table_name = 'drugitems' "
                "AND column_name IN ('tpu_code', 'tmt_code', 'sks_drug_code', 'ttmt_code', 'did');"
            )
            col_rows, _ = self._run_select_table(page, col_sql, ["column_name", "data_type"], cid_password)
            found_cols = {
                (r.get("obj", {}).get("column_name") or (r.get("arr", [""])[0])).strip().lower()
                for r in col_rows
            }
            for pref in ("sks_drug_code", "tpu_code", "tmt_code"):
                if pref in found_cols:
                    tmt_col = pref
                    break
        except Exception:
            tmt_col = ""

        departments = []
        try:
            dep_sql = (
                "SELECT depcode, IFNULL(department,'') AS department FROM kskdepartment "
                "ORDER BY (department LIKE '%ตรวจโรค%' OR department LIKE '%ผู้ป่วยนอก%' OR department LIKE '%OPD%' OR depcode = '004') DESC, depcode ASC LIMIT 40;"
            )
            dep_rows, _ = self._run_select_table(page, dep_sql, ["depcode", "department"], cid_password)
            for row in dep_rows:
                obj, arr = row.get("obj", {}), row.get("arr", [])
                dc = obj.get("depcode") or (arr[0] if len(arr) > 0 else "")
                if dc:
                    departments.append({"code": dc, "name": obj.get("department") or (arr[1] if len(arr) > 1 else "")})
        except Exception:
            departments = []

        spclties = []
        try:
            sp_sql = (
                "SELECT spclty, IFNULL(name,'') AS name FROM spclty "
                "ORDER BY (spclty IN ('98','01') OR name LIKE '%ผู้ป่วยนอก%' OR name LIKE '%OPD%') DESC, spclty ASC LIMIT 40;"
            )
            sp_rows, _ = self._run_select_table(page, sp_sql, ["spclty", "name"], cid_password)
            for row in sp_rows:
                obj, arr = row.get("obj", {}), row.get("arr", [])
                sc = obj.get("spclty") or (arr[0] if len(arr) > 0 else "")
                if sc:
                    spclties.append({"code": sc, "name": obj.get("name") or (arr[1] if len(arr) > 1 else "")})
        except Exception:
            spclties = []

        return {
            "ok": True,
            "doctors": doctors,
            "items": items,
            "departments": departments,
            "spclties": spclties,
            "drug_tmt_col": tmt_col,
            "message": f"สแกนสำเร็จ: แพทย์ {len(doctors)} | ค่าบริการ {len(items)} | ห้องตรวจ {len(departments)} | แผนก {len(spclties)}" + (f" | TMT: {tmt_col}" if tmt_col else "")
        }

    @staticmethod
    def _parse_fdh_error_row(row_dict: dict) -> dict:
        check_req = (row_dict.get("check_req") or "").strip()
        resp_raw = (row_dict.get("resp_raw") or "").strip()
        fdh_st = (row_dict.get("fdh_st") or "").strip()
        send_st = (row_dict.get("send_st") or "").strip()
        sql_diag = (row_dict.get("sql_diag") or "").strip()

        extracted_msgs = []
        codes = []

        def add_code(c: str):
            c = (c or "").strip().upper()
            if c and c not in codes:
                codes.append(c)

        if sql_diag:
            for sc in sql_diag.split(","):
                add_code(sc)

        # Try parsing JSON response from FDH if available
        if resp_raw.startswith("{") or resp_raw.startswith("["):
            try:
                parsed = json.loads(resp_raw)
                def walk(obj):
                    if isinstance(obj, dict):
                        for ck in ("code", "error_code", "errorCode", "status_code", "err_code"):
                            val = obj.get(ck)
                            if val is not None and str(val).strip():
                                sv = str(val).strip().upper()
                                if sv not in ("200", "0", "OK", "SUCCESS", "TRUE"):
                                    add_code(sv)
                        for mk in ("message_th", "message", "reason", "description", "detail", "error_message", "err_msg"):
                            val = obj.get(mk)
                            if isinstance(val, str) and val.strip():
                                s = val.strip()
                                if s not in extracted_msgs:
                                    extracted_msgs.append(s)
                        for v in obj.values():
                            if isinstance(v, (dict, list)):
                                walk(v)
                    elif isinstance(obj, list):
                        for item in obj:
                            walk(item)
                walk(parsed)
            except Exception:
                pass

        combined_text = f"{check_req} {resp_raw}"
        # Regex extraction for standard NHSO FDH error codes
        for m in re.findall(r"\b((?:S|L|F|M|C|E)\d{3}|(?:PF|PP|OP)\d{3,}[A-Z0-9]{2,}|1101|1102|3000)\b", combined_text, re.IGNORECASE):
            add_code(m.upper())

        if "INVOICE_NO" in combined_text.upper():
            add_code("INVOICE_NO")
        if "PERMITNO" in combined_text.upper() or "ไม่มีเลขAUTH" in combined_text.upper().replace(" ", ""):
            add_code("PERMITNO")
        if "DIAGNOSIS.DIAG" in combined_text.upper() or "ขาดรหัสโรค" in combined_text:
            add_code("NO_DIAG")
        if "PROFESSION_ID" in combined_text.upper() or "ขาดผู้ให้บริการ" in combined_text:
            add_code("NO_DOC")
        if "STDCODE ว่าง" in combined_text or "CHAD.STDCODE" in combined_text.upper():
            add_code("NO_STDCODE")

        # Remove generic wrapper codes if specific codes exist
        specific = [c for c in codes if c not in ("1101", "1102", "F203")]
        if specific:
            codes = specific

        code_meta = {
            "S140": ("STDCODE ซ้ำใน Visit เดียวกัน", "auto_fix", "กดปุ่ม 'ซ่อมเคส Error อัตโนมัติ' โปรแกรมจะตัดรายการซ้ำให้"),
            "L108": ("หมวด BILLGRCS ไม่ตรงรหัสมาตรฐาน ADP", "auto_fix", "กดปุ่ม 'ซ่อมเคส Error อัตโนมัติ' โปรแกรมจะปรับหมวดให้ตรง สปสช."),
            "L208": ("ยาหมวด 03 ยังไม่อนุมัติใน Drug Catalog สปสช.", "adp_only_fix", "เลือกโหมด 'เฉพาะบริการ/หัตถการ (ADP) ข้ามค่ายา 03' แล้วกดซ่อม หรือส่ง Drug Catalog อนุมัติก่อน"),
            "L100": ("สิทธิ์ INSCL เป็น 99/XXX ไม่มีใน สปสช.", "auto_fix", "กดปุ่ม 'ซ่อมเคส Error อัตโนมัติ' โปรแกรมจะแมปสิทธิ์จริงจาก JHCIS ให้"),
            "F103": ("ที่อยู่ผู้ป่วยไม่ครบ 6 หลัก", "auto_fix", "กดปุ่ม 'ซ่อมเคส Error อัตโนมัติ' โปรแกรมจะเติมรหัสที่อยู่ 6 หลักให้"),
            "F115": ("รูปแบบ STDCODE ไม่ถูกต้อง (มีภาษาไทย/ช่องว่าง/อักขระพิเศษ)", "auto_fix", "กดปุ่ม 'ซ่อมเคส Error อัตโนมัติ' โปรแกรมจะล้างและคัดรายการรูปแบบผิดออกให้"),
            "F203": ("นำเข้าไม่สำเร็จ (มักพ่วงจาก F103)", "auto_fix", "กดปุ่ม 'ซ่อมเคส Error อัตโนมัติ' เพื่อแก้ข้อมูลที่อยู่/โครงสร้าง"),
            "M101": ("ขาดรหัส er_pt_type / UCAE", "auto_fix", "กดปุ่ม 'ซ่อมเคส Error อัตโนมัติ' โปรแกรมจะเติม er_pt_type=3 ให้"),
            "INVOICE_NO": ("เลขใบแจ้งหนี้เป็น 0", "auto_fix", "กดปุ่ม 'ซ่อมเคส Error อัตโนมัติ' โปรแกรมจะสร้างสายใบแจ้งหนี้ให้ครบ"),
            "NO_DOC": ("ขาดผู้ให้บริการ / เลขใบประกอบวิชาชีพ", "auto_fix", "เลือกผู้ให้บริการในข้อ 3 แล้วกดปุ่มซ่อมอัตโนมัติ"),
            "NO_STDCODE": ("รายการค่ารักษาขาดรหัสมาตรฐาน STDCODE", "auto_fix", "กดปุ่ม 'ซ่อมเคส Error อัตโนมัติ' โปรแกรมจะคัดออกและเติมรหัสมาตรฐานให้"),
            "PERMITNO": ("ขาดเลข Auth / EP Code", "source_fix", "ถ้าใน JHCIS มีเลข EP กดซ่อมจะเติมให้ แต่ถ้าไม่มีต้องไปเช็ก/ปิดสิทธิ์ต้นทาง"),
            "S137": ("ส่งเบิกย้อนหลังด้วย Authen (ต้องใช้เลขปิดสิทธิ์ EP)", "source_fix", "ตรวจสอบเลขปิดสิทธิ์ EP ใน JHCIS หากมีให้กดซ่อม หากไม่มีไม่สามารถเบิกย้อนหลังข้ามวันได้"),
            "NO_DIAG": ("ไม่มีรหัสวินิจฉัยโรค (ICD-10)", "source_fix", "กลับไปลงรหัสโรค ICD-10 ใน JHCIS ของคนไข้รายนี้ แล้วนำเข้า/ซ่อมใหม่"),
            "3000": ("ไม่ผ่านเงื่อนไขกองทุน Fee Schedule สปสช.", "source_fix", "ตรวจสอบเงื่อนไขกองทุน (เพศ/สิทธิ์/Whitelist รายการเบิก) ในหน้า FDH"),
        }

        fix_type = "source_fix"
        advices = []
        has_auto = False
        has_adp_only = False
        has_source = False

        for c in codes:
            if c in code_meta:
                _, ftype, adv = code_meta[c]
            elif c.startswith(("PF", "PP", "OP")):
                ftype = "source_fix"
                adv = "ไม่ผ่านเงื่อนไขกองทุน Fee Schedule (เพศ/สิทธิ์/Whitelist) — ตรวจสอบรายการที่ขอเบิก"
            else:
                ftype = "source_fix"
                adv = "ตรวจสอบรายละเอียดเหตุผลตีกลับจาก สปสช."
            if ftype == "auto_fix":
                has_auto = True
            elif ftype == "adp_only_fix":
                has_adp_only = True
            else:
                has_source = True
            if adv not in advices:
                advices.append(adv)

        if has_adp_only and not has_source:
            fix_type = "adp_only_fix"
        elif (has_auto or has_adp_only) and not has_source:
            fix_type = "auto_fix"
        elif (has_auto or has_adp_only) and has_source:
            fix_type = "mixed_fix"
        else:
            fix_type = "source_fix"

        if not codes and fdh_st.lower() in ("rejected", "canceled", "cancelled", "error", "fail"):
            add_code("3000")
            if not advices:
                advices.append("โครงสร้าง 13 แฟ้มผ่านแล้ว — ตรวจสอบเงื่อนไขกองทุน/Whitelist ในหน้า Popup รายละเอียด สปสช.")

        reason_parts = []
        if check_req and check_req.lower() != "ready":
            reason_parts.append(check_req)
        if sql_diag:
            diag_descs = [code_meta[c][0] for c in codes if c in code_meta]
            if diag_descs:
                reason_parts.append("ตรวจพบจากฐาน EHP: " + " + ".join(diag_descs))
        if extracted_msgs:
            reason_parts.append(" | ".join(extracted_msgs[:3]))
        elif resp_raw and resp_raw.upper() != "OK" and not extracted_msgs:
            clean_resp = re.sub(r"\s+", " ", resp_raw).strip()
            reason_parts.append(clean_resp[:220])
        if not reason_parts and fdh_st:
            reason_parts.append(f"สถานะ FDH: {fdh_st} (สปสช. ตีกลับ — เปิดดูรายละเอียดเงื่อนไขกองทุนในหน้า EHP)")

        return {
            "vstdate": (row_dict.get("vstdate") or "")[:10],
            "vn": row_dict.get("vn") or "",
            "hn": row_dict.get("hn") or "",
            "cid": row_dict.get("cid") or "",
            "fullname": (row_dict.get("fullname") or "").strip(),
            "send_st": send_st,
            "fdh_st": fdh_st,
            "codes": codes if codes else ([fdh_st.upper()] if fdh_st else ["UNKNOWN"]),
            "reason": " / ".join(reason_parts)[:320] or "-",
            "fix_type": fix_type,
            "advice": " • ".join(advices[:2]) or "ตรวจสอบข้อมูลในหน้า 13 แฟ้ม (FDH)"
        }

    def _list_all_pages(self):
        pages = []
        try:
            if self._browser is not None:
                for ctx in self._browser.contexts:
                    for p in ctx.pages:
                        if not p.is_closed():
                            pages.append(p)
            elif self._context is not None:
                pages = [p for p in self._context.pages if not p.is_closed()]
        except Exception:
            pages = []
        return pages

    def _get_fdh_page(self, open_if_missing: bool = False, url: str = FDH_PORTAL_URL, force_reload_if_blank: bool = False):
        for p in reversed(self._list_all_pages()):
            if "fdh.moph.go.th" in (p.url or "").lower():
                if force_reload_if_blank:
                    try:
                        has_body = bool(p.evaluate("() => Boolean(document.body && (document.body.innerText || '').trim().length > 20)"))
                        if not has_body:
                            p.goto(url, wait_until="commit", timeout=20000)
                    except Exception:
                        pass
                return p

        if not open_if_missing:
            return None

        if self._browser is None or self._context is None:
            if self._try_attach_existing_cdp():
                p_found = self._get_fdh_page(open_if_missing=False, url=url, force_reload_if_blank=force_reload_if_blank)
                if p_found is not None:
                    return p_found
            else:
                res = self._do_open_browser(url)
                if not res.get("ok"):
                    return None
                time.sleep(1.0)
                return self._get_fdh_page(open_if_missing=False, url=url)

        # เปิดแท็บ FDH ภายใน Chrome ที่เชื่อม CDP ไว้แล้ว (ห้าม spawn chrome.exe แบบไม่มี --remote-debugging-port)
        try:
            p = self._context.new_page()
            p.goto(url, wait_until="commit", timeout=20000)
            time.sleep(0.5)
            return p
        except Exception:
            for p in reversed(self._list_all_pages()):
                if "fdh.moph.go.th" in (p.url or "").lower():
                    return p
            return None

    def _do_open_fdh(self, url: str = FDH_PORTAL_URL) -> dict:
        p = self._get_fdh_page(open_if_missing=True, url=url, force_reload_if_blank=True)
        if p is None:
            return {"ok": False, "message": "ไม่สามารถเปิดแท็บเว็บ FDH ใน Chrome ได้ กรุณากด 'เปิดหน้าต่าง EHP (Chrome)' ก่อน"}
        try:
            p.bring_to_front()
            has_tok = bool(p.evaluate("""() => Boolean(
                localStorage.getItem('moph_access_token')
                || localStorage.getItem('dashboard_token_nhso')
                || localStorage.getItem('dashboard_token')
            )"""))
            if has_tok:
                return {"ok": True, "logged_in": True, "message": "เปิดหน้าเว็บ FDH แล้ว (พบ Token ล็อกอิน — กดปุ่ม 'เช็กผลเคลมจริงจาก FDH (API)' ได้เลย)"}
            return {"ok": True, "logged_in": False, "message": "เปิดหน้าเว็บ FDH ในแท็บ Chrome แล้ว — กรุณาล็อกอิน 1 ครั้ง จากนั้นกลับมากด 'เช็กผลเคลมจริงจาก FDH (API)'"}
        except Exception:
            return {"ok": True, "logged_in": False, "message": "เปิดแท็บหน้าเว็บ FDH ใน Chrome แล้ว — รอหน้าเว็บโหลดและล็อกอิน 1 ครั้ง จากนั้นกด 'เช็กผลเคลมจริงจาก FDH (API)'"}

    def _capture_fdh_lookup_headers(self, page) -> dict:
        """ดักจับ Request Headers จริงจากคำขอ /13files/lookup ที่หน้าเว็บ FDH ยิงเอง (ไม่บล็อก response body จึงไม่ค้าง)"""
        captured = {}
        forbidden_exact = {
            "host", "connection", "content-length", "cookie", "origin", "referer",
            "user-agent", "accept-encoding", "accept-language", "pragma", "cache-control",
            "priority", "dnt", "upgrade-insecure-requests"
        }

        def _on_req(req):
            try:
                u = (req.url or "").lower()
                if "/13files/lookup" in u or "/13files/status-tracks" in u:
                    hdrs = req.headers or {}
                    clean = {}
                    for k, v in hdrs.items():
                        kl = (k or "").strip().lower()
                        if not kl or kl.startswith(":") or kl.startswith("sec-") or kl in forbidden_exact:
                            continue
                        if v is not None and str(v).strip() != "":
                            clean[k] = str(v).strip()
                    if clean or "/13files/lookup" in u:
                        captured["headers"] = clean
                        captured["url"] = req.url
            except Exception:
                pass

        page.on("request", _on_req)
        try:
            target_url = "https://fdh.moph.go.th/hospital/nhso/export-13-file"
            cur_url = (page.url or "").lower()
            if "/nhso/export-13-file" in cur_url:
                try:
                    page.reload(wait_until="commit", timeout=15000)
                except Exception:
                    pass
            else:
                try:
                    page.goto(target_url, wait_until="commit", timeout=15000)
                except Exception:
                    pass

            deadline = time.time() + 12.0
            while time.time() < deadline and "url" not in captured:
                time.sleep(0.25)
        finally:
            try:
                page.remove_listener("request", _on_req)
            except Exception:
                pass

        return captured.get("headers") if "url" in captured else None

    def _do_scan_fdh_portal(self, start_date: str, end_date: str, filter_by_date: bool = True, only_error: bool = True) -> dict:
        p = self._get_fdh_page(open_if_missing=True, url=FDH_PORTAL_URL)
        if p is None:
            return {"ok": False, "message": "กรุณากด 'เปิดหน้าต่าง EHP (Chrome)' หรือ 'เปิดเว็บ FDH' ก่อนครับ"}

        s_dt = re.sub(r"[^0-9-]", "", (start_date or "").strip())[:10]
        e_dt = re.sub(r"[^0-9-]", "", (end_date or start_date or "").strip())[:10]
        if s_dt and e_dt and s_dt > e_dt:
            s_dt, e_dt = e_dt, s_dt

        eval_js = """async ({ sDate, eDate, filterByDate, onlyError, presetHeaders }) => {
            const extractList = (j) => {
                if (!j) return [];
                if (Array.isArray(j)) return j;
                if (Array.isArray(j.data)) return j.data;
                if (j.data && Array.isArray(j.data.data)) return j.data.data;
                if (j.data && Array.isArray(j.data.items)) return j.data.items;
                if (j.data && Array.isArray(j.data.rows)) return j.data.rows;
                if (j.data && Array.isArray(j.data.list)) return j.data.list;
                if (Array.isArray(j.items)) return j.items;
                if (Array.isArray(j.rows)) return j.rows;
                return [];
            };
            const seqToIso = (seq) => {
                const s = String(seq || '').trim();
                if (s.length >= 6 && /^\d{6}/.test(s)) {
                    const ce = (2500 + parseInt(s.slice(0, 2), 10)) - 543;
                    return `${String(ce).padStart(4, '0')}-${s.slice(2, 4)}-${s.slice(4, 6)}`;
                }
                return '';
            };
            const cleanTok = (raw) => String(raw || '').trim().replace(/^"+|"+$/g, '').trim();
            const collectStorageTokens = () => {
                const found = [];
                const pushTok = (val) => {
                    const c = cleanTok(val);
                    if (c && c.length >= 16 && !found.includes(c)) found.push(c);
                };
                const priorityKeys = ['moph_access_token', 'dashboard_token_nhso', 'dashboard_token', 'access_token', 'token', 'jwt', 'auth_token'];
                for (const store of [localStorage, sessionStorage]) {
                    for (const k of priorityKeys) {
                        try { pushTok(store.getItem(k)); } catch (_) {}
                    }
                    try {
                        for (let i = 0; i < store.length; i++) {
                            const k = store.key(i);
                            if (!k) continue;
                            const raw = store.getItem(k) || '';
                            if (!raw) continue;
                            if (/token|auth|jwt|bearer/i.test(k) || raw.startsWith('eyJ')) {
                                pushTok(raw);
                            }
                            if (raw.startsWith('{') && raw.length < 20000) {
                                try {
                                    const obj = JSON.parse(raw);
                                    for (const fk of ['token', 'access_token', 'accessToken', 'jwt', 'moph_access_token', 'dashboard_token_nhso']) {
                                        if (obj && typeof obj[fk] === 'string') pushTok(obj[fk]);
                                    }
                                } catch (_) {}
                            }
                        }
                    } catch (_) {}
                }
                return found;
            };

            const baseLookup = 'https://fdh.moph.go.th/api/v1/auth/portal/ucs/13files/lookup';
            const headerCandidates = [];
            if (presetHeaders && typeof presetHeaders === 'object') {
                headerCandidates.push({ label: 'captured_fdh_headers', headers: Object.assign({ 'Accept': 'application/json' }, presetHeaders) });
            }
            // Layer 1: ทดลองใช้ Cookie Session ของเบราว์เซอร์โดยตรง (ไม่ส่ง Authorization header ที่อาจผิดตัว)
            headerCandidates.push({ label: 'cookie_only', headers: { 'Accept': 'application/json' } });

            // Layer 2: ทดลอง Token ทั้งหมดจาก localStorage / sessionStorage ในหลายรูปแบบ Header
            const toks = collectStorageTokens();
            for (const tok of toks) {
                const hasBearer = /^Bearer\s+/i.test(tok);
                headerCandidates.push({
                    label: 'bearer',
                    headers: { 'Accept': 'application/json', 'Authorization': hasBearer ? tok : ('Bearer ' + tok) }
                });
                if (!hasBearer) {
                    headerCandidates.push({ label: 'raw_auth', headers: { 'Accept': 'application/json', 'Authorization': tok } });
                    headerCandidates.push({ label: 'x_access_token', headers: { 'Accept': 'application/json', 'x-access-token': tok } });
                }
            }

            let activeHeaders = null;
            let activeLabel = '';
            let firstJson = null;
            let lastStatus = 0;
            let lastErrBody = '';
            let pageSize = 50;

            for (const cand of headerCandidates) {
                try {
                    const url = `${baseLookup}?start_date=&end_date=&cid=&hn=&an=&patient=&seq=&uid=&hcode=&id_active=false&fiscal_year=&status=&page=1&size=${pageSize}`;
                    const resp = await fetch(url, {
                        method: 'GET',
                        credentials: 'include',
                        headers: cand.headers
                    });
                    lastStatus = resp.status;
                    if (resp.ok) {
                        firstJson = await resp.json();
                        activeHeaders = cand.headers;
                        activeLabel = cand.label;
                        break;
                    }
                    if (resp.status === 400 || resp.status === 422) {
                        const r10 = await fetch(`${baseLookup}?start_date=&end_date=&cid=&hn=&an=&patient=&seq=&uid=&hcode=&id_active=false&fiscal_year=&status=&page=1&size=10`, {
                            method: 'GET',
                            credentials: 'include',
                            headers: cand.headers
                        });
                        lastStatus = r10.status;
                        if (r10.ok) {
                            pageSize = 10;
                            firstJson = await r10.json();
                            activeHeaders = cand.headers;
                            activeLabel = cand.label;
                            break;
                        }
                    }
                    try { lastErrBody = (await resp.text()).slice(0, 180); } catch (_) {}
                } catch (e) {
                    lastErrBody = String(e);
                }
            }

            if (!activeHeaders) {
                return {
                    ok: false,
                    need_capture: lastStatus === 401 || lastStatus === 403,
                    last_status: lastStatus,
                    last_err: lastErrBody,
                    message: `ยืนยันตัวตนกับ FDH API ไม่ผ่าน (HTTP ${lastStatus || 'ERR'})`
                };
            }

            // ดึงรายการจาก FDH สูงสุด 500 รายการ
            let allRaw = extractList(firstJson);
            let activeIdFlag = 'false';
            if (!allRaw.length) {
                try {
                    const rTrue = await fetch(`${baseLookup}?start_date=&end_date=&cid=&hn=&an=&patient=&seq=&uid=&hcode=&id_active=true&fiscal_year=&status=&page=1&size=${pageSize}`, {
                        method: 'GET',
                        credentials: 'include',
                        headers: activeHeaders
                    });
                    if (rTrue.ok) {
                        const jTrue = await rTrue.json();
                        const listTrue = extractList(jTrue);
                        if (listTrue.length) {
                            firstJson = jTrue;
                            allRaw = listTrue;
                            activeIdFlag = 'true';
                        }
                    }
                } catch (_) {}
            }

            const totalMeta = Number(
                (firstJson && (firstJson.total || firstJson.total_records || (firstJson.data && firstJson.data.total) || (firstJson.pagination && firstJson.pagination.total))) || 0
            );
            const maxPages = pageSize <= 10 ? 25 : 10;
            if (allRaw.length >= pageSize && (!totalMeta || allRaw.length < totalMeta)) {
                for (let pg = 2; pg <= maxPages; pg++) {
                    const url = `${baseLookup}?start_date=&end_date=&cid=&hn=&an=&patient=&seq=&uid=&hcode=&id_active=${activeIdFlag}&fiscal_year=&status=&page=${pg}&size=${pageSize}`;
                    const r = await fetch(url, {
                        method: 'GET',
                        credentials: 'include',
                        headers: activeHeaders
                    });
                    if (!r.ok) break;
                    const j = await r.json();
                    const chunk = extractList(j);
                    if (!chunk.length) break;
                    allRaw = allRaw.concat(chunk);
                    if (chunk.length < pageSize || (totalMeta && allRaw.length >= totalMeta)) break;
                }
            }

            // แปลงฟิลด์ + กรองช่วงวันที่และสถานะ
            const normalized = [];
            const seenUid = new Set();
            for (const r of allRaw) {
                if (!r || typeof r !== 'object') continue;
                const uid = String(r.transaction_uid || r.transactionUid || r.trans_uid || r.uid || r.claim_uid || r.id || '').trim();
                const seq = String(r.seq || r.vn || '').trim();
                const hn = String(r.hn || '').trim();
                const cid = String(r.cid || r.pid || '').trim();
                const fullname = String(r.patient_name || r.patient || r.fullname || r.name || '').trim();
                const stRaw = String(r.status || r.claim_status || r.status_en || '').trim();
                const stTh = String(r.status_th || r.status_name || '').trim();
                const vDate = seqToIso(seq) || String(r.service_date || r.vstdate || r.date_serv || '').slice(0, 10);

                const dedupKey = uid || (seq + '_' + hn);
                if (!dedupKey || seenUid.has(dedupKey)) continue;
                seenUid.add(dedupKey);

                if (filterByDate && sDate && eDate && vDate) {
                    if (vDate < sDate || vDate > eDate) continue;
                }

                const stLow = (stRaw + ' ' + stTh).toLowerCase();
                const isPassed = (
                    stLow.includes('approved') || stLow.includes('success') || stLow.includes('paid')
                    || stLow.includes('ผ่าน') || stLow.includes('อนุมัติ') || stLow.includes('จ่ายชดเชย')
                ) && !stLow.includes('ไม่ผ่าน') && !stLow.includes('ปฏิเสธ') && !stLow.includes('ยกเลิก');

                if (onlyError && isPassed) continue;

                normalized.push({
                    uid,
                    vstdate: vDate,
                    vn: seq,
                    hn,
                    cid,
                    fullname,
                    fdh_st: stRaw || stTh || 'rejected',
                    status_th: stTh
                });
            }

            // ยิง POST /status-tracks/details/{uid} แบบขนานชุดละ 8 เคส เพื่อดึงเหตุผล Error จริงจาก สปสช. ครบทุกเคส!
            const targetList = normalized.slice(0, 250);
            const BATCH = 8;
            for (let i = 0; i < targetList.length; i += BATCH) {
                const slice = targetList.slice(i, i + BATCH);
                await Promise.all(slice.map(async (item) => {
                    if (!item.uid) { item.detail = null; return; }
                    try {
                        const dUrl = `https://fdh.moph.go.th/api/v1/auth/portal/ucs/13files/status-tracks/details/${encodeURIComponent(item.uid)}`;
                        let r = await fetch(dUrl, {
                            method: 'POST',
                            credentials: 'include',
                            headers: activeHeaders
                        });
                        if (!r.ok && (r.status === 400 || r.status === 415)) {
                            r = await fetch(dUrl, {
                                method: 'POST',
                                credentials: 'include',
                                headers: Object.assign({ 'Content-Type': 'application/json' }, activeHeaders),
                                body: '{}'
                            });
                        }
                        if (r.ok) {
                            const j = await r.json();
                            item.detail = (j && j.data) ? j.data : j;
                        } else {
                            item.detail = { http_error: r.status };
                        }
                    } catch (e) {
                        item.detail = { fetch_error: String(e) };
                    }
                }));
            }

            return {
                ok: true,
                auth_mode: activeLabel,
                total_portal_fetched: allRaw.length,
                rows: targetList
            };
        }"""

        preset = dict(self._fdh_portal_headers) if self._fdh_portal_headers else None
        try:
            raw_res = p.evaluate(eval_js, {
                "sDate": s_dt,
                "eDate": e_dt,
                "filterByDate": bool(filter_by_date),
                "onlyError": bool(only_error),
                "presetHeaders": preset
            })
        except Exception as e:
            return {"ok": False, "message": f"ดึงข้อมูลจากเว็บ FDH ไม่สำเร็จ: {e}"}

        # Layer 3: หากยังติด 401/403 ให้ดักจับ Header จริงจากคำขอ /13files/lookup ที่หน้าเว็บ FDH ยิงเองแล้วลองใหม่ทันที
        if isinstance(raw_res, dict) and not raw_res.get("ok") and raw_res.get("need_capture"):
            self._fdh_portal_headers = {}
            captured_hdrs = self._capture_fdh_lookup_headers(p)
            if captured_hdrs is not None:
                self._fdh_portal_headers = dict(captured_hdrs)
                try:
                    raw_res = p.evaluate(eval_js, {
                        "sDate": s_dt,
                        "eDate": e_dt,
                        "filterByDate": bool(filter_by_date),
                        "onlyError": bool(only_error),
                        "presetHeaders": captured_hdrs
                    })
                except Exception as e:
                    return {"ok": False, "message": f"ดึงข้อมูลหลังจับ Header FDH ไม่สำเร็จ: {e}"}

        if not isinstance(raw_res, dict) or not raw_res.get("ok"):
            if isinstance(raw_res, dict) and raw_res.get("need_capture"):
                try:
                    p.bring_to_front()
                except Exception:
                    pass
            detail_msg = (raw_res or {}).get("last_err") or ""
            base_msg = (raw_res or {}).get("message") or "ไม่สามารถดึงผลเคลมจาก FDH ได้"
            if detail_msg:
                base_msg = f"{base_msg} ({detail_msg[:120]})"
            return {
                "ok": False,
                "need_login": bool((raw_res or {}).get("need_capture")),
                "message": f"{base_msg} — กรุณาตรวจว่าแท็บ FDH ในหน้าต่าง Chrome เดียวกับ EHP ล็อกอินเข้าหน้า 'ข้อมูล NHSO DP' เรียบร้อยแล้ว"
            }

        items = raw_res.get("rows") or []
        total_portal = int(raw_res.get("total_portal_fetched") or 0)
        parsed_rows = []
        code_counts = {}
        auto_cnt = 0
        adp_only_cnt = 0
        source_cnt = 0

        for it in items:
            det = it.get("detail")
            if isinstance(det, list) and det:
                det = det[0]
            if not isinstance(det, dict):
                det = {}

            res_list = det.get("results") or det.get("result") or []
            if not isinstance(res_list, list):
                res_list = []

            vn = str(det.get("seq") or it.get("vn") or "").strip()
            hn = str(det.get("hn") or it.get("hn") or "").strip()
            cid = str(it.get("cid") or "").strip()
            fullname = str(it.get("fullname") or "").strip()
            vstdate = str(it.get("vstdate") or "").strip()
            fdh_st = str(it.get("fdh_st") or "").strip()
            st_obj = det.get("status")
            st_desc = st_obj.get("message", "") if isinstance(st_obj, dict) else ""

            if vn and res_list:
                self._merge_captured_fdh({
                    vn: {
                        "vstdate": vstdate,
                        "vn": vn,
                        "hn": hn,
                        "inscl": "",
                        "permit_no": "",
                        "fdh_st": fdh_st,
                        "results": res_list
                    }
                })

            resp_payload = {"results": res_list}
            if st_desc and not res_list:
                resp_payload["message"] = st_desc
            if isinstance(st_obj, dict) and st_obj.get("code") and not res_list:
                resp_payload["code"] = str(st_obj.get("code"))

            row_dict = {
                "vstdate": vstdate,
                "vn": vn,
                "hn": hn,
                "cid": cid,
                "fullname": fullname or (f"CID {cid}" if cid else "-"),
                "send_st": "Y",
                "fdh_st": it.get("status_th") or fdh_st or "rejected",
                "check_req": "Ready",
                "resp_raw": json.dumps(resp_payload, ensure_ascii=False),
                "sql_diag": ""
            }
            parsed = self._parse_fdh_error_row(row_dict)
            parsed_rows.append(parsed)
            if parsed["fix_type"] == "auto_fix":
                auto_cnt += 1
            elif parsed["fix_type"] == "adp_only_fix":
                adp_only_cnt += 1
            elif parsed["fix_type"] == "mixed_fix":
                auto_cnt += 1
                source_cnt += 1
            else:
                source_cnt += 1
            for c in parsed["codes"]:
                code_counts[c] = code_counts.get(c, 0) + 1

        code_summary = [
            {"code": c, "count": cnt}
            for c, cnt in sorted(code_counts.items(), key=lambda x: (-x[1], x[0]))
        ]
        dates = sorted([r["vstdate"] for r in parsed_rows if r["vstdate"]])
        out_s = dates[0] if dates else (s_dt or date.today().isoformat())
        out_e = dates[-1] if dates else (e_dt or out_s)

        if not parsed_rows:
            scope_txt = f"ช่วง {s_dt} ถึง {e_dt}" if (filter_by_date and s_dt) else "ทั้งหมด"
            msg = f"ดึงจากเว็บ FDH สำเร็จ (พบทั้งหมด {total_portal} รายการ) — ไม่มีเคสตีกลับใน{scope_txt}"
        else:
            msg = f"ดึงผลเคลมจริงจาก FDH สำเร็จ {len(parsed_rows)} เคส (จาก {total_portal} รายการในเว็บ) | โปรแกรมแก้ได้ทันที {auto_cnt + adp_only_cnt} เคส | แก้ต้นทาง/กองทุน {source_cnt} เคส"

        return {
            "ok": True,
            "source": "fdh_portal_api",
            "auth_mode": raw_res.get("auth_mode") or "",
            "start_date": out_s,
            "end_date": out_e,
            "total": len(parsed_rows),
            "auto_fix_count": auto_cnt + adp_only_cnt,
            "source_fix_count": source_cnt,
            "has_l208": "L208" in code_counts,
            "code_summary": code_summary,
            "rows": parsed_rows,
            "message": msg
        }

    def _do_scan_fdh_errors(self, start_date: str, end_date: str, cid_password: str = "", sent_only: bool = True) -> dict:
        page = self._get_live_page()
        if page is None:
            return {"ok": False, "message": "กรุณากด 'เปิดหน้าต่าง EHP (Chrome)' และล็อกอินก่อนสแกนผลตีกลับ"}
        self._attach_fdh_sniffer()
        self._harvest_fdh_logs_from_open_tabs()
        info = self._check_sql_ready(page)
        if not info.get("ready"):
            return {"ok": False, "message": "กรุณาเปิดเมนู 'SQL Query Statement' บนหน้าต่าง EHP ก่อนกดสแกน"}

        s_dt = re.sub(r"[^0-9-]", "", (start_date or "").strip())[:10]
        e_dt = re.sub(r"[^0-9-]", "", (end_date or start_date or "").strip())[:10]
        if not s_dt:
            s_dt = date.today().isoformat()
        if not e_dt:
            e_dt = s_dt
        if s_dt > e_dt:
            s_dt, e_dt = e_dt, s_dt

        diag_expr = (
            "CONCAT_WS(',', "
            "IF(EXISTS (SELECT 1 FROM opitemrece op3 LEFT JOIN nondrugitems n3 ON n3.icode = op3.icode LEFT JOIN drugitems d3 ON d3.icode = op3.icode WHERE op3.vn = f.vn GROUP BY COALESCE(NULLIF(TRIM(n3.nhso_adp_code), ''), NULLIF(TRIM(d3.sks_drug_code), ''), op3.icode) HAVING COUNT(*) > 1), 'S140', NULL), "
            "IF(EXISTS (SELECT 1 FROM opitemrece op4 INNER JOIN nondrugitems n4 ON n4.icode = op4.icode WHERE op4.vn = f.vn AND ((LEFT(IFNULL(n4.nhso_adp_code, ''), 2) = '55' AND op4.income != '12') OR (LEFT(IFNULL(n4.nhso_adp_code, ''), 2) IN ('60','61','62','63','64','67','68') AND op4.income != '13') OR (LEFT(IFNULL(n4.nhso_adp_code, ''), 2) IN ('56','57') AND op4.income != '14') OR (LEFT(IFNULL(n4.nhso_adp_code, ''), 2) = '58' AND op4.income != '15'))), 'L108', NULL), "
            "IF(EXISTS (SELECT 1 FROM opitemrece op5 WHERE op5.vn = f.vn AND (op5.income = '03' OR EXISTS (SELECT 1 FROM drugitems d5 WHERE d5.icode = op5.icode))), 'L208', NULL), "
            "IF(NOT EXISTS (SELECT 1 FROM pttype pt WHERE pt.pttype = o.pttype AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON')), 'L100', NULL), "
            "IF(NOT (TRIM(IFNULL(p.chwpart, '')) REGEXP '^[0-9]{2}$' AND TRIM(p.chwpart) != '00' AND TRIM(IFNULL(p.amppart, '')) REGEXP '^[0-9]{2}$' AND TRIM(p.amppart) != '00' AND TRIM(IFNULL(p.tmbpart, '')) REGEXP '^[0-9]{2}$' AND TRIM(p.tmbpart) != '00'), 'F103', NULL), "
            "IF(NOT EXISTS (SELECT 1 FROM visit_pttype vp WHERE vp.vn = f.vn AND IFNULL(TRIM(vp.auth_code), '') != ''), 'PERMITNO', IF(NOT EXISTS (SELECT 1 FROM visit_pttype vp2 WHERE vp2.vn = f.vn AND UPPER(TRIM(vp2.auth_code)) LIKE 'EP%'), 'S137', NULL)), "
            "IF(NOT EXISTS (SELECT 1 FROM ovstdiag dx WHERE dx.vn = f.vn AND IFNULL(TRIM(dx.icd10), '') != ''), 'NO_DIAG', NULL), "
            "IF(NOT EXISTS (SELECT 1 FROM doctor dc WHERE dc.code = o.doctor AND IFNULL(TRIM(dc.cid), '') != ''), 'NO_DOC', NULL), "
            "IF(EXISTS (SELECT 1 FROM opitemrece op6 LEFT JOIN drugitems d6 ON d6.icode = op6.icode LEFT JOIN nondrugitems n6 ON n6.icode = op6.icode WHERE op6.vn = f.vn AND ((IFNULL(TRIM(n6.nhso_adp_code), '') != '' AND NOT (TRIM(n6.nhso_adp_code) REGEXP '^[A-Za-z0-9._()-]+$')) OR (IFNULL(TRIM(d6.sks_drug_code), '') != '' AND NOT (TRIM(d6.sks_drug_code) REGEXP '^[A-Za-z0-9._()-]+$')))), 'F115', NULL), "
            "IF(EXISTS (SELECT 1 FROM opitemrece op6 WHERE op6.vn = f.vn AND NOT EXISTS (SELECT 1 FROM drugitems d6 WHERE d6.icode = op6.icode AND IFNULL(TRIM(d6.sks_drug_code), '') != '') AND NOT EXISTS (SELECT 1 FROM nondrugitems n6 WHERE n6.icode = op6.icode AND IFNULL(TRIM(n6.nhso_adp_code), '') != '')), 'NO_STDCODE', NULL), "
            "IF(NOT (EXISTS (SELECT 1 FROM rcpt_debt rd WHERE rd.vn = f.vn) AND EXISTS (SELECT 1 FROM opd_opi_fn_cr_list cr WHERE cr.vn = f.vn) AND EXISTS (SELECT 1 FROM opd_opi_fn_tr_list tr INNER JOIN opd_opi_fn_tr_detail td ON td.opd_opi_fn_tr_list_id = tr.opd_opi_fn_tr_list_id WHERE tr.vn = f.vn)), 'INVOICE_NO', NULL), "
            "IF(NOT EXISTS (SELECT 1 FROM ovst_seq sq WHERE sq.vn = f.vn AND IFNULL(sq.er_pt_type, 0) > 0), 'M101', NULL)"
            ")"
        )

        err_sql = (
            "SELECT DATE_FORMAT(o.vstdate, '%Y-%m-%d') AS vstdate, f.vn, f.hn, "
            "IFNULL(p.cid, '') AS cid, "
            "CONCAT(IFNULL(p.pname,''), IFNULL(p.fname,''), ' ', IFNULL(p.lname,'')) AS fullname, "
            "IFNULL(f.fdh_fee_schedule_status, '') AS send_st, "
            "IFNULL(f.fdh_status, '') AS fdh_st, "
            "IFNULL(f.fdh_fee_schedule_check_req, '') AS check_req, "
            "LEFT(IFNULL(f.fdh_fee_schedule_resp, ''), 1500) AS resp_raw, "
            f"{diag_expr} AS sql_diag "
            "FROM fdh_fee_schedule f "
            "INNER JOIN ovst o ON o.vn = f.vn "
            "LEFT JOIN patient p ON p.hn = f.hn "
            f"WHERE o.vstdate BETWEEN '{s_dt}' AND '{e_dt}' "
            + (
                "AND (IFNULL(LOWER(TRIM(f.fdh_status)), '') IN ('rejected', 'canceled', 'cancelled', 'error', 'fail') "
                "OR IFNULL(f.fdh_fee_schedule_status, '') IN ('N', 'C', 'E')) "
                if sent_only else
                "AND (IFNULL(TRIM(f.fdh_fee_schedule_check_req), '') NOT IN ('', 'Ready') "
                "OR IFNULL(LOWER(TRIM(f.fdh_status)), '') IN ('rejected', 'canceled', 'cancelled', 'error', 'fail') "
                "OR IFNULL(f.fdh_fee_schedule_status, '') IN ('N', 'C', 'E')) "
            ) + 
            "ORDER BY o.vstdate ASC, f.vn ASC LIMIT 300;"
        )

        raw_rows, diag = self._run_select_table(page, err_sql, ["vn", "hn", "fdh_st", "sql_diag"], cid_password)
        parsed_rows = []
        code_counts = {}
        auto_cnt = 0
        adp_only_cnt = 0
        source_cnt = 0

        for r in raw_rows:
            obj, arr = r.get("obj", {}), r.get("arr", [])
            row_dict = {
                "vstdate": obj.get("vstdate") or (arr[0] if len(arr) > 0 else ""),
                "vn": obj.get("vn") or (arr[1] if len(arr) > 1 else ""),
                "hn": obj.get("hn") or (arr[2] if len(arr) > 2 else ""),
                "cid": obj.get("cid") or (arr[3] if len(arr) > 3 else ""),
                "fullname": obj.get("fullname") or (arr[4] if len(arr) > 4 else ""),
                "send_st": obj.get("send_st") or (arr[5] if len(arr) > 5 else ""),
                "fdh_st": obj.get("fdh_st") or (arr[6] if len(arr) > 6 else ""),
                "check_req": obj.get("check_req") or (arr[7] if len(arr) > 7 else ""),
                "resp_raw": obj.get("resp_raw") or (arr[8] if len(arr) > 8 else ""),
                "sql_diag": obj.get("sql_diag") or (arr[9] if len(arr) > 9 else ""),
            }
            if not row_dict["vn"]:
                continue
            # ผสานผลตีกลับจริงจาก สปสช. ที่โปรแกรมดักจับได้อัตโนมัติจาก Chrome (ถ้ามี)
            with self._lock:
                cap = self._captured_fdh_logs.get(row_dict["vn"])
            if cap and cap.get("results"):
                row_dict["resp_raw"] = json.dumps({"results": cap["results"]}, ensure_ascii=False)
                if cap.get("fdh_st") and not row_dict.get("fdh_st"):
                    row_dict["fdh_st"] = cap["fdh_st"]
            item = self._parse_fdh_error_row(row_dict)
            parsed_rows.append(item)
            if item["fix_type"] == "auto_fix":
                auto_cnt += 1
            elif item["fix_type"] == "adp_only_fix":
                adp_only_cnt += 1
            elif item["fix_type"] == "mixed_fix":
                auto_cnt += 1
                source_cnt += 1
            else:
                source_cnt += 1
            for c in item["codes"]:
                code_counts[c] = code_counts.get(c, 0) + 1

        code_summary = [
            {"code": c, "count": cnt}
            for c, cnt in sorted(code_counts.items(), key=lambda x: (-x[1], x[0]))
        ]
        has_l208 = "L208" in code_counts
        if not parsed_rows:
            msg = f"ช่วง {s_dt} ถึง {e_dt} ไม่พบเคส Error หรือตีกลับใน fdh_fee_schedule (พร้อมส่ง/ผ่านหมดแล้ว)"
        else:
            msg = f"พบเคสมีปัญหา {len(parsed_rows)} เคส | โปรแกรมแก้ได้ทันที {auto_cnt + adp_only_cnt} เคส | ต้องแก้ต้นทาง/กฎกองทุน {source_cnt} เคส"

        return {
            "ok": True,
            "start_date": s_dt,
            "end_date": e_dt,
            "total": len(parsed_rows),
            "auto_fix_count": auto_cnt + adp_only_cnt,
            "source_fix_count": source_cnt,
            "has_l208": has_l208,
            "code_summary": code_summary,
            "rows": parsed_rows,
            "message": msg
        }

    @staticmethod
    def _speed_profile(speed_mode: str = "turbo") -> dict:
        m = (speed_mode or "turbo").strip().lower()
        if m == "safe":
            return {
                "key_wait": 0.12, "blur_wait": 0.15, "set_wait": 0.50,
                "reset_wait": 0.45, "stable": 0.40, "post_alert": 0.65,
                "pwd_blur": 0.40, "poll": 0.12, "settle_after_action": 1.5
            }
        if m == "normal":
            return {
                "key_wait": 0.08, "blur_wait": 0.10, "set_wait": 0.30,
                "reset_wait": 0.25, "stable": 0.25, "post_alert": 0.35,
                "pwd_blur": 0.28, "poll": 0.08, "settle_after_action": 1.1
            }
        # turbo: ไวแต่ให้จังหวะ uniGUI ซิงก์ CodeMirror + ตอบผล Execute ชัวร์ 100%
        return {
            "key_wait": 0.06, "blur_wait": 0.08, "set_wait": 0.22,
            "reset_wait": 0.18, "stable": 0.18, "post_alert": 0.25,
            "pwd_blur": 0.22, "poll": 0.06, "settle_after_action": 0.90
        }

    def _inspect_ehp_ui_state(self, page) -> dict:
        """ตรวจสถานะ Busy + ประเภทกล่องโต้ตอบบนหน้า EHP ในรอบ CDP เดียว (ลด overhead 4-5 เท่า)"""
        try:
            return page.evaluate("""() => {
                const isVis = (el) => {
                    if (!el || el.offsetParent === null) return false;
                    const st = window.getComputedStyle(el);
                    if (st.display === 'none' || st.visibility === 'hidden' || parseFloat(st.opacity) === 0) return false;
                    const r = el.getBoundingClientRect();
                    return r.width > 8 && r.height > 8 && r.right > 0 && r.bottom > 0;
                };
                let ajaxBusy = false;
                if (window.Ext && Ext.Ajax) {
                    if (typeof Ext.Ajax.isLoading === 'function' && Ext.Ajax.isLoading()) ajaxBusy = true;
                    else if (Ext.Ajax.requests && Object.keys(Ext.Ajax.requests).length > 0) ajaxBusy = true;
                }
                const maskMsgVis = Array.from(document.querySelectorAll('.x-mask-msg')).some(isVis);
                const wins = Array.from(document.querySelectorAll('.x-message-box, .x-window'))
                    .filter(isVis)
                    .sort((a, b) => (parseInt(getComputedStyle(a).zIndex, 10) || 0) - (parseInt(getComputedStyle(b).zIndex, 10) || 0));
                const bareMask = !wins.length && Array.from(document.querySelectorAll('.x-mask')).some(isVis);
                const busy = ajaxBusy || maskMsgVis || bareMask;

                if (!wins.length) return { busy, dialog: 'none' };

                const top = wins[wins.length - 1];
                const txt = (top.innerText || '').trim().replace(/\s+/g, ' ');
                const inp = Array.from(top.querySelectorAll("input[type='text'], input[type='password']")).find(isVis);
                const btns = Array.from(top.querySelectorAll('.x-btn, a.x-btn, button')).filter(isVis);

                if (inp) {
                    const ir = inp.getBoundingClientRect();
                    const wr = top.getBoundingClientRect();
                    const ok = btns.find(b => {
                        const t = (b.innerText || '').trim();
                        return t === 'ตกลง' || t === 'OK' || t.includes('ตกลง');
                    });
                    const okr = ok ? ok.getBoundingClientRect() : null;
                    return {
                        busy,
                        dialog: 'password',
                        text: txt,
                        inpX: ir.left + ir.width / 2,
                        inpY: ir.top + ir.height / 2,
                        blurX: wr.left + 30,
                        blurY: wr.top + 15,
                        okX: okr ? okr.left + okr.width / 2 : null,
                        okY: okr ? okr.top + okr.height / 2 : null
                    };
                }

                const yesBtn = btns.find(b => {
                    const t = (b.innerText || '').trim();
                    return t === 'ใช่ (Y)' || t.startsWith('ใช่') || t === 'Yes' || t.includes('(Y)');
                });
                if (yesBtn) {
                    const r = yesBtn.getBoundingClientRect();
                    return { busy, dialog: 'confirm', text: txt, btnX: r.left + r.width / 2, btnY: r.top + r.height / 2 };
                }

                let okBtn = null;
                for (const t of ['ตกลง', 'OK', 'ปิด']) {
                    okBtn = btns.find(el => (el.innerText || '').trim() === t || (el.innerText || '').trim().includes(t));
                    if (okBtn) break;
                }
                if (!okBtn) okBtn = top.querySelector('.x-tool-close');
                if (okBtn) {
                    const r = okBtn.getBoundingClientRect();
                    return { busy, dialog: 'alert', text: txt, btnX: r.left + r.width / 2, btnY: r.top + r.height / 2 };
                }
                return { busy, dialog: 'other', text: txt };
            }""")
        except Exception:
            return {"busy": False, "dialog": "none"}

    def _read_ehp_sql_panel_msg(self, page) -> str:
        """อ่านข้อความสถานะ/Error จากแผงด้านล่างของหน้า SQL Query Statement (เช่น Unknown column / SQL syntax / Affected rows)"""
        try:
            return str(page.evaluate("""() => {
                const isBotVis = (el) => {
                    if (!el || el.offsetParent === null) return false;
                    const st = window.getComputedStyle(el);
                    if (st.display === 'none' || st.visibility === 'hidden' || parseFloat(st.opacity) === 0) return false;
                    const r = el.getBoundingClientRect();
                    return r.width > 30 && r.height > 10 && r.top >= window.innerHeight * 0.45;
                };
                const errRe = /(unknown column|sql syntax|doesn't exist|error|exception|cannot|duplicate|denied|lock wait|incorrect|truncated|invalid|fail|ไม่อนุญาต|ผิดพลาด)/i;
                const okRe = /(\d+\s*row\(s\)|affected|done|complete|success|execute\s*ok|สำเร็จ)/i;
                const foundErr = [];
                const foundOk = [];
                for (const ta of document.querySelectorAll('textarea')) {
                    if (!isBotVis(ta) || ta.closest('.x-window')) continue;
                    const v = (ta.value || '').trim().replace(/\s+/g, ' ');
                    if (!v) continue;
                    if (errRe.test(v)) foundErr.push(v.slice(0, 260));
                    else if (okRe.test(v)) foundOk.push(v.slice(0, 140));
                }
                for (const el of document.querySelectorAll('label, .x-component, .x-toolbar-text, .x-form-display-field, span')) {
                    if (!isBotVis(el) || el.closest('.x-window') || el.children.length > 2) continue;
                    const t = (el.innerText || '').trim().replace(/\s+/g, ' ');
                    if (!t || t.length > 300) continue;
                    if (errRe.test(t)) foundErr.push(t);
                    else if (okRe.test(t)) foundOk.push(t);
                }
                if (foundErr.length) return foundErr[foundErr.length - 1];
                if (foundOk.length) return foundOk[foundOk.length - 1];
                return '';
            }""") or "").strip()
        except Exception:
            return ""

    def _handle_ehp_dialogs_fast(self, page, cid_password: str, speed_mode: str = "turbo", wait_sec: float = 8.0, max_total_sec: float = 55.0) -> tuple:
        """จัดการ Dialog ยืนยัน/รหัสผ่าน/แจ้งผลสำเร็จแบบ Event-Driven จบงานทันทีที่กดตกลงเสร็จ (เร็วกว่าเดิม 3-4 เท่า)"""
        err_keywords = (
            "invalid", "security key", "ไม่อนุญาต", "error", "sql syntax",
            "denied", "unknown column", "doesn't exist", "duplicate",
            "fail", "exception", "ผิดพลาด", "ไม่สำเร็จ", "cannot", "timeout", "lock wait",
            "incorrect", "truncated", "data too long", "column count", "ambiguous"
        )
        p_cfg = self._speed_profile(speed_mode)
        handled_pwd = False
        handled_any = False
        saw_done_alert = False
        confirm_tries = 0
        pwd_tries = 0
        alert_tries = 0
        last_action_ts = 0.0
        last_msg = ""
        now = time.time()
        deadline = now + wait_sec
        hard_deadline = now + max_total_sec

        while time.time() < deadline and time.time() < hard_deadline:
            if self._cancel_event.is_set():
                self._dismiss_any_alerts(page, close_input_form=True)
                return handled_pwd, False, "ยกเลิกโดยผู้ใช้"

            st = self._inspect_ehp_ui_state(page)
            dlg = st.get("dialog", "none")

            if dlg == "confirm" and confirm_tries < 3:
                confirm_tries += 1
                handled_any = True
                page.mouse.click(st["btnX"], st["btnY"])
                rem = max(5, int(hard_deadline - time.time()))
                if not self._wait_ehp_idle(page, min_wait=p_cfg["post_alert"], stable_sec=p_cfg["stable"], timeout_sec=min(40, rem)):
                    return handled_pwd, False, "EHP รันคำสั่งนานเกิน 40 วินาที (Loading ไม่ปิด)"
                last_action_ts = time.time()
                deadline = min(hard_deadline, max(deadline, time.time() + 3.0))
                continue

            if dlg == "password" and pwd_tries < 2:
                if not (cid_password or "").strip():
                    self._dismiss_any_alerts(page, close_input_form=True)
                    return True, False, "EHP ถามรหัสผ่าน กรุณากรอกเลขบัตรประชาชนผู้ล็อกอินในข้อ 3 ก่อนครับ"
                pwd = cid_password.strip()
                page.mouse.click(st["inpX"], st["inpY"])
                time.sleep(0.06)
                page.keyboard.press("Control+a")
                page.keyboard.press("Backspace")
                page.keyboard.insert_text(pwd)
                time.sleep(0.08)
                page.evaluate("""(pwd) => {
                    const isVis = (el) => {
                        if (!el || el.offsetParent === null) return false;
                        const r = el.getBoundingClientRect();
                        return r.width > 10 && r.height > 10;
                    };
                    const wins = Array.from(document.querySelectorAll('.x-window'))
                        .filter(isVis)
                        .sort((a, b) => (parseInt(getComputedStyle(a).zIndex, 10) || 0) - (parseInt(getComputedStyle(b).zIndex, 10) || 0));
                    const top = wins[wins.length - 1];
                    if (!top) return;
                    const inp = Array.from(top.querySelectorAll("input[type='text'], input[type='password']")).find(isVis);
                    if (inp && inp.value !== pwd) {
                        inp.value = pwd;
                        inp.dispatchEvent(new Event('input', { bubbles: true }));
                        inp.dispatchEvent(new Event('change', { bubbles: true }));
                    }
                    if (window.Ext && Ext.ComponentQuery) {
                        const fields = Ext.ComponentQuery.query('window textfield').filter(f => f.isVisible && f.isVisible(true));
                        if (fields.length) {
                            const f = fields[fields.length - 1];
                            if (f.getValue && f.getValue() !== pwd) f.setValue(pwd);
                            if (f.checkChange) f.checkChange();
                        }
                    }
                }""", pwd)
                page.mouse.click(st["blurX"], st["blurY"])
                time.sleep(p_cfg["pwd_blur"])
                if st.get("okX") is not None and st.get("okY") is not None:
                    page.mouse.click(st["okX"], st["okY"])
                else:
                    page.keyboard.press("Enter")
                pwd_tries += 1
                handled_pwd = True
                handled_any = True
                rem = max(5, int(hard_deadline - time.time()))
                if not self._wait_ehp_idle(page, min_wait=p_cfg["post_alert"], stable_sec=p_cfg["stable"], timeout_sec=min(40, rem)):
                    return handled_pwd, False, "EHP รันคำสั่งนานเกิน 40 วินาทีหลังยืนยันรหัสผ่าน"
                last_action_ts = time.time()
                deadline = min(hard_deadline, max(deadline, time.time() + 3.0))
                continue

            if dlg == "alert" and alert_tries < 4:
                alert_tries += 1
                msg = (st.get("text") or "").strip()
                if msg:
                    last_msg = msg
                page.mouse.click(st["btnX"], st["btnY"])
                if any(k in msg.lower() for k in err_keywords):
                    time.sleep(0.15)
                    return handled_pwd, False, msg
                handled_any = True
                saw_done_alert = True
                self._wait_ehp_idle(page, min_wait=p_cfg["post_alert"], stable_sec=p_cfg["stable"], timeout_sec=10)
                last_action_ts = time.time()
                st_after = self._inspect_ehp_ui_state(page)
                if not st_after.get("busy") and st_after.get("dialog") == "none":
                    return handled_pwd, True, last_msg or "สำเร็จ"
                deadline = min(hard_deadline, max(deadline, time.time() + 1.0))
                continue

            if st.get("busy"):
                deadline = min(hard_deadline, max(deadline, time.time() + 2.5))
                time.sleep(p_cfg["poll"])
                continue

            if handled_any and dlg == "none":
                wait_need = p_cfg["post_alert"] if saw_done_alert else p_cfg["settle_after_action"]
                if (time.time() - last_action_ts) >= wait_need:
                    break

            time.sleep(p_cfg["poll"])

        timed_out = time.time() >= hard_deadline
        final_alert = self._dismiss_any_alerts(page, close_input_form=True)
        if final_alert:
            last_msg = final_alert
            if any(k in final_alert.lower() for k in err_keywords):
                return handled_pwd, False, final_alert
        if timed_out:
            return handled_pwd, False, last_msg or "หมดเวลารอการตอบสนองจาก EHP (55 วินาที)"
        return handled_pwd, True, last_msg or "สำเร็จ"

    def _do_scan_existing_visits(self, start_date: str, end_date: str, cid_password: str = "") -> dict:
        """ดึงรายชื่อเคส (vstdate + cid) ที่นำเข้าใน EHP แล้วช่วงวันที่เลือก เพื่อข้ามเคสเดิมอัตโนมัติ (Delta Sync)"""
        page = self._get_live_page()
        if page is None:
            return {"ok": False, "message": "กรุณากด 'เปิดหน้าต่าง EHP (Chrome)' และล็อกอินก่อนครับ"}
        info = self._check_sql_ready(page)
        if not info.get("ready"):
            return {"ok": False, "message": "กรุณาเปิดเมนู 'SQL Query Statement' บนหน้าต่าง EHP ก่อนครับ"}

        s_dt = re.sub(r"[^0-9-]", "", (start_date or "").strip())[:10]
        e_dt = re.sub(r"[^0-9-]", "", (end_date or start_date or "").strip())[:10]
        if not s_dt:
            s_dt = date.today().isoformat()
        if not e_dt:
            e_dt = s_dt
        if s_dt > e_dt:
            s_dt, e_dt = e_dt, s_dt

        sql = (
            "SELECT DISTINCT DATE_FORMAT(o.vstdate, '%Y-%m-%d') AS vstdate, IFNULL(TRIM(p.cid), '') AS cid "
            "FROM ovst o INNER JOIN patient p ON p.hn = o.hn "
            f"WHERE o.vstdate BETWEEN '{s_dt}' AND '{e_dt}' "
            "AND IFNULL(TRIM(p.cid), '') != '' "
            "LIMIT 5000;"
        )
        rows, _ = self._run_select_table(page, sql, ["vstdate", "cid"], cid_password)
        keys = []
        seen = set()
        for r in rows:
            obj, arr = r.get("obj", {}), r.get("arr", [])
            vd = (obj.get("vstdate") or (arr[0] if len(arr) > 0 else "")).strip()[:10]
            cid = (obj.get("cid") or (arr[1] if len(arr) > 1 else "")).strip()
            if vd and cid:
                k = f"{vd}_{cid}"
                if k not in seen:
                    seen.add(k)
                    keys.append(k)
        return {
            "ok": True,
            "start_date": s_dt,
            "end_date": e_dt,
            "existing_keys": keys,
            "count": len(keys),
            "message": f"ตรวจพบเคสที่มีอยู่ใน EHP แล้ว {len(keys)} รายการ (ช่วง {s_dt} ถึง {e_dt})"
        }

    def _execute_single_stmt(self, page, sql: str, cid_password: str, speed_mode: str = "turbo") -> tuple:
        p_cfg = self._speed_profile(speed_mode)
        st0 = self._inspect_ehp_ui_state(page)
        if st0.get("dialog") != "none":
            self._dismiss_any_alerts(page, close_input_form=True)
            self._wait_ehp_idle(page, min_wait=p_cfg["reset_wait"], stable_sec=p_cfg["stable"], timeout_sec=15)
        elif st0.get("busy"):
            self._wait_ehp_idle(page, min_wait=p_cfg["reset_wait"], stable_sec=p_cfg["stable"], timeout_sec=20)

        self._click_toolbar_btn(page, "Reset")
        self._wait_ehp_idle(page, min_wait=p_cfg["reset_wait"], stable_sec=p_cfg["stable"], timeout_sec=20)
        self._set_sql_text(page, sql, speed_mode=speed_mode)
        self._click_toolbar_btn(page, "Execute")

        _, ok, msg = self._handle_ehp_dialogs_fast(page, cid_password, speed_mode=speed_mode, wait_sec=10.0, max_total_sec=60.0)
        return ok, msg

    def _do_run_batch(self, steps: list, cid_password: str, stop_on_error: bool, step_delay: float = 0.25, speed_mode: str = "turbo", verify_range: dict = None):
        page = self._get_live_page()
        if page is None:
            self._append_log({"step": 0, "title": "ตรวจสอบหน้าต่าง EHP", "ok": False, "message": "ยังไม่ได้เปิดหน้าต่าง EHP (Chrome)"})
            self._update_job(running=False, done=True, error_count=1, summary="ไม่พบหน้าต่าง EHP กรุณากดเปิด EHP ก่อน")
            return

        info = self._check_sql_ready(page)
        if not info.get("ready"):
            self._append_log({"step": 0, "title": "ตรวจสอบหน้า SQL", "ok": False, "message": "กรุณาเปิดแท็บ 'SQL Query Statement' บน EHP ก่อน"})
            self._update_job(running=False, done=True, error_count=1, summary="ยังไม่พบหน้า 'SQL Query Statement' ใน EHP")
            return

        if not (cid_password or "").strip():
            self._append_log({"step": 0, "title": "ตรวจสอบรหัสผ่าน", "ok": False, "message": "กรุณากรอกเลขบัตรประชาชนสำหรับยืนยัน Execute ก่อน"})
            self._update_job(running=False, done=True, error_count=1, summary="ยังไม่ได้กรอกเลขบัตรประชาชนสำหรับยืนยันสิทธิ์ Execute")
            return

        ok_cnt = 0
        err_cnt = 0
        total = len(steps)
        t_batch_start = time.time()
        p_cfg = self._speed_profile(speed_mode)
        hard_err_words = ("invalid", "security key", "sql syntax", "unknown column", "doesn't exist", "denied", "ไม่อนุญาต")

        for idx, item in enumerate(steps, start=1):
            if self._cancel_event.is_set():
                self._append_log({"step": idx, "title": "ยกเลิกโดยผู้ใช้", "ok": False, "message": "หยุดการทำงานกลางคัน"})
                break

            title = item.get("title") or f"คำสั่งที่ {idx}"
            sql = (item.get("sql") or "").strip()
            elapsed = time.time() - t_batch_start
            avg_per = (elapsed / (idx - 1)) if idx > 1 else 3.0
            eta = max(0.0, avg_per * (total - idx + 1))
            self._update_job(current=idx, current_title=title, elapsed_sec=round(elapsed, 1), eta_sec=round(eta, 1))

            if not sql or sql.startswith("-- ไม่มี"):
                self._append_log({"step": idx, "title": title, "ok": True, "message": "ข้าม (ไม่มีรายการ)"})
                ok_cnt += 1
                self._update_job(success_count=ok_cnt)
                continue

            t_step = time.time()
            try:
                ok, msg = self._execute_single_stmt(page, sql, cid_password.strip(), speed_mode=speed_mode)
                if not ok and not self._cancel_event.is_set() and not any(w in (msg or "").lower() for w in hard_err_words):
                    time.sleep(0.8)
                    ok, msg = self._execute_single_stmt(page, sql, cid_password.strip(), speed_mode="normal")
                    if ok:
                        msg = f"{msg} (ลองซ้ำสำเร็จ)"
                dt_s = time.time() - t_step
                if ok:
                    ok_cnt += 1
                else:
                    err_cnt += 1
                self._append_log({"step": idx, "title": title, "ok": ok, "message": f"{msg} ({dt_s:.1f}s)"})
                elapsed2 = time.time() - t_batch_start
                eta2 = max(0.0, (elapsed2 / idx) * (total - idx))
                self._update_job(success_count=ok_cnt, error_count=err_cnt, elapsed_sec=round(elapsed2, 1), eta_sec=round(eta2, 1))
                if not ok and (stop_on_error or any(w in (msg or "").lower() for w in ("invalid", "security key"))):
                    break
                if idx < total and not self._cancel_event.is_set() and step_delay > 0:
                    self._wait_ehp_idle(page, min_wait=step_delay, stable_sec=p_cfg["stable"], timeout_sec=15)
            except Exception as e:
                err_cnt += 1
                self._append_log({"step": idx, "title": title, "ok": False, "message": str(e)})
                self._update_job(error_count=err_cnt)
                if stop_on_error:
                    break

        # ตรวจยืนยันยอดจริงบนฐาน EHP ทันทีหลังจบชุด (กันอาการขึ้นสำเร็จแต่ไม่มีข้อมูลเข้าจริง)
        verify_note = ""
        if not self._cancel_event.is_set() and isinstance(verify_range, dict):
            vs = re.sub(r"[^0-9-]", "", str(verify_range.get("start_date") or ""))[:10]
            ve = re.sub(r"[^0-9-]", "", str(verify_range.get("end_date") or vs))[:10]
            if vs and ve:
                if vs > ve:
                    vs, ve = ve, vs
                self._update_job(current_title=f"กำลังตรวจยืนยันยอดจริงในฐาน EHP ({vs} ถึง {ve})...")
                try:
                    vsql = (
                        f"SELECT 'ovst' AS tbl, COUNT(*) AS total FROM ovst WHERE vstdate BETWEEN '{vs}' AND '{ve}' "
                        f"UNION ALL SELECT 'ready', COUNT(DISTINCT f.vn) FROM fdh_fee_schedule f INNER JOIN ovst o ON o.vn = f.vn "
                        f"WHERE o.vstdate BETWEEN '{vs}' AND '{ve}' AND f.fdh_fee_schedule_check_req = 'Ready';"
                    )
                    vrows, _ = self._run_select_table(page, vsql, ["tbl", "total"], cid_password.strip())
                    ovst_cnt, ready_cnt = None, None
                    for r in vrows:
                        obj, arr = r.get("obj", {}), r.get("arr", [])
                        k = (obj.get("tbl") or (arr[0] if len(arr) > 0 else "")).strip().lower()
                        val_s = (obj.get("total") or (arr[1] if len(arr) > 1 else "0")).strip()
                        val_i = int(val_s) if val_s.isdigit() else 0
                        if k == "ovst":
                            ovst_cnt = val_i
                        elif k == "ready":
                            ready_cnt = val_i
                    if ovst_cnt is not None:
                        if ovst_cnt == 0:
                            err_cnt += 1
                            verify_note = " | ⚠ ตรวจฐาน EHP พบ ovst = 0 เคส (กรุณาเช็ก Log Error ด้านบน)"
                            self._append_log({
                                "step": total + 1,
                                "title": f"ตรวจยืนยันยอดจริงในฐาน EHP ({vs} ถึง {ve})",
                                "ok": False,
                                "message": "พบ ovst = 0 เคส! ข้อมูลยังไม่เข้าฐาน กรุณาลองโหมด 'ปกติ' หรือดู Error"
                            })
                        else:
                            verify_note = f" | ยืนยันใน EHP: ovst={ovst_cnt} เคส, Ready={ready_cnt if ready_cnt is not None else 0}"
                            self._append_log({
                                "step": total + 1,
                                "title": f"ตรวจยืนยันยอดจริงในฐาน EHP ({vs} ถึง {ve})",
                                "ok": True,
                                "message": f"เข้าฐานจริง ovst = {ovst_cnt} เคส | พร้อมส่ง Ready = {ready_cnt if ready_cnt is not None else 0} เคส"
                            })
                except Exception:
                    pass

        tot_sec = time.time() - t_batch_start
        time_txt = f"{int(tot_sec // 60)} นาที {int(tot_sec % 60)} วิ" if tot_sec >= 60 else f"{tot_sec:.1f} วินาที"
        summary = f"เสร็จสิ้น ({time_txt}): สำเร็จ {ok_cnt}/{total} ขั้นตอน" + (f" | พบปัญหา {err_cnt} ขั้นตอน" if err_cnt else " (ครบถ้วน 100%)") + verify_note
        self._update_job(running=False, done=True, current_title=summary, summary=summary, error_count=err_cnt, elapsed_sec=round(tot_sec, 1), eta_sec=0.0)

    def _do_close(self):
        try:
            if self._browser is not None:
                self._browser.close()
        except Exception:
            pass
        try:
            if self._chrome_proc is not None and self._chrome_proc.poll() is None:
                self._chrome_proc.terminate()
        except Exception:
            pass
        try:
            if self._pw is not None:
                self._pw.stop()
        except Exception:
            pass
        self._browser = None
        self._context = None
        self._page = None
        self._chrome_proc = None
        self._pw = None
        self._sniffed_contexts.clear()
        self._fdh_portal_headers = {}


ehp_bot = EHPBotWorker()

# ================= NHSO Service Catalog Auto-Mapping Engine (46,420+ Official Codes) =================
def load_user_item_map() -> dict:
    if not os.path.exists(ITEM_MAP_FILE):
        return {}
    try:
        with open(ITEM_MAP_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_user_item_map(data: dict):
    try:
        with open(ITEM_MAP_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    except Exception:
        pass


class NHSOCatalogEngine:
    """โหลดฐานรหัสมาตรฐาน สปสช. ครบทุกหมวด (ADP + รพ.สต.ใช้บ่อย + ยาแผนปัจจุบัน TMT + ยาสมุนไพร TTMT)"""

    def __init__(self):
        self._lock = threading.Lock()
        self.loaded = False
        self.source_path = ""
        self.counts = {"pcu_freq": 0, "adp": 0, "tmt_modern": 0, "ttmt_herbal": 0}
        self.by_code = {}
        self.pcu_by_icd9 = defaultdict(list)
        self.service_items = []
        self.herbal_items = []
        self.modern_items = []
        self.tok_service = defaultdict(list)
        self.tok_herbal = defaultdict(list)
        self.tok_modern = defaultdict(list)

    @staticmethod
    def _norm(s: str) -> str:
        s = (s or "").lower().replace("\xa0", " ")
        s = re.sub(r"[()\[\]{},;:/\\|+_\"'-]+", " ", s)
        s = re.sub(r"(\d+)\s*(mg|mcg|g|ml|iu|%|มก\.?|มิลลิกรัม|กรัม|มล\.?)", r"\1 \2", s)
        s = s.replace("มก.", "mg").replace("มก", "mg").replace("มิลลิกรัม", "mg")
        s = s.replace("มล.", "ml").replace("มล", "ml").replace("มิลลิลิตร", "ml")
        return re.sub(r"\s+", " ", s).strip()

    @classmethod
    def _tokens(cls, s: str) -> set:
        n = cls._norm(s)
        toks = set()
        for w in n.split():
            if len(w) >= 2 or w.isdigit():
                toks.add(w)
        for m in re.findall(r"[\u0e00-\u0e7f]{3,}", n):
            toks.add(m)
        return toks

    def _find_catalog_file(self):
        search_dirs = []
        if getattr(sys, "frozen", False) and hasattr(sys, "_MEIPASS"):
            search_dirs.append(sys._MEIPASS)
            search_dirs.append(os.path.dirname(os.path.abspath(sys.executable)))
        search_dirs.append(os.path.dirname(os.path.abspath(__file__)))
        search_dirs.append(os.getcwd())

        for d in search_dirs:
            for fn in ("nhso_service_catalog.json.gz", "nhso_service_catalog.json"):
                p = os.path.join(d, fn)
                if os.path.isfile(p):
                    return p, "json"
        if os.path.isfile(USER_CATALOG_CACHE):
            return USER_CATALOG_CACHE, "json"
        for d in search_dirs:
            try:
                for fn in os.listdir(d):
                    if fn.lower().endswith(".xlsx") and "service catalog" in fn.lower():
                        return os.path.join(d, fn), "xlsx"
            except Exception:
                pass
        return "", ""

    @staticmethod
    def _build_from_xlsx(xlsx_path: str) -> dict:
        import openpyxl
        wb = openpyxl.load_workbook(xlsx_path, read_only=True, data_only=True)

        def clean_code(v):
            if v is None:
                return ""
            if isinstance(v, float):
                return str(int(v)) if v.is_integer() else str(v).strip()
            s = str(v).strip()
            return s[:-2] if (s.endswith(".0") and s[:-2].isdigit()) else s

        def clean_float(v):
            if v is None:
                return 0.0
            try:
                return round(float(str(v).strip().replace(",", "")), 2)
            except Exception:
                return 0.0

        def clean_str(v):
            return re.sub(r"\s+", " ", str(v or "").replace("\xa0", " ")).strip()

        pcu_exp_inc = {
            "ค่าตรวจทางห้องปฏิบัติการ": "07",
            "X-RAY": "08",
            "ค่าอุปกรณ์": "10",
            "ค่าบริการทางการพยาบาล": "12",
            "หัตถการ": "11",
        }
        service_sheets = ["01", "02", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "17", "18 PP", "19 ค่าอื่นๆ"]
        adp_list, adp_seen, adp_inc_map = [], set(), {}
        for sname in service_sheets:
            if sname not in wb.sheetnames:
                continue
            ws = wb[sname]
            it = ws.iter_rows(values_only=True)
            next(it, None)
            m_num = re.match(r"^(\d+)", sname)
            inc_code = m_num.group(1).zfill(2) if m_num else "12"
            for r in it:
                if not r or len(r) < 3:
                    continue
                work_code = clean_code(r[1])
                name = clean_str(r[2])
                if not work_code and not name:
                    continue
                price_uc = clean_float(r[3]) if len(r) > 3 else 0.0
                price_cgd = clean_float(r[4]) if len(r) > 4 else 0.0
                unit = clean_str(r[5]) if len(r) > 5 else ""
                adp_type = clean_code(r[9]) if len(r) > 9 else ""
                adp_code = clean_code(r[10]) if len(r) > 10 else ""
                std_code = adp_code or work_code
                if not std_code:
                    continue
                k = (std_code, name)
                if k not in adp_seen:
                    adp_seen.add(k)
                    adp_list.append([std_code, name, inc_code, sname, price_uc, price_cgd, adp_type, unit])
                    adp_inc_map.setdefault(std_code, inc_code)

        pcu_list = []
        if "รพ.สต ที่ใช้บ่อย" in wb.sheetnames:
            it = wb["รพ.สต ที่ใช้บ่อย"].iter_rows(values_only=True)
            next(it, None)
            for r in it:
                if not r or len(r) < 7:
                    continue
                icd9 = clean_code(r[2])
                name_th = clean_str(r[4])
                name_en = clean_str(r[5])
                std_code = clean_code(r[6])
                cgd_name = clean_str(r[7]) if len(r) > 7 else ""
                price_cgd = clean_float(r[8]) if len(r) > 8 else 0.0
                unit = clean_str(r[10]) if len(r) > 10 else ""
                exp_type = clean_str(r[11]) if len(r) > 11 else ""
                if not std_code:
                    continue
                inc_code = adp_inc_map.get(std_code) or pcu_exp_inc.get(exp_type, "12")
                pcu_list.append([std_code, name_th or cgd_name or name_en, name_en, cgd_name, icd9, inc_code, price_cgd, unit, exp_type])

        mod_list = []
        if "รวมยาแผนปัจจุบัน" in wb.sheetnames:
            it = wb["รวมยาแผนปัจจุบัน"].iter_rows(values_only=True)
            next(it, None)
            for r in it:
                if not r or len(r) < 2:
                    continue
                code = clean_code(r[0])
                fsn = clean_str(r[1])
                mfg = clean_str(r[2]) if len(r) > 2 else ""
                inv = clean_code(r[7]) if len(r) > 7 else "0"
                if code and fsn and inv != "1":
                    mod_list.append([code, fsn, mfg])

        herb_list = []
        if "รวมยาสมุนไพร" in wb.sheetnames:
            it = wb["รวมยาสมุนไพร"].iter_rows(values_only=True)
            next(it, None)
            for r in it:
                if not r or len(r) < 10:
                    continue
                code = clean_code(r[0])
                ing = clean_str(r[1])
                strength = clean_str(r[2])
                form = clean_str(r[3])
                trade = clean_str(r[7])
                fsn = clean_str(r[9])
                status = clean_code(r[10]) if len(r) > 10 else "0"
                nhso_grp = clean_str(r[14]) if len(r) > 14 else ""
                if code and (fsn or ing) and status != "1":
                    herb_list.append([code, ing, strength, form, trade, fsn, nhso_grp])
        wb.close()
        cat = {
            "version": "xlsx-import",
            "counts": {"pcu_freq": len(pcu_list), "adp": len(adp_list), "tmt_modern": len(mod_list), "ttmt_herbal": len(herb_list)},
            "pcu_freq": pcu_list, "adp": adp_list, "tmt_modern": mod_list, "ttmt_herbal": herb_list
        }
        try:
            with gzip.open(USER_CATALOG_CACHE, "wt", encoding="utf-8", compresslevel=6) as f:
                json.dump(cat, f, ensure_ascii=False, separators=(",", ":"))
        except Exception:
            pass
        return cat

    def ensure_loaded(self) -> bool:
        if self.loaded:
            return True
        with self._lock:
            if self.loaded:
                return True
            path, kind = self._find_catalog_file()
            if not path:
                return False
            try:
                if kind == "json":
                    if path.endswith(".gz"):
                        with gzip.open(path, "rt", encoding="utf-8") as f:
                            cat = json.load(f)
                    else:
                        with open(path, "r", encoding="utf-8") as f:
                            cat = json.load(f)
                else:
                    cat = self._build_from_xlsx(path)
                self._index_catalog(cat)
                self.source_path = os.path.basename(path)
                self.loaded = True
                return True
            except Exception:
                return False

    def _index_catalog(self, cat: dict):
        self.by_code = {}
        self.pcu_by_icd9 = defaultdict(list)
        self.service_items, self.herbal_items, self.modern_items = [], [], []
        self.tok_service = defaultdict(list)
        self.tok_herbal = defaultdict(list)
        self.tok_modern = defaultdict(list)

        for row in cat.get("pcu_freq", []):
            code, name_th, name_en, cgd_name, icd9, income, price_cgd, unit, exp_type = row
            rec = {
                "code": code, "name": name_th, "name_alt": f"{name_en} {cgd_name}".strip(),
                "income": income, "kind": "ADP", "sheet": "รพ.สต ที่ใช้บ่อย",
                "price": price_cgd, "unit": unit, "icd9": icd9, "prio": 2
            }
            idx = len(self.service_items)
            self.service_items.append(rec)
            self.by_code.setdefault(code, rec)
            if icd9:
                self.pcu_by_icd9[icd9].append(rec)
            for t in self._tokens(f"{name_th} {name_en} {cgd_name} {code}"):
                self.tok_service[t].append(idx)

        for row in cat.get("adp", []):
            code, name, income, sheet, price_uc, price_cgd, adp_type, unit = row
            rec = {
                "code": code, "name": name, "name_alt": "",
                "income": income, "kind": "ADP", "sheet": f"หมวด {sheet}",
                "price": price_uc or price_cgd, "unit": unit, "adp_type": adp_type, "prio": 1
            }
            idx = len(self.service_items)
            self.service_items.append(rec)
            self.by_code.setdefault(code, rec)
            for t in self._tokens(f"{name} {code}"):
                self.tok_service[t].append(idx)

        for row in cat.get("ttmt_herbal", []):
            code, ing, strength, form, trade, fsn, nhso_grp = row
            rec = {
                "code": code, "name": fsn or f"{ing} {strength} {form}".strip(),
                "ing": ing, "strength": strength, "form": form, "trade": trade,
                "income": "03", "kind": "TTMT", "sheet": "ยาสมุนไพร",
                "price": 0.0, "unit": form, "nhso_grp": nhso_grp
            }
            idx = len(self.herbal_items)
            self.herbal_items.append(rec)
            self.by_code.setdefault(code, rec)
            for t in self._tokens(f"{ing} {trade} {strength} {form} {code}"):
                self.tok_herbal[t].append(idx)

        stop_mod = {"tpu", "tablet", "capsule", "solution", "bottle", "film", "coated", "oral", "ml", "mg"}
        for row in cat.get("tmt_modern", []):
            code, fsn, mfg = row
            parens = re.findall(r"\(([^()]+)\)", fsn)
            generic_part = " ".join(p for p in parens if p.upper() != "TPU" and not re.match(r"^[MF]\s*\d+", p))
            rec = {
                "code": code, "name": fsn, "generic": generic_part, "mfg": mfg,
                "income": "03", "kind": "TMT", "sheet": "ยาแผนปัจจุบัน",
                "price": 0.0, "unit": ""
            }
            idx = len(self.modern_items)
            self.modern_items.append(rec)
            self.by_code.setdefault(code, rec)
            for t in self._tokens(f"{generic_part} {fsn[:80]}"):
                if t not in stop_mod:
                    self.tok_modern[t].append(idx)

        self.counts = {
            "pcu_freq": len(cat.get("pcu_freq", [])),
            "adp": len(cat.get("adp", [])),
            "tmt_modern": len(cat.get("tmt_modern", [])),
            "ttmt_herbal": len(cat.get("ttmt_herbal", [])),
        }

    def _score_pool(self, q_name: str, pool: list, tok_idx: dict, top_k: int = 5):
        q_norm = self._norm(q_name)
        q_toks = self._tokens(q_name)
        if not q_toks:
            return []
        nums = {t for t in q_toks if t.isdigit()}
        cand_hits = defaultdict(int)
        for t in q_toks:
            postings = tok_idx.get(t)
            if postings and len(postings) <= 4500:
                w = 3 if (not t.isdigit() and len(t) >= 4) else 1
                for idx in postings:
                    cand_hits[idx] += w
        if not cand_hits and len(pool) <= 10000:
            q_thai = re.findall(r"[\u0e00-\u0e7f]{3,}", q_norm)
            if q_thai:
                for idx, rec in enumerate(pool):
                    rn = self._norm(rec["name"] + " " + rec.get("name_alt", ""))
                    h = sum(3 for kw in q_thai if kw in rn)
                    if h > 0:
                        cand_hits[idx] = h
        if not cand_hits:
            return []

        top_cands = sorted(cand_hits.items(), key=lambda x: x[1], reverse=True)[:80]
        scored = []
        for idx, hit in top_cands:
            rec = pool[idx]
            r_text = rec["name"] + " " + rec.get("name_alt", "")
            r_norm = self._norm(r_text)
            r_toks = self._tokens(r_text)
            inter = q_toks & r_toks
            score = hit * 10
            if q_norm and q_norm == self._norm(rec["name"]):
                score += 200
            elif q_norm and q_norm in r_norm:
                score += 80
            if nums:
                r_nums = {t for t in r_toks if t.isdigit()}
                score += len(nums & r_nums) * 35 - len(nums - r_nums) * 15
            score += int((len(inter) / max(1, len(q_toks | r_toks))) * 60)
            score += rec.get("prio", 0) * 12
            scored.append((score, rec))
        scored.sort(key=lambda x: x[0], reverse=True)
        seen, out = set(), []
        for sc, rec in scored:
            if rec["code"] in seen:
                continue
            seen.add(rec["code"])
            out.append((sc, rec))
            if len(out) >= top_k:
                break
        return out

    def match_item(self, item: dict, user_map: dict) -> dict:
        dcode = (item.get("drugcode") or "").strip()
        dname = (item.get("drugname") or "").strip()
        dtype = (item.get("drugtype") or "").strip()
        tmt = (item.get("tmtcode") or "").strip()
        adp = (item.get("adpcode") or "").strip()
        icd9 = (item.get("icd9") or "").strip()

        if dcode and dcode in user_map:
            saved = user_map[dcode]
            return {
                "confidence": "saved",
                "score": 1000,
                "match": saved,
                "suggestions": [saved]
            }

        if not self.ensure_loaded():
            return {"confidence": "unmatched", "score": 0, "match": None, "suggestions": []}

        for cand_code in (tmt, adp, dcode):
            if cand_code and cand_code in self.by_code:
                rec = self.by_code[cand_code]
                return {"confidence": "exact", "score": 999, "match": rec, "suggestions": [rec]}

        if icd9 and icd9 in self.pcu_by_icd9:
            recs = self.pcu_by_icd9[icd9]
            return {"confidence": "high", "score": 180, "match": recs[0], "suggestions": recs[:5]}

        herbal_kws = ("ฟ้าทะลายโจร", "ขมิ้นชัน", "ไพล", "เถาวัลย์เปรียง", "กระชาย", "ยาหอม", "หญ้าหนวดแมว", "เพชรสังฆาต", "มะขามแขก", "ขิง", "ประสะ", "ธรณีสันฑะฆาต", "สหัศธารา", "ยาเขียว", "สมุนไพร")
        svc_kws = ("ตรวจ", "ล้าง", "ทำแผล", "ค่าบริการ", "นวด", "ประคบ", "ฉีดยา", "x-ray", "ekg", "dtx", "hct", "cbc", "พอก", "อบสมุนไพร", "ทับหม้อเกลือ", "ถอนฟัน", "อุดฟัน", "ขูดหินปูน", "คัดกรอง", "ฝากครรภ์")
        is_herbal = (dtype == "10") or any(k in dname for k in herbal_kws)
        is_drug = (dtype == "01") or (bool(re.search(r"\b(mg|mcg|tab|cap|syr|inj|cream|oint|drop|sol)\b", dname, re.I)) and not any(k in dname.lower() for k in svc_kws))

        candidates = []
        if is_herbal:
            candidates = self._score_pool(dname, self.herbal_items, self.tok_herbal, 5)
            if not candidates:
                candidates = self._score_pool(dname, self.service_items, self.tok_service, 5)
        elif is_drug:
            candidates = self._score_pool(dname, self.modern_items, self.tok_modern, 5)
            if not candidates:
                candidates = self._score_pool(dname, self.service_items, self.tok_service, 5)
        else:
            candidates = self._score_pool(dname, self.service_items, self.tok_service, 5)
            if not candidates or candidates[0][0] < 35:
                candidates = candidates + self._score_pool(dname, self.modern_items, self.tok_modern, 3) + self._score_pool(dname, self.herbal_items, self.tok_herbal, 3)
                candidates.sort(key=lambda x: x[0], reverse=True)

        if not candidates:
            return {"confidence": "unmatched", "score": 0, "match": None, "suggestions": []}

        best_sc, best_rec = candidates[0]
        conf = "high" if best_sc >= 75 else ("medium" if best_sc >= 35 else "low")
        return {
            "confidence": conf,
            "score": best_sc,
            "match": best_rec if best_sc >= 35 else None,
            "suggestions": [r for _, r in candidates[:5]]
        }

    def search(self, query: str, scope: str = "all", limit: int = 40) -> list:
        if not self.ensure_loaded():
            return []
        q = (query or "").strip()
        q_low = q.lower()
        results, seen = [], set()

        def add_rec(rec):
            if rec["code"] not in seen:
                seen.add(rec["code"])
                results.append(rec)

        if q and q in self.by_code:
            add_rec(self.by_code[q])

        if scope in ("all", "pcu"):
            for rec in self.service_items:
                if rec.get("sheet") != "รพ.สต ที่ใช้บ่อย":
                    continue
                if not q or q_low in rec["code"].lower() or q_low in rec["name"].lower() or q_low in rec.get("name_alt", "").lower():
                    add_rec(rec)
                    if len(results) >= limit:
                        return results

        if scope in ("all", "adp", "cat07", "cat12", "cat15", "cat18"):
            cat_filter = {"cat07": "07", "cat12": "12", "cat15": "15", "cat18": "18"}.get(scope)
            if q and not cat_filter:
                for _, rec in self._score_pool(q, self.service_items, self.tok_service, limit):
                    add_rec(rec)
            for rec in self.service_items:
                if cat_filter and rec.get("income") != cat_filter:
                    continue
                if not q or q_low in rec["code"].lower() or q_low in rec["name"].lower():
                    add_rec(rec)
                    if len(results) >= limit:
                        return results

        if scope in ("all", "ttmt"):
            if q:
                for _, rec in self._score_pool(q, self.herbal_items, self.tok_herbal, limit):
                    add_rec(rec)
            else:
                for rec in self.herbal_items[:limit]:
                    add_rec(rec)
            if len(results) >= limit:
                return results[:limit]

        if scope in ("all", "tmt"):
            if q:
                for _, rec in self._score_pool(q, self.modern_items, self.tok_modern, limit):
                    add_rec(rec)
                if len(results) < limit:
                    for rec in self.modern_items:
                        if q_low in rec["code"].lower() or q_low in rec["name"].lower():
                            add_rec(rec)
                            if len(results) >= limit:
                                break
            else:
                for rec in self.modern_items[:limit]:
                    add_rec(rec)

        return results[:limit]


nhso_catalog = NHSOCatalogEngine()



# ================= UI Template (Clean Modern iOS-Inspired Commercial UI) =================
HTML_TEMPLATE = r"""
<!DOCTYPE html>
<html lang="th">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>JHCIS → EHP Cloud Pro (13 แฟ้ม FDH อัตโนมัติ)</title>
  <script src="https://cdn.tailwindcss.com"></script>
  <style>
    body {
      font-family: -apple-system, BlinkMacSystemFont, "SF Pro Display", "Segoe UI", Roboto, "Sarabun", sans-serif;
      background: #f5f5f7;
      color: #1d1d1f;
    }
    pre, textarea, code { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; }
    .ios-card {
      background: #ffffff;
      border-radius: 18px;
      box-shadow: 0 2px 14px rgba(15, 23, 42, 0.05);
      border: 1px solid rgba(15, 23, 42, 0.06);
    }
    .ios-input {
      border-radius: 11px;
      border: 1px solid #d2d2d7;
      background: #fbfbfd;
      transition: all 0.15s ease;
    }
    .ios-input:focus {
      outline: none;
      border-color: #0071e3;
      background: #ffffff;
      box-shadow: 0 0 0 3px rgba(0, 113, 227, 0.14);
    }
  </style>
</head>
<body class="min-h-screen p-3 md:p-5">

  <!-- License Lock Overlay -->
  <div id="lockModal" class="fixed inset-0 z-50 bg-slate-900/75 backdrop-blur-md flex items-center justify-center p-4 overflow-y-auto">
    <div class="bg-white max-w-lg w-full rounded-3xl shadow-2xl border border-slate-200 p-6 space-y-4 my-auto">
      <div class="flex items-center justify-between">
        <div>
          <span class="px-2.5 py-0.5 text-[11px] font-semibold rounded-full bg-amber-100 text-amber-800">License Activation</span>
          <h2 class="text-lg font-bold text-slate-900 mt-1">ยืนยันสิทธิ์การใช้งาน JHCIS → EHP Pro</h2>
        </div>
        <button onclick="shutdownApp()" class="text-xs text-rose-600 hover:underline font-medium">ปิดโปรแกรม</button>
      </div>

      <p class="text-xs text-slate-500 leading-relaxed">รหัสสิทธิ์ผูกกับ <b>รหัสเครื่อง (Machine ID)</b> และ <b>รหัสหน่วยบริการ (hcode)</b> ของหน่วยบริการนี้</p>

      <div class="bg-slate-50 border border-slate-200 rounded-2xl p-3.5 space-y-2.5 text-xs">
        <div class="flex items-center justify-between gap-2">
          <span class="text-slate-500">Machine ID:</span>
          <div class="flex items-center gap-1.5">
            <code id="lic_mid" class="font-bold text-slate-800">{{ machine_id }}</code>
            <button onclick="copyMid()" class="px-2.5 py-1 bg-slate-200 hover:bg-slate-300 rounded-lg text-[11px] font-medium">คัดลอก</button>
          </div>
        </div>
        <div class="flex items-center justify-between gap-2">
          <label for="lic_hcode" class="text-slate-500">รหัสหน่วยบริการ (hcode):</label>
          <input id="lic_hcode" type="text" placeholder="เช่น 12345" class="w-36 px-2.5 py-1.5 ios-input font-mono text-right" />
        </div>
        <div class="flex items-center justify-between gap-2">
          <label for="lic_hosp_name" class="text-slate-500">ชื่อหน่วยบริการ:</label>
          <input id="lic_hosp_name" type="text" placeholder="เช่น รพ.สต. ..." class="w-56 px-2.5 py-1.5 ios-input" />
        </div>
      </div>

      <div class="bg-emerald-50/80 border border-emerald-200 rounded-2xl p-3.5 flex flex-col sm:flex-row items-center gap-3">
        {% if line_qr_src %}<img src="{{ line_qr_src }}" alt="QR LINE ขอสิทธิ์และชำระเงิน" class="w-28 h-28 object-contain bg-white p-1.5 rounded-xl border shrink-0" />{% endif %}
        <div class="space-y-1.5 text-xs text-center sm:text-left flex-1">
          <div class="font-semibold text-emerald-900">ติดต่อขอรหัสสิทธิ์ &amp; ชำระเงินทาง LINE</div>
          <p class="text-slate-600 leading-relaxed">คัดลอกข้อมูลเครื่องแล้วส่งให้ผู้ดูแลระบบเพื่อเปิดใช้งานหรือรับ Offline Key</p>
          <button onclick="copyContactInfo()" class="px-3.5 py-1.5 bg-emerald-600 hover:bg-emerald-700 text-white font-medium rounded-xl">
            คัดลอกข้อมูลส่ง LINE
          </button>
        </div>
      </div>

      <div class="space-y-2">
        <label class="block text-xs font-medium text-slate-700">Offline License Key</label>
        <input id="lic_key_input" type="text" placeholder="EHP-XXXXX-PERM-XXXXXXXXXXXX" class="w-full px-3 py-2 text-xs font-mono ios-input uppercase" />
        <button onclick="activateOffline()" class="w-full py-2.5 bg-slate-900 hover:bg-slate-800 text-white text-xs font-semibold rounded-xl">
          ยืนยัน License Key
        </button>
      </div>

      <div id="onlineSection" class="pt-2 border-t space-y-2">
        <div class="text-xs font-medium text-slate-700">ระบบอนุมัติออนไลน์ผ่านคลาวด์</div>
        <div class="grid grid-cols-2 gap-2">
          <button onclick="requestApproval()" class="py-2 bg-blue-600 hover:bg-blue-700 text-white text-xs font-semibold rounded-xl">
            ส่งคำขออนุมัติเครื่องนี้
          </button>
          <button onclick="refreshLicenseCheck(true)" class="py-2 bg-slate-200 hover:bg-slate-300 text-slate-800 text-xs font-semibold rounded-xl">
            ตรวจสอบสถานะอนุมัติ
          </button>
        </div>
      </div>

      <p id="licMsg" class="text-xs text-center text-rose-600 font-medium"></p>
    </div>
  </div>

  <!-- Update Available Pop-up Modal -->
  <div id="updateModal" class="fixed inset-0 z-50 bg-slate-900/65 backdrop-blur-sm hidden items-center justify-center p-4 overflow-y-auto">
    <div class="bg-white max-w-lg w-full rounded-3xl shadow-2xl border border-slate-200 p-6 space-y-4 my-auto">
      <div class="flex items-start justify-between gap-3">
        <div class="space-y-1">
          <div class="flex flex-wrap items-center gap-2">
            <span id="updBadgeType" class="px-2.5 py-0.5 text-[11px] font-semibold rounded-full bg-blue-100 text-blue-700">มีเวอร์ชันใหม่พร้อมอัปเดต</span>
            <span id="updReleaseDate" class="text-[11px] text-slate-400 font-mono"></span>
          </div>
          <h3 id="updTitle" class="text-lg font-bold text-slate-900">พบการอัปเดตใหม่ของโปรแกรม</h3>
        </div>
        <button id="btnCloseUpdateModal" onclick="closeUpdateModal()" class="px-2.5 py-1 bg-slate-100 hover:bg-slate-200 rounded-xl text-xs font-semibold text-slate-600">ปิด</button>
      </div>

      <div class="flex items-center justify-center gap-3 bg-slate-50 border border-slate-200 rounded-2xl py-2.5 px-4 text-xs">
        <div class="text-center">
          <div class="text-[10px] text-slate-400">เวอร์ชันปัจจุบัน</div>
          <div id="updCurVer" class="font-mono font-bold text-slate-600 text-sm">v{{ app_version }}</div>
        </div>
        <div class="text-blue-500 font-bold text-base">→</div>
        <div class="text-center">
          <div class="text-[10px] text-blue-600 font-medium">เวอร์ชันใหม่</div>
          <div id="updNewVer" class="font-mono font-bold text-blue-700 text-sm">v-</div>
        </div>
      </div>

      <div class="space-y-1.5">
        <div class="text-xs font-semibold text-slate-700">รายละเอียดการอัปเดต (What's New):</div>
        <ul id="updChangelogList" class="bg-slate-50 border border-slate-200 rounded-2xl p-3.5 space-y-1.5 text-xs text-slate-700 max-h-48 overflow-auto list-disc pl-6"></ul>
      </div>

      <!-- Progress Box (shown during auto-update) -->
      <div id="updProgressWrap" class="hidden bg-blue-50/70 border border-blue-200 rounded-2xl p-3.5 space-y-2 text-xs">
        <div class="flex items-center justify-between">
          <span id="updProgressMsg" class="font-semibold text-blue-900">กำลังเตรียมดาวน์โหลด...</span>
          <span id="updProgressPct" class="font-mono font-bold text-blue-700">0%</span>
        </div>
        <div class="w-full bg-blue-100 rounded-full h-2.5 overflow-hidden">
          <div id="updProgressBar" class="bg-blue-600 h-2.5 rounded-full transition-all duration-300" style="width: 0%"></div>
        </div>
      </div>

      <p id="updErrorMsg" class="hidden text-xs text-rose-600 font-medium text-center"></p>

      <div class="flex flex-wrap items-center justify-between gap-2 pt-1">
        <a id="updGithubLink" href="#" target="_blank" rel="noopener" class="hidden text-[11px] text-slate-500 hover:text-blue-600 hover:underline">ดูบน GitHub Releases ↗</a>
        <div class="flex flex-wrap items-center justify-end gap-2 ml-auto">
        <button id="btnSkipUpdate" onclick="skipCurrentUpdate()" class="px-3 py-2 text-xs font-medium text-slate-500 hover:bg-slate-100 rounded-xl">ข้ามเวอร์ชันนี้</button>
        <button id="btnLaterUpdate" onclick="closeUpdateModal()" class="px-3.5 py-2 bg-slate-100 hover:bg-slate-200 text-slate-700 text-xs font-semibold rounded-xl">ไว้ทีหลัง</button>
        <a id="btnManualDownload" href="#" target="_blank" rel="noopener" class="hidden px-3.5 py-2 bg-slate-800 hover:bg-slate-900 text-white text-xs font-semibold rounded-xl">ดาวน์โหลดเอง</a>
        <button id="btnStartAutoUpdate" onclick="startAutoUpdateNow()" class="px-4 py-2 bg-gradient-to-r from-blue-600 to-indigo-600 hover:from-blue-700 hover:to-indigo-700 text-white text-xs font-bold rounded-xl shadow-sm">
          อัปเดตอัตโนมัติทันที
        </button>
        </div>
      </div>
    </div>
  </div>

  <!-- Post-Update "What's New" Pop-up Modal (Shown right after restart into new version) -->
  <div id="postUpdateModal" class="fixed inset-0 z-50 bg-slate-900/60 backdrop-blur-sm hidden items-center justify-center p-4 overflow-y-auto">
    <div class="bg-white max-w-md w-full rounded-3xl shadow-2xl border border-emerald-200 p-6 space-y-4 my-auto">
      <div class="flex items-center gap-3">
        <div class="w-10 h-10 rounded-2xl bg-emerald-100 text-emerald-700 flex items-center justify-center font-bold text-lg">✓</div>
        <div>
          <span class="px-2 py-0.5 text-[10px] font-semibold rounded-full bg-emerald-100 text-emerald-800">อัปเดตสำเร็จแล้ว</span>
          <h3 id="postUpdTitle" class="text-base font-bold text-slate-900 mt-0.5">ยินดีต้อนรับสู่เวอร์ชันใหม่</h3>
        </div>
      </div>
      <div class="space-y-1.5">
        <div class="text-xs font-semibold text-slate-700">สิ่งที่ปรับปรุงในเวอร์ชันนี้:</div>
        <ul id="postUpdList" class="bg-emerald-50/60 border border-emerald-200 rounded-2xl p-3.5 space-y-1.5 text-xs text-slate-700 max-h-52 overflow-auto list-disc pl-6"></ul>
      </div>
      <button onclick="closePostUpdateModal()" class="w-full py-2.5 bg-emerald-600 hover:bg-emerald-700 text-white text-xs font-bold rounded-xl">
        รับทราบ เริ่มใช้งาน
      </button>
    </div>
  </div>

  <!-- Main App -->
  <div id="mainApp" class="max-w-[1480px] mx-auto space-y-4">
    {% if is_test_sandbox %}
    <div class="bg-amber-50 border border-amber-300 text-amber-900 rounded-2xl px-4 py-2.5 flex flex-wrap items-center justify-between gap-2 text-xs shadow-sm">
      <div class="font-semibold">
        โหมดทดสอบ (Sandbox) — ใช้แคชสิทธิ์แยกต่างหาก ไม่กระทบสิทธิ์ตลอดชีพและเซิร์ฟเวอร์จริง | Server: <code class="font-mono bg-amber-100 px-1.5 py-0.5 rounded">{{ license_server_url }}</code>
      </div>
      <div class="flex items-center gap-2">
        <a href="{{ license_server_url }}/admin" target="_blank" rel="noopener" class="px-3 py-1 bg-amber-600 hover:bg-amber-700 text-white font-semibold rounded-xl">เปิดหน้า Admin ทดสอบ ↗</a>
        <button onclick="refreshLicenseCheck(true)" class="px-3 py-1 bg-white hover:bg-amber-100 border border-amber-300 text-amber-900 font-semibold rounded-xl">รีเฟรชสิทธิ์ทันที</button>
      </div>
    </div>
    {% endif %}

    <!-- Top Header -->
    <div class="ios-card p-4 flex flex-wrap items-center justify-between gap-3">
      <div class="flex items-center gap-3">
        <div class="w-10 h-10 rounded-2xl bg-gradient-to-br from-blue-600 to-indigo-600 text-white flex items-center justify-center font-bold text-sm shadow-sm">
          13F
        </div>
        <div>
          <div class="flex flex-wrap items-center gap-2">
            <h1 class="text-lg font-bold tracking-tight text-slate-900">JHCIS → EHP Cloud Pro</h1>
            <span class="px-2 py-0.5 text-[11px] font-mono font-semibold rounded-full bg-slate-100 text-slate-700 border border-slate-200">v{{ app_version }}</span>
            <span class="px-2.5 py-0.5 text-[11px] font-semibold rounded-full bg-blue-100 text-blue-700">1-Click Auto Sync</span>
            <span class="px-2.5 py-0.5 text-[11px] font-semibold rounded-full bg-emerald-100 text-emerald-700">รองรับ 13 แฟ้ม FDH</span>
          </div>
          <p class="text-xs text-slate-500">ดึงข้อมูลจาก JHCIS และส่งเข้า EHP Cloud อัตโนมัติครบตามมาตรฐาน สปสช. โดยไม่ต้องก๊อป SQL เอง</p>
        </div>
      </div>

      <div class="flex flex-wrap items-center gap-2">
        <span id="licBadge" class="px-2.5 py-1 rounded-full text-xs font-medium bg-emerald-100 text-emerald-800">สิทธิ์พร้อมใช้งาน</span>
        <span id="connBadge" class="px-2.5 py-1 rounded-full text-xs font-medium bg-slate-200 text-slate-600">JHCIS: ยังไม่เชื่อมต่อ</span>
        <span id="ehpBadge" class="px-2.5 py-1 rounded-full text-xs font-medium bg-amber-100 text-amber-800">EHP Chrome: ยังไม่เปิด</span>
        <button onclick="checkAppUpdate(true)" id="btnCheckUpdate" class="relative px-3 py-1.5 text-xs font-medium text-indigo-700 hover:bg-indigo-50 border border-indigo-200 rounded-xl flex items-center gap-1.5">
          <span>เช็กอัปเดต</span>
          <span id="updateDotBadge" class="hidden w-2 h-2 rounded-full bg-rose-500 animate-ping"></span>
        </button>
        <button onclick="openLockModal('จัดการสิทธิ์การใช้งาน')" class="px-3 py-1.5 text-xs font-medium text-amber-700 hover:bg-amber-50 border border-amber-300 rounded-xl">รหัสสิทธิ์</button>
        <button onclick="resetSettings()" class="px-3 py-1.5 text-xs font-medium text-slate-600 hover:bg-slate-100 border rounded-xl">รีเซ็ตค่า</button>
        <button onclick="shutdownApp()" class="px-3.5 py-1.5 text-xs font-semibold text-white bg-rose-600 hover:bg-rose-700 rounded-xl">ปิดโปรแกรม</button>
      </div>
    </div>

    <!-- Step 1: JHCIS Database -->
    <div class="ios-card p-4">
      <div class="flex flex-wrap items-center justify-between gap-2 mb-3">
        <h2 class="font-semibold text-sm text-slate-800">1. เชื่อมต่อฐานข้อมูล JHCIS (จำค่าให้อัตโนมัติ)</h2>
        <button onclick="testConnection()" class="px-3.5 py-1.5 bg-slate-900 hover:bg-slate-800 text-white text-xs font-medium rounded-xl">
          ทดสอบเชื่อมต่อ JHCIS
        </button>
      </div>
      <div class="grid grid-cols-2 md:grid-cols-5 gap-3">
        <div>
          <label class="block text-xs text-slate-500 mb-1">Host / IP</label>
          <input id="db_host" type="text" value="127.0.0.1" oninput="saveSettings()" onchange="saveSettings(true)" class="w-full px-3 py-1.5 text-sm ios-input" />
        </div>
        <div>
          <label class="block text-xs text-slate-500 mb-1">Port</label>
          <input id="db_port" type="number" value="3333" oninput="saveSettings()" onchange="saveSettings(true)" class="w-full px-3 py-1.5 text-sm ios-input" />
        </div>
        <div>
          <label class="block text-xs text-slate-500 mb-1">Database</label>
          <input id="db_name" type="text" value="jhcisdb" oninput="saveSettings()" onchange="saveSettings(true)" class="w-full px-3 py-1.5 text-sm ios-input" />
        </div>
        <div>
          <label class="block text-xs text-slate-500 mb-1">User</label>
          <input id="db_user" type="text" value="root" oninput="saveSettings()" onchange="saveSettings(true)" class="w-full px-3 py-1.5 text-sm ios-input" />
        </div>
        <div>
          <label class="block text-xs text-slate-500 mb-1">Password</label>
          <input id="db_pass" type="password" value="123456" oninput="saveSettings()" onchange="saveSettings(true)" class="w-full px-3 py-1.5 text-sm ios-input" />
        </div>
      </div>
      <p id="connMsg" class="text-xs mt-2 hidden"></p>
    </div>

    <!-- Step 2: Fetch Visits -->
    <div class="ios-card p-4">
      <div class="flex flex-wrap items-end justify-between gap-3 mb-3">
        <div class="flex flex-wrap items-end gap-2">
          <div>
            <label class="block text-xs text-slate-500 mb-1">ตั้งแต่วันที่ (JHCIS)</label>
            <input id="start_date" type="date" value="{{ today }}" class="px-3 py-1.5 text-sm ios-input" />
          </div>
          <div>
            <label class="block text-xs text-slate-500 mb-1">ถึงวันที่ (JHCIS)</label>
            <input id="end_date" type="date" value="{{ today }}" class="px-3 py-1.5 text-sm ios-input" />
          </div>
          <div class="flex flex-wrap gap-1.5">
            <button onclick="setQuickRange(0, 0)" class="px-2.5 py-1.5 bg-slate-100 hover:bg-slate-200 text-slate-700 text-xs font-medium rounded-xl">วันนี้</button>
            <button onclick="setQuickRange(-1, -1)" class="px-2.5 py-1.5 bg-slate-100 hover:bg-slate-200 text-slate-700 text-xs font-medium rounded-xl">เมื่อวาน</button>
            <button onclick="setQuickRange(-6, 0)" class="px-2.5 py-1.5 bg-slate-100 hover:bg-slate-200 text-slate-700 text-xs font-medium rounded-xl">7 วันล่าสุด</button>
            <button onclick="setThisMonth()" class="px-2.5 py-1.5 bg-slate-100 hover:bg-slate-200 text-slate-700 text-xs font-medium rounded-xl">เดือนนี้</button>
          </div>
          <button onclick="fetchVisits()" id="btnFetch" class="px-4 py-2 bg-blue-600 hover:bg-blue-700 text-white text-xs font-semibold rounded-xl shadow-sm">
            ดึงข้อมูลผู้มารับบริการ
          </button>
          <button onclick="skipExistingInEhp()" id="btnDeltaSync" class="px-3.5 py-2 bg-emerald-600 hover:bg-emerald-700 text-white text-xs font-semibold rounded-xl shadow-sm" title="เช็กใน EHP อัตโนมัติแล้วติ๊กออกเฉพาะเคสที่นำเข้าไว้แล้ว (ช่วยให้นำเข้าย้อนหลังหลายวันเร็วขึ้นมาก)">
            ข้ามเคสที่มีใน EHP แล้ว (Delta)
          </button>
        </div>

        <div class="flex flex-wrap items-center gap-3 text-xs text-slate-600 bg-slate-50 px-3 py-2 rounded-xl border border-slate-200">
          <label class="flex items-center gap-1.5 cursor-pointer font-medium">
            <input id="checkAll" type="checkbox" checked onchange="toggleAll(this.checked)" class="rounded" />
            เลือกทั้งหมด
          </label>
          <label class="flex items-center gap-1.5 cursor-pointer text-emerald-700 font-medium">
            <input id="filterOnlyEP" type="checkbox" onchange="applyFiltersAndRender()" class="rounded" />
            เฉพาะมีเลข EP
          </label>
          <label class="flex items-center gap-1.5 cursor-pointer text-indigo-700 font-medium">
            <input id="filterReadyOnly" type="checkbox" onchange="applyFiltersAndRender()" class="rounded" />
            เฉพาะพร้อมส่ง (EP+Dx)
          </label>
          <label class="flex items-center gap-1.5 cursor-pointer">
            <input id="allowMultiVisit" type="checkbox" onchange="applyFiltersAndRender()" class="rounded" />
            หลาย Visit/คน/วัน
          </label>
          <span id="summaryCount" class="font-semibold text-blue-700">แสดง 0 | เลือก 0 (พร้อมส่ง 0)</span>
          <button onclick="exportPreFlightIssuesCSV()" class="px-2.5 py-1 bg-rose-50 hover:bg-rose-100 text-rose-700 border border-rose-200 rounded-lg font-medium">
            Export เคสขาดข้อมูล
          </button>
        </div>
      </div>

      <div class="overflow-auto border border-slate-200 rounded-2xl max-h-[280px]">
        <table class="w-full text-xs text-left whitespace-nowrap">
          <thead class="bg-slate-50 text-slate-600 sticky top-0 border-b">
            <tr>
              <th class="p-2.5 text-center">#</th>
              <th class="p-2.5">วันที่</th>
              <th class="p-2.5">เวลา</th>
              <th class="p-2.5">CID</th>
              <th class="p-2.5">ชื่อ-สกุล</th>
              <th class="p-2.5 text-emerald-700">Auth / EP</th>
              <th class="p-2.5">สิทธิ / เลขที่สิทธิ</th>
              <th class="p-2.5">อาการสำคัญ (CC)</th>
              <th class="p-2.5">BP</th>
              <th class="p-2.5">Primary Dx</th>
              <th class="p-2.5">โรครอง</th>
              <th class="p-2.5 text-right">ยา/บริการ</th>
              <th class="p-2.5 text-right">ค่าใช้จ่าย</th>
              <th class="p-2.5 text-indigo-700">ตรวจก่อนส่ง (13 แฟ้ม)</th>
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


    <!-- Step 2.5: NHSO Service Catalog Auto-Mapping Table -->
    <div id="catalogPanel" class="ios-card p-4 space-y-3">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div class="flex flex-wrap items-center gap-2">
          <h2 class="font-semibold text-sm text-slate-800">2.5 แมปรหัสมาตรฐาน สปสช. จริง (NHSO Service Catalog)</h2>
          <span id="catalogStatusBadge" class="px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-slate-100 text-slate-600">กำลังโหลดฐาน สปสช...</span>
          <span id="catalogMatchSummary" class="text-xs font-semibold text-indigo-700"></span>
        </div>
        <div class="flex flex-wrap items-center gap-1.5">
          <button onclick="openCatalogModal(null)" class="px-3 py-1 bg-slate-100 hover:bg-slate-200 text-slate-700 text-xs font-medium rounded-xl">
            ค้นหารหัส สปสช. (46,420 รายการ)
          </button>
          <button onclick="rematchAllItems()" class="px-3 py-1 bg-indigo-600 hover:bg-indigo-700 text-white text-xs font-semibold rounded-xl">
            แมปอัตโนมัติใหม่
          </button>
        </div>
      </div>

      <div id="catalogTableWrap" class="overflow-auto border border-slate-200 rounded-2xl max-h-[240px]">
        <table class="w-full text-xs text-left whitespace-nowrap">
          <thead class="bg-slate-50 text-slate-600 sticky top-0 border-b">
            <tr>
              <th class="p-2">รหัส JHCIS</th>
              <th class="p-2">ชื่อยา / บริการ (JHCIS)</th>
              <th class="p-2 text-center">ใช้ (ครั้ง)</th>
              <th class="p-2">รหัส 24 หลัก / เดิม</th>
              <th class="p-2 text-indigo-700">รหัสมาตรฐาน สปสช. (STDCODE)</th>
              <th class="p-2">ชื่อมาตรฐาน สปสช. (Service Catalog)</th>
              <th class="p-2 text-center">หมวด</th>
              <th class="p-2 text-center">สถานะ</th>
              <th class="p-2 text-center">จัดการ</th>
            </tr>
          </thead>
          <tbody id="catalogMapBody" class="divide-y divide-slate-100">
            <tr><td colspan="9" class="p-4 text-center text-slate-400">ดึงข้อมูลผู้มารับบริการด้านบน ระบบจะแมปยา/บริการจริงกับฐาน สปสช. ให้อัตโนมัติ</td></tr>
          </tbody>
        </table>
      </div>
    </div>

    <!-- Modal: Search Official NHSO Service Catalog -->
    <div id="catalogSearchModal" class="fixed inset-0 z-50 bg-slate-900/60 backdrop-blur-sm hidden items-center justify-center p-4">
      <div class="bg-white max-w-4xl w-full rounded-3xl shadow-2xl border border-slate-200 p-5 space-y-3 max-h-[88vh] flex flex-col">
        <div class="flex items-center justify-between gap-2">
          <div>
            <h3 class="font-bold text-base text-slate-900">ค้นหารหัสมาตรฐาน สปสช. (Service Catalog 16/13 แฟ้ม)</h3>
            <p id="catalogModalSub" class="text-xs text-slate-500">ค้นหาได้ทั้งรหัส ADP / TMT / TTMT หรือชื่อยา/บริการภาษาไทยและอังกฤษ</p>
          </div>
          <button onclick="closeCatalogModal()" class="px-3 py-1 bg-slate-100 hover:bg-slate-200 rounded-xl text-xs font-semibold">ปิด</button>
        </div>
        <div class="flex flex-wrap gap-2">
          <input id="catalogSearchInput" type="text" placeholder="พิมพ์ชื่อยา บริการ หรือรหัส เช่น ฟ้าทะลายโจร, paracetamol, DTX, นวด, 55020..." oninput="debouncedCatalogSearch()" class="flex-1 min-w-[220px] px-3 py-2 text-xs ios-input" />
          <select id="catalogSearchScope" onchange="runCatalogSearch()" class="px-3 py-2 text-xs ios-input">
            <option value="all">ทุกหมวดหมู่ (46,420)</option>
            <option value="pcu">รพ.สต. ที่ใช้บ่อย (191)</option>
            <option value="adp">บริการ/หัตถการ ADP ทุกหมวด (2,953)</option>
            <option value="cat07">หมวด 07 แล็บ/ชันสูตร</option>
            <option value="cat12">หมวด 12 บริการพยาบาล</option>
            <option value="cat15">หมวด 15 แพทย์แผนไทย</option>
            <option value="cat18">หมวด 18 ส่งเสริมป้องกัน PP</option>
            <option value="ttmt">ยาสมุนไพร TTMT (9,182)</option>
            <option value="tmt">ยาแผนปัจจุบัน TMT (34,094)</option>
          </select>
          <button onclick="runCatalogSearch()" class="px-4 py-2 bg-blue-600 hover:bg-blue-700 text-white text-xs font-semibold rounded-xl">ค้นหา</button>
        </div>
        <div class="overflow-auto border border-slate-200 rounded-2xl flex-1 min-h-[280px]">
          <table class="w-full text-xs text-left">
            <thead class="bg-slate-50 text-slate-600 sticky top-0 border-b">
              <tr>
                <th class="p-2">ประเภท</th>
                <th class="p-2">รหัส สปสช.</th>
                <th class="p-2">ชื่อรายการมาตรฐาน สปสช.</th>
                <th class="p-2 text-center">หมวด</th>
                <th class="p-2">แหล่งข้อมูล</th>
                <th class="p-2 text-right">ราคาอ้างอิง</th>
                <th class="p-2 text-center">เลือก</th>
              </tr>
            </thead>
            <tbody id="catalogSearchBody" class="divide-y divide-slate-100">
              <tr><td colspan="7" class="p-6 text-center text-slate-400">พิมพ์คำค้นหาด้านบนเพื่อค้นหารหัสมาตรฐาน สปสช.</td></tr>
            </tbody>
          </table>
        </div>
      </div>
    </div>

    <!-- Step 3 & 4: EHP Settings + 1-Click Auto Sync Center -->
    <div class="grid grid-cols-1 lg:grid-cols-12 gap-4">

      <!-- Left: EHP Cloud & 13-File FDH Parameters -->
      <div class="lg:col-span-5 ios-card p-4 space-y-3">
        <div class="flex items-center justify-between">
          <h2 class="font-semibold text-sm text-slate-800">3. เชื่อมต่อ EHP Cloud &amp; ตั้งค่า 13 แฟ้ม FDH</h2>
          <button onclick="scanEhpCatalog()" id="btnScanEhp" class="px-3 py-1 bg-indigo-600 hover:bg-indigo-700 text-white text-[11px] font-semibold rounded-xl">
            สแกนแพทย์ &amp; ค่าบริการจาก EHP
          </button>
        </div>

        <!-- EHP URL & CID Auth -->
        <div class="bg-blue-50/70 border border-blue-200 rounded-2xl p-3 space-y-2.5 text-xs">
          <div class="grid grid-cols-1 sm:grid-cols-12 gap-2 items-end">
            <div class="sm:col-span-7">
              <label class="block text-blue-900 font-medium mb-1">URL เข้าสู่ระบบ EHP / SSO</label>
              <input id="ehp_url" type="text" value="https://sso.moph.go.th/admin/home" oninput="saveSettings()" onchange="saveSettings(true)" class="w-full px-2.5 py-1.5 ios-input font-mono text-[11px]" />
            </div>
            <div class="sm:col-span-5">
              <button onclick="openEhpBrowser()" id="btnOpenEhp" class="w-full py-1.5 bg-blue-600 hover:bg-blue-700 text-white font-semibold rounded-xl">
                เปิดหน้าต่าง EHP (Chrome)
              </button>
            </div>
          </div>
          <div class="grid grid-cols-1 sm:grid-cols-12 gap-2 items-end">
            <div class="sm:col-span-8">
              <label class="block text-blue-900 font-medium mb-1">เลขบัตรประชาชนผู้ล็อกอิน EHP (สำหรับยืนยัน Execute อัตโนมัติ)</label>
              <input id="ehp_cid_pass" type="password" placeholder="กรอกเลขบัตรประชาชน 13 หลักของผู้ล็อกอิน EHP" oninput="saveSettings()" onchange="saveSettings(true)" class="w-full px-2.5 py-1.5 ios-input font-mono" />
            </div>
            <div class="sm:col-span-4">
              <button type="button" onclick="toggleCidVisibility()" id="btnToggleCid" class="w-full py-1.5 bg-white hover:bg-slate-100 text-slate-700 border border-slate-300 font-medium rounded-xl">
                แสดงรหัส
              </button>
            </div>
          </div>
          <p id="scanMsg" class="text-[11px] text-indigo-800 hidden"></p>
        </div>

        <!-- Doctor & Service Code (Dropdown + Direct Input) -->
        <div class="grid grid-cols-2 gap-2.5 text-xs">
          <div class="col-span-2">
            <label class="block text-slate-700 font-semibold mb-1">ผู้ให้บริการ / แพทย์ EHP (แก้ Practitioner &amp; Diagnosis.PROFESSION)</label>
            <div class="flex gap-1.5">
              <select id="doctor_select" onchange="pickDoctorFromDropdown(this.value)" class="flex-1 px-2.5 py-1.5 ios-input text-xs hidden"></select>
              <input id="ehp_doctor" type="text" value="" placeholder="กด 'สแกนแพทย์' ด้านบน หรือกรอกรหัสผู้ให้บริการ" oninput="onSettingChange()" class="flex-1 px-2.5 py-1.5 ios-input font-mono" />
            </div>
          </div>

          <div class="col-span-2">
            <label class="block text-slate-700 font-semibold mb-1">ค่าบริการสำรอง 13 แฟ้ม OPD (ใช้เมื่อ Visit ไม่มีรายการยา/บริการใน JHCIS)</label>
            <div class="flex gap-1.5">
              <select id="icode_select" onchange="pickIcodeFromDropdown(this.value)" class="flex-1 px-2.5 py-1.5 ios-input text-xs hidden"></select>
              <input id="ehp_default_icode" type="text" value="" placeholder="รหัส icode ค่าบริการผู้ป่วยนอก (55020) หรือกดสแกน" oninput="onSettingChange()" class="flex-1 px-2.5 py-1.5 ios-input font-mono" />
            </div>
          </div>

          <div>
            <label class="block text-slate-500 mb-1">โหมดลงรายการค่ารักษา</label>
            <select id="ehp_charge_mode" onchange="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input">
              <option value="auto" selected>ลงทั้งยา (03) + บริการ (ADP) ที่รหัสครบ (หน่วยที่ผ่าน Drug Catalog แล้ว)</option>
              <option value="adp_only">เฉพาะบริการ/หัตถการ (ADP) ข้ามค่ายา 03 (แก้ L208 ระหว่างรอ Drug Catalog)</option>
              <option value="default_only">ผ่านชัวร์ 100% — ใช้เฉพาะค่าบริการ OPD มาตรฐาน 1 รายการ/Visit</option>
            </select>
          </div>
          <div>
            <label class="block text-slate-500 mb-1">ราคาสำรอง (บาท, 0=ตาม EHP)</label>
            <input id="ehp_default_price" type="number" min="0" step="1" value="0" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input font-mono" />
          </div>

          <div>
            <label class="block text-slate-500 mb-1">รหัสหน่วยบริการ (hcode)</label>
            <input id="ehp_hcode" type="text" value="" placeholder="ดึงอัตโนมัติ" oninput="onHcodeChange()" class="w-full px-2.5 py-1.5 ios-input font-mono" />
          </div>
          <div>
            <label class="block text-slate-500 mb-1">แผนก (spclty) <span class="text-emerald-700 font-semibold">98 ผู้ป่วยนอก</span></label>
            <input id="ehp_spclty" type="text" value="98" placeholder="98 ผู้ป่วยนอก" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input font-mono" />
          </div>
          <div>
            <label class="block text-slate-500 mb-1">ห้องส่งตรวจ (main_dep)</label>
            <input id="ehp_main_dep" type="text" value="004" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input font-mono" />
          </div>
          <div>
            <label class="block text-slate-500 mb-1">จุดบริการ (cur_dep)</label>
            <input id="ehp_cur_dep" type="text" value="004" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input font-mono" />
          </div>
        </div>

        <!-- Collapsible Advanced EHP Settings -->
        <details class="border border-slate-200 rounded-2xl p-3 bg-slate-50/70 text-xs">
          <summary class="cursor-pointer font-semibold text-slate-700 select-none">ตั้งค่าขั้นสูง EHP (สิทธิ์, เจ้าหน้าที่, วันลงข้อมูล, ตาราง)</summary>
          <div class="grid grid-cols-2 gap-2.5 mt-3">
            <div>
              <label class="block text-slate-500 mb-1">บังคับวันที่ลง EHP (ว่าง=ตามจริง)</label>
              <input id="ehp_override_date" type="date" value="" oninput="generateSQL()" class="w-full px-2.5 py-1.5 ios-input" />
            </div>
            <div>
              <label class="block text-slate-500 mb-1">เจ้าหน้าที่ส่งตรวจ (loginname)</label>
              <input id="ehp_staff" type="text" value="" placeholder="ว่าง=อัตโนมัติ" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input" />
            </div>
            <div>
              <label class="block text-slate-500 mb-1">ความเร่งด่วน (pt_priority)</label>
              <input id="ehp_priority" type="number" value="0" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input" />
            </div>
            <div>
              <label class="block text-slate-500 mb-1">รหัสสาขา (ว่าง=อัตโนมัติ)</label>
              <input id="ehp_hosp_dep_id" type="number" value="" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input" />
            </div>
            <div>
              <label class="block text-slate-500 mb-1">การตรวจสอบสิทธิ</label>
              <select id="ehp_pttype_check" onchange="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input">
                <option value="Y" selected>Y (ตรวจสอบแล้ว)</option>
                <option value="N">N (ยังไม่ตรวจสอบ)</option>
              </select>
            </div>
            <div>
              <label class="block text-slate-500 mb-1">สถานะการตรวจ (ovstost)</label>
              <select id="ehp_ovstost" onchange="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input">
                <option value="auto" selected>อัตโนมัติ (มี Dx=01)</option>
                <option value="01">01 (ตรวจแล้ว)</option>
                <option value="00">00 (รอตรวจ)</option>
              </select>
            </div>
            <div>
              <label class="block text-slate-500 mb-1">เวลาทำการ (visit_type)</label>
              <select id="ehp_visit_type" onchange="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input">
                <option value="auto" selected>อัตโนมัติ (08:30-16:30=I)</option>
                <option value="I">I (ในเวลา)</option>
                <option value="O">O (นอกเวลา)</option>
              </select>
            </div>
            <div>
              <label class="block text-slate-500 mb-1">การใช้สิทธิ์ (pttype)</label>
              <select id="ehp_pttype_mode" onchange="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input">
                <option value="ehp_patient" selected>ตาม patient EHP</option>
                <option value="force">บังคับรหัสเดียวกัน</option>
              </select>
            </div>
            <div>
              <label class="block text-slate-500 mb-1">รหัสสิทธิ์สำรอง/บังคับ</label>
              <input id="ehp_pttype_val" type="text" value="99" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input" />
            </div>
            <div>
              <label class="block text-slate-500 mb-1">Claim Type (NHSO)</label>
              <input id="ehp_claim_type" type="text" value="PG0060001" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input font-mono" />
              <input id="ehp_drug_tmt_col" type="hidden" value="sks_drug_code" />
            </div>
            <div class="col-span-2">
              <label class="block text-slate-500 mb-1">อาการสำคัญสำรอง (ถ้าว่าง)</label>
              <input id="ehp_default_cc" type="text" value="" placeholder="เช่น มารับบริการตรวจรักษา" oninput="onSettingChange()" class="w-full px-2.5 py-1.5 ios-input" />
            </div>
            <div class="col-span-2 pt-2 border-t space-y-1.5">
              <label class="flex items-center gap-2 cursor-pointer"><input id="inc_ovstdiag" type="checkbox" checked onchange="onSettingChange()" class="rounded" /><code>ovstdiag</code> (วินิจฉัยโรค)</label>
              <label class="flex items-center gap-2 cursor-pointer"><input id="inc_opitemrece" type="checkbox" checked onchange="onSettingChange()" class="rounded" /><code>opitemrece</code> (ค่ารักษา CHA/CHAD 13 แฟ้ม)</label>
              <label class="flex items-center gap-2 cursor-pointer"><input id="inc_visit_pttype" type="checkbox" checked onchange="onSettingChange()" class="rounded" /><code>visit_pttype</code> (Auth / EP Code)</label>
              <label class="flex items-center gap-2 cursor-pointer"><input id="inc_nhso_agent" type="checkbox" checked onchange="onSettingChange()" class="rounded" /><code>nhso_smartcard_agent</code></label>
              <label class="flex items-center gap-2 cursor-pointer"><input id="inc_nhso_confirm" type="checkbox" checked onchange="onSettingChange()" class="rounded" /><code>nhso_confirm_privilege</code></label>
            </div>
          </div>
        </details>
      </div>

      <!-- Right: 1-Click Action Center + Live Progress + Expert Mode -->
      <div class="lg:col-span-7 ios-card p-4 flex flex-col space-y-4">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 class="font-semibold text-sm text-slate-900">4. ศูนย์สั่งงานส่งข้อมูลเข้า EHP อัตโนมัติ</h2>
            <p class="text-xs text-slate-500">ล็อกอิน EHP บน Chrome แล้วเปิดเมนู <b>SQL Query Statement</b> ค้างไว้ จากนั้นกดปุ่มเดียวด้านล่างได้เลย</p>
          </div>
          <button onclick="checkEhpStatusNow(true)" class="px-3 py-1 text-xs font-medium text-slate-600 bg-slate-100 hover:bg-slate-200 rounded-xl">
            เช็กสถานะหน้าต่าง EHP
          </button>
        </div>

        <!-- Speed Mode & Resume Controls (Turbo Batch Engine) -->
        <div class="flex flex-wrap items-center justify-between gap-2 bg-slate-50 border border-slate-200 rounded-2xl px-3 py-2 text-xs">
          <div class="flex flex-wrap items-center gap-2">
            <label for="ehp_speed_mode" class="text-slate-700 font-semibold">โหมดความเร็ว:</label>
            <select id="ehp_speed_mode" onchange="onSpeedModeChange()" class="px-2.5 py-1 ios-input text-xs font-medium text-emerald-800">
              <option value="turbo" selected>เทอร์โบ — เร็วสุด 10-15 เท่า (120 เคส/ชุด, ข้อมูลครบ 100%)</option>
              <option value="normal">ปกติ — สมดุล (75 เคส/ชุด, พัก 0.6 วิ)</option>
              <option value="safe">ช้าแต่ชัวร์ — ช่วงเว็บ EHP หน่วง (30 เคส/ชุด, พัก 1.5 วิ)</option>
            </select>
            <input id="ehp_step_delay" type="hidden" value="0.2" />
            <span id="batchStepPreview" class="px-2 py-0.5 rounded-full bg-blue-100 text-blue-800 font-mono text-[11px] font-semibold">0 ขั้นตอน</span>
          </div>
          <div class="flex items-center gap-1.5">
            <label for="ehp_start_step" class="text-slate-600 font-medium">เริ่มจากขั้นที่:</label>
            <input id="ehp_start_step" type="number" min="1" value="1" class="w-16 px-2 py-1 ios-input font-mono text-center text-xs" />
            <button type="button" onclick="document.getElementById('ehp_start_step').value='1'" class="px-2 py-1 bg-white hover:bg-slate-100 border border-slate-300 rounded-lg text-[11px]">รีเซ็ต=1</button>
          </div>
        </div>

        <!-- 3 Big Action Buttons -->
        <div class="grid grid-cols-1 sm:grid-cols-3 gap-2.5">
          <button onclick="runAutoBatch('full')" id="btnAutoFull" class="py-3 px-4 rounded-2xl bg-gradient-to-r from-emerald-600 to-teal-600 hover:from-emerald-700 hover:to-teal-700 text-white text-xs font-bold shadow-sm transition">
            ส่งข้อมูลเข้า EHP อัตโนมัติ<br/><span class="font-normal opacity-90 text-[11px]">(นำเข้าครบ 13 แฟ้ม + ขึ้น Ready พร้อมส่ง)</span>
          </button>
          <button onclick="runAutoBatch('fix_13f')" id="btnAutoFix" class="py-3 px-4 rounded-2xl bg-gradient-to-r from-amber-500 to-orange-500 hover:from-amber-600 hover:to-orange-600 text-white text-xs font-bold shadow-sm transition">
            ซ่อม 13 แฟ้มย้อนหลังอัตโนมัติ<br/><span class="font-normal opacity-90 text-[11px]">(EP + S140 + F115 + L108 + L208 + L100 + F103 + INVOICE_NO)</span>
          </button>
          <button onclick="runAutoBatch('ep_sync')" id="btnAutoEp" class="py-3 px-4 rounded-2xl bg-gradient-to-r from-blue-600 to-indigo-600 hover:from-blue-700 hover:to-indigo-700 text-white text-xs font-bold shadow-sm transition">
            เติมเฉพาะเลข EP อัตโนมัติ<br/><span class="font-normal opacity-90 text-[11px]">(อัปเดต Auth Code ย้อนหลัง)</span>
          </button>
        </div>

        <!-- Live Progress Box -->
        <div class="bg-slate-50 border border-slate-200 rounded-2xl p-3.5 space-y-2.5">
          <div class="flex items-center justify-between text-xs">
            <span id="jobTitle" class="font-semibold text-slate-700">พร้อมทำงาน — ยังไม่มีงานที่กำลังรัน</span>
            <div class="flex items-center gap-2">
              <span id="jobCounter" class="font-mono font-semibold text-blue-700">0 / 0</span>
              <button onclick="cancelAutoBatch()" id="btnCancelJob" class="hidden px-2.5 py-0.5 bg-rose-600 hover:bg-rose-700 text-white rounded-lg text-[11px] font-semibold">หยุด</button>
            </div>
          </div>
          <div class="w-full bg-slate-200 rounded-full h-2.5 overflow-hidden">
            <div id="jobProgressBar" class="bg-emerald-500 h-2.5 rounded-full transition-all duration-300" style="width: 0%"></div>
          </div>
          <div id="jobLogBox" class="max-h-52 overflow-auto space-y-1.5 text-xs pr-1">
            <div class="text-slate-400 text-center py-4">เมื่อกดส่งอัตโนมัติ รายงานผลทีละขั้นตอนจะแสดงที่นี่แบบเรียลไทม์</div>
          </div>
        </div>

        <!-- Expert Mode (Collapsible Manual SQL Viewer) -->
        <details class="border border-slate-200 rounded-2xl p-3 bg-white">
          <summary class="cursor-pointer text-xs font-semibold text-slate-600 select-none flex items-center justify-between">
            <span>โหมดผู้เชี่ยวชาญ — ดู / คัดลอก / ดาวน์โหลดคำสั่ง SQL ทีละตาราง</span>
          </summary>
          <div class="mt-3 space-y-2.5">
            <div class="flex flex-wrap items-center justify-between gap-2">
              <div class="flex flex-wrap gap-1 bg-slate-100 p-1 rounded-xl text-xs">
                <button onclick="switchTab('split')" id="tab_split" class="px-2.5 py-1 rounded-lg bg-white shadow-sm font-medium">แยกทีละคำสั่ง</button>
                <button onclick="switchTab('fix_13f')" id="tab_fix_13f" class="px-2.5 py-1 rounded-lg text-amber-700">ซ่อม 13 แฟ้ม</button>
                <button onclick="switchTab('ep_sync')" id="tab_ep_sync" class="px-2.5 py-1 rounded-lg text-emerald-700">เติม EP</button>
                <button onclick="switchTab('check')" id="tab_check" class="px-2.5 py-1 rounded-lg text-slate-600">เช็กยอด (Run)</button>
              </div>
              <div class="flex gap-1.5">
                <button onclick="copyMainSQL()" class="px-3 py-1 bg-emerald-600 hover:bg-emerald-700 text-white text-xs font-medium rounded-xl">คัดลอก</button>
                <button onclick="downloadSQL()" class="px-3 py-1 bg-slate-800 hover:bg-slate-900 text-white text-xs font-medium rounded-xl">ดาวน์โหลด .sql</button>
              </div>
            </div>
            <div id="viewSplit" class="space-y-2 max-h-[380px] overflow-auto pr-1"></div>
            <div id="viewSingle" class="hidden">
              <textarea id="sqlOutput" readonly class="w-full min-h-[320px] p-3 text-xs bg-slate-900 text-emerald-300 rounded-xl border border-slate-700 focus:outline-none"></textarea>
            </div>
          </div>
        </details>
      </div>
    </div>

    <!-- Step 5: FDH Rejection & Error Inspector + 1-Click Auto-Repair (Annual Pro Locked) -->
    <div id="step5Card" class="ios-card p-4 space-y-3 relative overflow-hidden">
      <!-- Annual Pro Lock Overlay for Step 5 -->
      <div id="step5LockOverlay" class="absolute inset-0 z-20 bg-white/85 backdrop-blur-md flex items-center justify-center p-4">
        <div class="max-w-xl w-full bg-white border border-amber-200 rounded-3xl shadow-xl p-5 flex flex-col sm:flex-row items-center gap-4">
          {% if line_qr_src %}<img src="{{ line_qr_src }}" alt="QR LINE สมัครแพ็กเกจรายปี" class="w-28 h-28 object-contain bg-slate-50 p-1.5 rounded-2xl border shrink-0" />{% endif %}
          <div class="space-y-2 text-center sm:text-left flex-1">
            <div class="flex flex-wrap items-center justify-center sm:justify-start gap-1.5">
              <span class="px-2.5 py-0.5 rounded-full text-[11px] font-bold bg-amber-100 text-amber-800">🔒 แพ็กเกจรายปี (Annual Pro)</span>
              <span id="step5LockExpiryNote" class="text-[11px] text-rose-600 font-medium hidden"></span>
            </div>
            <h3 class="text-sm font-bold text-slate-900">ฟังก์ชันส่วนที่ 5 สงวนสิทธิ์เฉพาะหน่วยบริการที่สมัครแพ็กเกจรายปี</h3>
            <p class="text-xs text-slate-600 leading-relaxed">
              ปลดล็อกการยิง API เช็กผลเคลมจริงจาก <b>fdh.moph.go.th</b> ครบทุกเคส แยกรหัส Error ที่แก้ได้อัตโนมัติ ซ่อมเคสตีกลับในคลิกเดียว และส่งออก Excel
              <br/>เมื่อชำระรายปีแล้ว ผู้ดูแลระบบจะกดเปิดสิทธิ์ให้จากหน้า Admin อัตโนมัติ
            </p>
            <div class="flex flex-wrap items-center justify-center sm:justify-start gap-2 pt-1">
              <button onclick="refreshStep5Entitlement()" id="btnRecheckStep5" class="px-3.5 py-1.5 bg-blue-600 hover:bg-blue-700 text-white text-xs font-semibold rounded-xl shadow-sm">
                ตรวจสอบสิทธิ์รายปีอีกครั้ง
              </button>
              <button onclick="copyAnnualRequestInfo()" class="px-3.5 py-1.5 bg-emerald-600 hover:bg-emerald-700 text-white text-xs font-semibold rounded-xl shadow-sm">
                คัดลอกข้อมูลสมัครรายปีส่ง LINE
              </button>
            </div>
          </div>
        </div>
      </div>

      <div class="flex flex-wrap items-center justify-between gap-2">
        <div>
          <div class="flex flex-wrap items-center gap-2">
            <h2 class="font-semibold text-sm text-slate-900">5. ศูนย์เช็กผลเคลมจริงจาก FDH API &amp; ซ่อมเคสตีกลับอัตโนมัติ</h2>
            <span id="step5PlanBadge" class="px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-amber-100 text-amber-800">🔒 เฉพาะแพ็กเกจรายปี</span>
            <span id="fdhErrSummaryBadge" class="px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-slate-100 text-slate-600">ยังไม่ได้เช็กผลเคลม</span>
          </div>
          <p class="text-xs text-slate-500">ยิง API ดึงผลเคลมจริงและรหัส Error จากเว็บ <b>fdh.moph.go.th</b> ทีเดียวครบทุกเคส (ไม่ต้องก๊อป Log ไม่ต้องกดดูทีละคน) แยกชัดเจนว่าคนไหน <b>โปรแกรมซ่อมให้ได้ทันที</b> และคนไหน <b>ต้องแก้ต้นทาง/กองทุน</b></p>
        </div>
        <div class="flex flex-wrap items-center gap-2">
          <label class="flex items-center gap-1.5 text-xs text-slate-700 bg-slate-100 px-2.5 py-1.5 rounded-xl cursor-pointer font-medium">
            <input id="fdhFilterDate" type="checkbox" checked class="rounded" />
            เฉพาะช่วงวันที่ข้อ 2
          </label>
          <label class="flex items-center gap-1.5 text-xs text-slate-700 bg-slate-100 px-2.5 py-1.5 rounded-xl cursor-pointer font-medium">
            <input id="fdhSentOnly" type="checkbox" checked class="rounded" />
            เฉพาะเคสตีกลับ
          </label>
          <button onclick="openFdhPortalTab()" id="btnOpenFdh" class="px-3 py-2 bg-blue-600 hover:bg-blue-700 text-white text-xs font-semibold rounded-xl shadow-sm">
            เปิดเว็บ FDH
          </button>
          <button onclick="scanFdhPortalApi()" id="btnScanFdhPortal" class="px-3.5 py-2 bg-gradient-to-r from-rose-600 to-pink-600 hover:from-rose-700 hover:to-pink-700 text-white text-xs font-semibold rounded-xl shadow-sm">
            เช็กผลเคลมจริงจาก FDH (API)
          </button>
          <button onclick="scanFdhErrors()" id="btnScanFdhErrors" class="px-3 py-2 bg-slate-200 hover:bg-slate-300 text-slate-800 text-xs font-semibold rounded-xl">
            สแกนจากฐาน EHP
          </button>
          <button onclick="autoRepairScannedErrors()" id="btnRepairScannedErrors" class="px-3.5 py-2 bg-emerald-600 hover:bg-emerald-700 text-white text-xs font-semibold rounded-xl shadow-sm hidden">
            ให้โปรแกรมซ่อมเคสที่แก้ได้อัตโนมัติ
          </button>
          <button onclick="exportFdhErrorsCSV()" id="btnExportFdhErrors" class="px-3 py-2 bg-slate-800 hover:bg-slate-900 text-white text-xs font-medium rounded-xl hidden">
            Export รายชื่อ Error (Excel .csv)
          </button>
        </div>
      </div>

      <!-- Error Code Summary Chips & Filter -->
      <div id="fdhErrFilterBar" class="hidden flex-wrap items-center justify-between gap-2 bg-slate-50 border border-slate-200 rounded-2xl p-2.5 text-xs">
        <div id="fdhErrCodeChips" class="flex flex-wrap items-center gap-1.5"></div>
        <div class="flex flex-wrap items-center gap-1">
          <button onclick="setFdhErrFilter('all')" id="fdhFlt_all" class="px-2.5 py-1 rounded-lg bg-slate-900 text-white font-medium">ทั้งหมด</button>
          <button onclick="setFdhErrFilter('auto')" id="fdhFlt_auto" class="px-2.5 py-1 rounded-lg bg-white border text-emerald-700 font-medium">โปรแกรมแก้ได้</button>
          <button onclick="setFdhErrFilter('source')" id="fdhFlt_source" class="px-2.5 py-1 rounded-lg bg-white border text-amber-700 font-medium">ต้องแก้ต้นทาง/กองทุน</button>
        </div>
      </div>

      <div class="overflow-auto border border-slate-200 rounded-2xl max-h-[300px]">
        <table class="w-full text-xs text-left">
          <thead class="bg-slate-50 text-slate-600 sticky top-0 border-b whitespace-nowrap">
            <tr>
              <th class="p-2">วันที่</th>
              <th class="p-2">VN (SEQ)</th>
              <th class="p-2">HN</th>
              <th class="p-2">ชื่อ-สกุล</th>
              <th class="p-2">สถานะ FDH</th>
              <th class="p-2">รหัส Error</th>
              <th class="p-2">เหตุผลจาก EHP / สปสช.</th>
              <th class="p-2">การจัดการ</th>
            </tr>
          </thead>
          <tbody id="fdhErrBody" class="divide-y divide-slate-100">
            <tr>
              <td colspan="8" class="p-5 text-center text-slate-400">กดปุ่ม "เปิดเว็บ FDH" เพื่อล็อกอิน 1 ครั้ง แล้วกด "เช็กผลเคลมจริงจาก FDH (API)" ได้เลย</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>

  </div>

  <script>
    const STORAGE_KEY = 'jhcis_to_ehp_pro_v6';
    const SERVER_SETTINGS = {{ saved_settings_json | safe }};
    const SETTING_IDS = [
      'db_host', 'db_port', 'db_name', 'db_user', 'db_pass',
      'ehp_url', 'ehp_cid_pass', 'ehp_hcode', 'ehp_spclty',
      'ehp_main_dep', 'ehp_cur_dep', 'ehp_priority', 'ehp_doctor',
      'ehp_staff', 'ehp_hosp_dep_id', 'ehp_pttype_check', 'ehp_ovstost',
      'ehp_visit_type', 'ehp_pttype_mode', 'ehp_pttype_val', 'ehp_claim_type',
      'ehp_default_cc', 'ehp_default_icode', 'ehp_default_price', 'ehp_charge_mode', 'ehp_drug_tmt_col', 'ehp_step_delay', 'ehp_speed_mode',
      'inc_ovstdiag', 'inc_opitemrece', 'inc_visit_pttype', 'inc_nhso_agent', 'inc_nhso_confirm'
    ];

    let allVisits = [], visibleVisits = [], checkedMap = {}, doneStepMap = {}, existingInEhpSet = new Set();
    let fdhErrorData = null, fdhErrFilterMode = 'all', fdhErrFilterCode = '';
    let itemCatalogMap = {}, uniqueJhcisItems = [], modalTargetItem = null, catalogSearchTimer = null;
    let currentTab = 'split', parts = {}, currentMachineId = {{ machine_id_json | safe }};
    let saveTimer = null, jobPollTimer = null;

    function collectSettings() {
      const data = {};
      SETTING_IDS.forEach(id => {
        const el = document.getElementById(id);
        if (el) data[id] = el.type === 'checkbox' ? el.checked : el.value;
      });
      return data;
    }

    function saveSettings(immediate = false) {
      const data = collectSettings();
      try { localStorage.setItem(STORAGE_KEY, JSON.stringify(data)); } catch (_) {}
      const postNow = () => fetch('/api/settings', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(data)
      }).catch(() => {});
      if (saveTimer) clearTimeout(saveTimer);
      if (immediate) return postNow();
      saveTimer = setTimeout(postNow, 250);
    }

    function loadSettings() {
      let data = { ...SERVER_SETTINGS };
      try {
        const raw = localStorage.getItem(STORAGE_KEY);
        if (raw) data = { ...JSON.parse(raw), ...SERVER_SETTINGS };
      } catch (_) {}
      SETTING_IDS.forEach(id => {
        const el = document.getElementById(id);
        if (el && id in data && data[id] !== undefined && data[id] !== null) {
          if (el.type === 'checkbox') el.checked = Boolean(data[id]);
          else el.value = data[id];
        }
      });
    }

    async function resetSettings() {
      if (!confirm('ต้องการล้างค่าที่บันทึกไว้ทั้งหมดกลับเป็นค่าเริ่มต้นหรือไม่?')) return;
      localStorage.removeItem(STORAGE_KEY);
      try { await fetch('/api/settings/reset', { method: 'POST' }); } catch (_) {}
      location.reload();
    }

    function toggleCidVisibility() {
      const inp = document.getElementById('ehp_cid_pass');
      const btn = document.getElementById('btnToggleCid');
      if (inp.type === 'password') { inp.type = 'text'; btn.textContent = 'ซ่อนรหัส'; }
      else { inp.type = 'password'; btn.textContent = 'แสดงรหัส'; }
    }

    function getSpeedConfig() {
      const el = document.getElementById('ehp_speed_mode');
      const mode = (el && el.value) ? el.value : 'turbo';
      if (mode === 'safe') {
        return { mode: 'safe', delay: 1.5, visitChunk: 30, itemChunk: 30, diagChunk: 60, epChunk: 50, patChunk: 50 };
      }
      if (mode === 'normal') {
        return { mode: 'normal', delay: 0.6, visitChunk: 75, itemChunk: 80, diagChunk: 140, epChunk: 120, patChunk: 120 };
      }
      return { mode: 'turbo', delay: 0.2, visitChunk: 120, itemChunk: 150, diagChunk: 250, epChunk: 200, patChunk: 200 };
    }
    function onSpeedModeChange() {
      const sc = getSpeedConfig();
      const dEl = document.getElementById('ehp_step_delay');
      if (dEl) dEl.value = String(sc.delay);
      saveSettings(true);
      generateSQL();
    }
    function onSettingChange() { saveSettings(); generateSQL(); }
    function onHcodeChange() { saveSettings(); generateSQL(); refreshLicenseCheck(false); }
    function getCurrentHcode() {
      return document.getElementById('ehp_hcode').value.trim() || document.getElementById('lic_hcode').value.trim() || '';
    }

    async function shutdownApp() {
      if (!confirm('ต้องการปิดโปรแกรมและปิดหน้าต่าง EHP หรือไม่?')) return;
      try { await saveSettings(true); } catch (_) {}
      try { await fetch('/api/shutdown', { method: 'POST' }); } catch (_) {}
      document.body.innerHTML = '<div class="min-h-screen flex items-center justify-center p-6"><div class="ios-card p-8 text-center"><h2 class="text-lg font-bold">ปิดโปรแกรมเรียบร้อยแล้ว</h2></div></div>';
    }

    // ================= License Functions =================
    function openLockModal(msg = '') {
      document.getElementById('lic_hcode').value = document.getElementById('ehp_hcode').value.trim();
      if (msg) document.getElementById('licMsg').textContent = msg;
      document.getElementById('lockModal').classList.remove('hidden');
    }
    function closeLockModal() { document.getElementById('lockModal').classList.add('hidden'); }
    function copyMid() {
      if (!currentMachineId) return;
      navigator.clipboard.writeText(currentMachineId);
      alert('คัดลอก Machine ID แล้ว: ' + currentMachineId);
    }
    async function copyContactInfo() {
      const hcode = document.getElementById('lic_hcode').value.trim() || '-';
      const hosp = document.getElementById('lic_hosp_name').value.trim() || '-';
      const txt = `ขอรหัสใช้งานโปรแกรม JHCIS → EHP Pro\nหน่วยบริการ: ${hosp} (${hcode})\nMachine ID: ${currentMachineId || '-'}`;
      await navigator.clipboard.writeText(txt);
      alert('คัดลอกข้อความส่ง LINE แล้ว:\n\n' + txt);
    }
    let currentStep5Enabled = false, currentAnnualExpires = '';

    function applyStep5LockUI(enabled, expiresAt = '') {
      currentStep5Enabled = Boolean(enabled);
      currentAnnualExpires = expiresAt || '';
      const overlay = document.getElementById('step5LockOverlay');
      const badge = document.getElementById('step5PlanBadge');
      const expNote = document.getElementById('step5LockExpiryNote');
      const lockBtns = ['btnOpenFdh', 'btnScanFdhPortal', 'btnScanFdhErrors', 'btnRepairScannedErrors', 'btnExportFdhErrors'];

      if (currentStep5Enabled) {
        if (overlay) overlay.classList.add('hidden');
        if (badge) {
          badge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-emerald-100 text-emerald-800';
          badge.textContent = currentAnnualExpires
            ? `✓ แพ็กเกจรายปี (ถึง ${formatThaiDate(currentAnnualExpires)})`
            : '✓ แพ็กเกจรายปี (เปิดใช้งานแล้ว)';
        }
        lockBtns.forEach(id => { const el = document.getElementById(id); if (el) el.disabled = false; });
      } else {
        if (overlay) overlay.classList.remove('hidden');
        if (badge) {
          badge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-amber-100 text-amber-800';
          badge.textContent = '🔒 เฉพาะแพ็กเกจรายปี';
        }
        if (expNote) {
          if (currentAnnualExpires) {
            expNote.textContent = `สิทธิ์รายปีหมดอายุเมื่อ ${formatThaiDate(currentAnnualExpires)}`;
            expNote.classList.remove('hidden');
          } else {
            expNote.classList.add('hidden');
          }
        }
        lockBtns.forEach(id => { const el = document.getElementById(id); if (el) el.disabled = true; });
      }
    }

    async function refreshStep5Entitlement() {
      const btn = document.getElementById('btnRecheckStep5');
      if (btn) { btn.disabled = true; btn.textContent = 'กำลังตรวจสอบ...'; }
      try {
        const data = await refreshLicenseCheck(true);
        if (data && data.step5_enabled) {
          alert('ปลดล็อกฟังก์ชันส่วนที่ 5 (แพ็กเกจรายปี) เรียบร้อยแล้ว!');
        } else {
          alert('ยังไม่พบสิทธิ์แพ็กเกจรายปีสำหรับเครื่องนี้ — กรุณาแจ้งผู้ดูแลระบบให้เปิดสิทธิ์ส่วนที่ 5 ในหน้า Admin แล้วกดตรวจสอบอีกครั้ง');
        }
      } finally {
        if (btn) { btn.disabled = false; btn.textContent = 'ตรวจสอบสิทธิ์รายปีอีกครั้ง'; }
      }
    }

    async function copyAnnualRequestInfo() {
      const hcode = getCurrentHcode() || '-';
      const txt = `ขอเปิดใช้งานฟังก์ชันส่วนที่ 5 (แพ็กเกจรายปี) โปรแกรม JHCIS → EHP Pro\nรหัสหน่วยบริการ (hcode): ${hcode}\nMachine ID: ${currentMachineId || '-'}`;
      await navigator.clipboard.writeText(txt);
      alert('คัดลอกข้อมูลสมัครแพ็กเกจรายปีส่ง LINE แล้ว:\n\n' + txt);
    }

    async function refreshLicenseCheck(forceOnline = true) {
      const midEl = document.getElementById('lic_mid');
      if (currentMachineId && midEl && (!midEl.textContent || midEl.textContent.includes('กำลังโหลด'))) {
        midEl.textContent = currentMachineId;
      }
      try {
        const hcode = document.getElementById('lic_hcode').value.trim() || document.getElementById('ehp_hcode').value.trim();
        const res = await fetch('/api/license/status', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ hcode, force_online: forceOnline })
        });
        const data = await res.json();
        if (data.machine_id) currentMachineId = data.machine_id;
        if (midEl) midEl.textContent = currentMachineId || '-';
        if (data.hcode && !document.getElementById('lic_hcode').value.trim()) document.getElementById('lic_hcode').value = data.hcode;
        if (data.hcode && !document.getElementById('ehp_hcode').value.trim()) document.getElementById('ehp_hcode').value = data.hcode;
        if (data.server_enabled === false) document.getElementById('onlineSection').classList.add('hidden');
        if (data.allowed) {
          const proTxt = data.step5_enabled ? ' + รายปี' : '';
          document.getElementById('licBadge').textContent = `อนุมัติแล้ว (${data.mode}${proTxt})`;
          document.getElementById('licBadge').className = 'px-2.5 py-1 rounded-full text-xs font-medium bg-emerald-100 text-emerald-800';
          closeLockModal();
        } else {
          document.getElementById('licBadge').textContent = 'ยังไม่ได้รับอนุมัติ';
          document.getElementById('licBadge').className = 'px-2.5 py-1 rounded-full text-xs font-medium bg-rose-100 text-rose-700';
          document.getElementById('licMsg').textContent = data.message || 'กรุณายืนยันสิทธิ์การใช้งาน';
          openLockModal();
        }
        applyStep5LockUI(Boolean(data.allowed && data.step5_enabled), data.annual_expires_at || '');
        return data;
      } catch (e) {
        if (midEl && currentMachineId) midEl.textContent = currentMachineId;
        document.getElementById('licMsg').textContent = 'ตรวจสอบสิทธิ์ไม่สำเร็จ: ' + (e && e.message ? e.message : e);
        return null;
      }
    }
    async function activateOffline() {
      try {
        const hcode = document.getElementById('lic_hcode').value.trim();
        const license_key = document.getElementById('lic_key_input').value.trim();
        const res = await fetch('/api/license/activate-offline', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ hcode, license_key })
        });
        const data = await res.json();
        if (data.ok && data.allowed) {
          document.getElementById('ehp_hcode').value = hcode;
          saveSettings(true);
          generateSQL();
          refreshLicenseCheck(false);
        } else {
          document.getElementById('licMsg').textContent = data.message || 'ยืนยันไม่สำเร็จ';
        }
      } catch (e) {
        document.getElementById('licMsg').textContent = 'ยืนยัน License Key ไม่สำเร็จ: ' + (e && e.message ? e.message : e);
      }
    }
    async function requestApproval() {
      try {
        const hcode = document.getElementById('lic_hcode').value.trim();
        const hosp_name = document.getElementById('lic_hosp_name').value.trim();
        const res = await fetch('/api/license/request', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ hcode, hosp_name })
        });
        const data = await res.json();
        document.getElementById('licMsg').textContent = data.message || '';
      } catch (e) {
        document.getElementById('licMsg').textContent = 'ส่งคำขอไม่สำเร็จ: ' + (e && e.message ? e.message : e);
      }
    }

    // ================= EHP Auto-Bot Controls =================
    let ehpStatusBusy = false, ehpActionBusy = false;

    async function openEhpBrowser() {
      saveSettings(true);
      const btn = document.getElementById('btnOpenEhp');
      btn.disabled = true; btn.textContent = 'กำลังเปิด Chrome...';
      ehpActionBusy = true;
      try {
        const res = await fetch('/api/ehp/open', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ hcode: getCurrentHcode(), url: document.getElementById('ehp_url').value.trim() })
        });
        const data = await res.json();
        showScanMsg(data.ok, data.message);
      } catch (e) {
        showScanMsg(false, 'เปิดหน้าต่างไม่สำเร็จ: ' + e.message);
      } finally {
        ehpActionBusy = false;
        btn.disabled = false; btn.textContent = 'เปิดหน้าต่าง EHP (Chrome)';
        checkEhpStatusNow(false);
      }
    }

    async function checkEhpStatusNow(tryReconnect = false) {
      if (jobPollTimer || ehpStatusBusy || ehpActionBusy) return;
      ehpStatusBusy = true;
      try {
        const res = await fetch('/api/ehp/status', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ hcode: getCurrentHcode(), try_reconnect: Boolean(tryReconnect) })
        });
        if (!res.ok) return;
        const data = await res.json();
        const badge = document.getElementById('ehpBadge');
        if (data.sql_ready) {
          badge.className = 'px-2.5 py-1 rounded-full text-xs font-medium bg-emerald-100 text-emerald-800';
          badge.textContent = 'EHP Chrome: พร้อมส่งอัตโนมัติ ✓';
        } else if (data.browser_open) {
          badge.className = 'px-2.5 py-1 rounded-full text-xs font-medium bg-blue-100 text-blue-800';
          badge.textContent = 'EHP Chrome: รอเปิดหน้า SQL';
        } else {
          badge.className = 'px-2.5 py-1 rounded-full text-xs font-medium bg-amber-100 text-amber-800';
          badge.textContent = 'EHP Chrome: ยังไม่เปิด';
        }
      } catch (_) {
      } finally {
        ehpStatusBusy = false;
      }
    }

    function showScanMsg(ok, msg) {
      const el = document.getElementById('scanMsg');
      el.classList.remove('hidden', 'text-emerald-700', 'text-rose-600');
      el.classList.add(ok ? 'text-emerald-700' : 'text-rose-600');
      el.textContent = msg;
    }

    async function scanEhpCatalog() {
      saveSettings(true);
      const btn = document.getElementById('btnScanEhp');
      btn.disabled = true; btn.textContent = 'กำลังสแกน EHP...';
      try {
        const res = await fetch('/api/ehp/scan', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            hcode: getCurrentHcode(),
            cid_password: document.getElementById('ehp_cid_pass').value.trim()
          })
        });
        const data = await res.json();
        showScanMsg(data.ok, data.message);
        if (!data.ok) return;
        if (data.drug_tmt_col !== undefined) { const tEl = document.getElementById('ehp_drug_tmt_col'); if (tEl) tEl.value = data.drug_tmt_col || ''; }

        const docSel = document.getElementById('doctor_select');
        if (data.doctors && data.doctors.length) {
          docSel.innerHTML = '<option value="">-- เลือกผู้ให้บริการจาก EHP --</option>' +
            data.doctors.map(d => `<option value="${escapeAttr(d.code)}">${escapeHtml(d.code)} - ${escapeHtml(d.name)} (${escapeHtml(d.licenseno)})</option>`).join('');
          docSel.classList.remove('hidden');
          const curDoc = document.getElementById('ehp_doctor').value.trim();
          if (!curDoc) {
            document.getElementById('ehp_doctor').value = data.doctors[0].code;
            docSel.value = data.doctors[0].code;
          } else {
            docSel.value = curDoc;
          }
        }

        const itemSel = document.getElementById('icode_select');
        if (data.items && data.items.length) {
          itemSel.innerHTML = '<option value="">-- เลือกค่าบริการสำรอง OPD จาก EHP --</option>' +
            data.items.map(it => `<option value="${escapeAttr(it.icode)}">${escapeHtml(it.icode)} | ${escapeHtml(it.name)} (ADP:${escapeHtml(it.adp)} | ${escapeHtml(it.price)}บ.)</option>`).join('');
          itemSel.classList.remove('hidden');
          const curItem = document.getElementById('ehp_default_icode').value.trim();
          if (!curItem) {
            document.getElementById('ehp_default_icode').value = data.items[0].icode;
            itemSel.value = data.items[0].icode;
          } else {
            itemSel.value = curItem;
          }
        }

        if (data.departments && data.departments.length) {
          const depCodes = new Set(data.departments.map(d => d.code));
          const curMain = document.getElementById('ehp_main_dep').value.trim();
          const curDep = document.getElementById('ehp_cur_dep').value.trim();
          if (!curMain || !depCodes.has(curMain)) document.getElementById('ehp_main_dep').value = data.departments[0].code;
          if (!curDep || !depCodes.has(curDep)) document.getElementById('ehp_cur_dep').value = data.departments[0].code;
        }
        if (data.spclties && data.spclties.length) {
          const spCodes = new Set(data.spclties.map(s => s.code));
          const curSp = document.getElementById('ehp_spclty').value.trim().split(/\s+/)[0];
          if (!curSp || !spCodes.has(curSp)) document.getElementById('ehp_spclty').value = data.spclties[0].code;
        }
        onSettingChange();
      } catch (e) {
        showScanMsg(false, 'สแกนไม่สำเร็จ: ' + e.message);
      } finally {
        btn.disabled = false; btn.textContent = 'สแกนแพทย์ & ค่าบริการจาก EHP';
      }
    }

    function pickDoctorFromDropdown(val) {
      if (!val) return;
      document.getElementById('ehp_doctor').value = val;
      onSettingChange();
    }

    function pickIcodeFromDropdown(val) {
      if (!val) return;
      document.getElementById('ehp_default_icode').value = val;
      onSettingChange();
    }

    function getAllFullStepDefs() {
      return (parts.full_steps || []).map((s, i) => ({
        key: `full_${i}`,
        title: s.title,
        sql: s.sql
      }));
    }

    function getFullStepsArray() {
      return getAllFullStepDefs().filter(s => s.sql && !s.sql.startsWith('-- ไม่มี'));
    }

    async function runAutoBatch(mode) {
      saveSettings(true);
      generateSQL();
      const cidPass = document.getElementById('ehp_cid_pass').value.trim();
      if (!cidPass) {
        alert('กรุณากรอกเลขบัตรประชาชนสำหรับยืนยัน Execute ในข้อ 3 ก่อนครับ');
        document.getElementById('ehp_cid_pass').focus();
        return;
      }

      let steps = [];
      if (mode === 'full') {
        steps = getFullStepsArray();
        if (!steps.length) { alert('กรุณากด "ดึงข้อมูลผู้มารับบริการ" จาก JHCIS และเลือกรายการก่อนครับ'); return; }
      } else if (mode === 'fix_13f') {
        steps = (parts.fix_13f_steps || []).slice();
      } else if (mode === 'ep_sync') {
        steps = (parts.ep_sync_steps || []).slice();
        if (!steps.length) { alert('ไม่มีรายการที่มีเลข EP ในช่วงวันที่เลือก'); return; }
      }

      const startStep = Math.max(1, parseInt(document.getElementById('ehp_start_step').value, 10) || 1);
      if (startStep > 1) {
        if (startStep > steps.length) {
          alert(`เริ่มจากขั้นที่ ${startStep} เกินจำนวนขั้นตอนทั้งหมด (${steps.length})`);
          return;
        }
        steps = steps.slice(startStep - 1);
      }
      const sc = getSpeedConfig();
      const res = await fetch('/api/ehp/run-batch', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          hcode: getCurrentHcode(),
          steps,
          cid_password: cidPass,
          stop_on_error: false,
          step_delay: sc.delay,
          speed_mode: sc.mode,
          verify_range: (mode === 'full' || mode === 'fix_13f') ? {
            start_date: document.getElementById('ehp_override_date').value.trim() || document.getElementById('start_date').value,
            end_date: document.getElementById('ehp_override_date').value.trim() || document.getElementById('end_date').value || document.getElementById('start_date').value
          } : null
        })
      });
      const data = await res.json();
      if (!data.ok) {
        alert(data.message || 'ไม่สามารถเริ่มส่งอัตโนมัติได้');
        return;
      }
      startJobPolling();
    }

    async function cancelAutoBatch() {
      await fetch('/api/ehp/cancel', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ hcode: getCurrentHcode() })
      });
    }

    function startJobPolling() {
      if (jobPollTimer) clearInterval(jobPollTimer);
      pollJobStatus();
      jobPollTimer = setInterval(pollJobStatus, 650);
    }

    async function pollJobStatus() {
      try {
        const res = await fetch('/api/ehp/job-status', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ hcode: getCurrentHcode() })
        });
        if (!res.ok) return;
        const job = await res.json();
        const total = job.total || 0;
        const curr = job.current || 0;
        const pct = total > 0 ? Math.min(100, Math.round(((job.done ? total : curr) / total) * 100)) : 0;

        document.getElementById('jobTitle').textContent = job.current_title || 'พร้อมทำงาน';
        const fmtDur = (sec) => {
          const s = Math.max(0, Math.round(sec || 0));
          return s >= 60 ? `${Math.floor(s / 60)}น. ${s % 60}วิ` : `${s}วิ`;
        };
        const etaTxt = (job.running && job.eta_sec > 0) ? ` • เหลือ ~${fmtDur(job.eta_sec)}` : '';
        document.getElementById('jobCounter').textContent = `${curr} / ${total}${etaTxt}`;
        const bar = document.getElementById('jobProgressBar');
        bar.style.width = `${pct}%`;
        bar.className = job.error_count > 0
          ? 'bg-amber-500 h-2.5 rounded-full transition-all duration-300'
          : 'bg-emerald-500 h-2.5 rounded-full transition-all duration-300';

        const cancelBtn = document.getElementById('btnCancelJob');
        if (job.running) cancelBtn.classList.remove('hidden');
        else cancelBtn.classList.add('hidden');

        ['btnAutoFull', 'btnAutoFix', 'btnAutoEp'].forEach(id => {
          const b = document.getElementById(id);
          if (b) b.disabled = Boolean(job.running);
        });

        const logBox = document.getElementById('jobLogBox');
        if (job.logs && job.logs.length) {
          logBox.innerHTML = job.logs.map(l => `
            <div class="flex items-start justify-between gap-2 px-2.5 py-1.5 rounded-xl border ${l.ok ? 'bg-emerald-50/70 border-emerald-200 text-emerald-900' : 'bg-rose-50 border-rose-200 text-rose-800'}">
              <div class="font-medium">${l.ok ? '✓' : '✕'} ${escapeHtml(l.title)}</div>
              <div class="text-[11px] opacity-90 text-right max-w-[58%] ${l.ok ? 'truncate' : 'break-words font-semibold'}" title="${escapeAttr(l.message)}">${escapeHtml(l.message)}</div>
            </div>
          `).join('');
          logBox.scrollTop = logBox.scrollHeight;
        }

        if (!job.running && job.done && jobPollTimer) {
          clearInterval(jobPollTimer);
          jobPollTimer = null;
        }
      } catch (_) {}
    }


    // ================= NHSO Service Catalog Mapping UI =================
    async function loadCatalogStatus() {
      try {
        const res = await fetch('/api/catalog/status');
        const data = await res.json();
        const badge = document.getElementById('catalogStatusBadge');
        if (data.loaded) {
          const total = (data.counts.pcu_freq || 0) + (data.counts.adp || 0) + (data.counts.tmt_modern || 0) + (data.counts.ttmt_herbal || 0);
          badge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-emerald-100 text-emerald-800';
          badge.textContent = `โหลดครบ ${total.toLocaleString()} รหัส (ADP ${data.counts.adp + data.counts.pcu_freq} | TMT ${data.counts.tmt_modern.toLocaleString()} | สมุนไพร ${data.counts.ttmt_herbal.toLocaleString()})`;
        } else {
          badge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-amber-100 text-amber-800';
          badge.textContent = 'ไม่พบไฟล์ nhso_service_catalog.json.gz ในโฟลเดอร์โปรแกรม';
        }
      } catch (_) {}
    }

    function collectUniqueJhcisItems() {
      const m = new Map();
      (allVisits || []).forEach(v => {
        (v.items || []).forEach(it => {
          const k = (it.drugcode || '').trim();
          if (!k) return;
          if (!m.has(k)) {
            m.set(k, {
              drugcode: k,
              drugname: it.drugname || '',
              drugtype: it.drugtype || '',
              code24: it.code24 || '',
              tmtcode: it.tmtcode || '',
              adpcode: it.adpcode || '',
              icd9: it.icd9 || '',
              count: 0
            });
          }
          m.get(k).count += 1;
        });
      });
      uniqueJhcisItems = Array.from(m.values()).sort((a, b) => b.count - a.count);
      return uniqueJhcisItems;
    }

    async function rematchAllItems() {
      const list = collectUniqueJhcisItems();
      if (!list.length) {
        itemCatalogMap = {};
        renderCatalogMapTable();
        return;
      }
      try {
        const res = await fetch('/api/catalog/match', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ hcode: getCurrentHcode(), items: list })
        });
        if (!res.ok) return;
        const data = await res.json();
        if (data.ok && data.results) {
          itemCatalogMap = data.results;
          renderCatalogMapTable();
          generateSQL();
        }
      } catch (_) {}
    }

    function renderCatalogMapTable() {
      const tbody = document.getElementById('catalogMapBody');
      const sumEl = document.getElementById('catalogMatchSummary');
      if (!uniqueJhcisItems.length) {
        tbody.innerHTML = '<tr><td colspan="9" class="p-4 text-center text-slate-400">ไม่มีรายการยา/บริการใน visitdrug ของช่วงวันที่เลือก</td></tr>';
        sumEl.textContent = '';
        return;
      }
      let matchedCnt = 0;
      tbody.innerHTML = uniqueJhcisItems.map(it => {
        const r = itemCatalogMap[it.drugcode] || {};
        const m = r.match || null;
        if (m) matchedCnt++;
        const conf = r.confidence || 'unmatched';
        const badgeMap = {
          saved: ['bg-emerald-100 text-emerald-800', 'บันทึกแล้ว'],
          exact: ['bg-emerald-100 text-emerald-800', 'ตรงรหัส'],
          high: ['bg-blue-100 text-blue-800', 'แมปอัตโนมัติ'],
          medium: ['bg-amber-100 text-amber-800', 'แนะนำ (เช็กได้)'],
          low: ['bg-rose-100 text-rose-700', 'ยังไม่มั่นใจ'],
          unmatched: ['bg-rose-100 text-rose-700', 'ยังไม่พบ']
        };
        const [bCls, bTxt] = badgeMap[conf] || badgeMap.unmatched;
        const kindBadge = m ? `<span class="px-1.5 py-0.5 rounded bg-indigo-100 text-indigo-800 font-semibold text-[10px] mr-1">${escapeHtml(m.kind || 'ADP')}</span>` : '';
        const origCode = it.code24 || it.tmtcode || it.adpcode || '-';
        return `<tr class="hover:bg-slate-50">
          <td class="p-2 font-mono font-semibold text-slate-700">${escapeHtml(it.drugcode)}</td>
          <td class="p-2 max-w-[200px] truncate" title="${escapeAttr(it.drugname)}">${escapeHtml(it.drugname || '-')}</td>
          <td class="p-2 text-center font-mono">${it.count}</td>
          <td class="p-2 font-mono text-[11px] text-slate-500 max-w-[140px] truncate" title="${escapeAttr(origCode)}">${escapeHtml(origCode)}</td>
          <td class="p-2 font-mono font-bold text-indigo-700">${m ? `${kindBadge}${escapeHtml(m.code)}` : '<span class="text-rose-500">-</span>'}</td>
          <td class="p-2 max-w-[240px] truncate text-slate-700" title="${escapeAttr(m ? m.name : '')}">${m ? escapeHtml(m.name) : '<span class="text-slate-400">คลิก "เลือก/เปลี่ยน" เพื่อจับคู่</span>'}</td>
          <td class="p-2 text-center font-mono">${m ? escapeHtml(m.income || '-') : '-'}</td>
          <td class="p-2 text-center"><span class="px-2 py-0.5 rounded-full text-[10px] font-semibold ${bCls}">${bTxt}</span></td>
          <td class="p-2 text-center">
            <button onclick="openCatalogModal('${escapeAttr(it.drugcode)}')" class="px-2.5 py-0.5 bg-slate-900 hover:bg-slate-700 text-white rounded-lg text-[11px]">เลือก/เปลี่ยน</button>
          </td>
        </tr>`;
      }).join('');
      sumEl.textContent = `แมปได้ ${matchedCnt}/${uniqueJhcisItems.length} รายการ`;
    }

    function openCatalogModal(drugcode) {
      modalTargetItem = drugcode ? uniqueJhcisItems.find(x => x.drugcode === drugcode) : null;
      const modal = document.getElementById('catalogSearchModal');
      const inp = document.getElementById('catalogSearchInput');
      const sub = document.getElementById('catalogModalSub');
      if (modalTargetItem) {
        sub.textContent = `กำลังจับคู่ให้รายการ JHCIS: [${modalTargetItem.drugcode}] ${modalTargetItem.drugname}`;
        inp.value = modalTargetItem.drugname || modalTargetItem.drugcode || '';
      } else {
        sub.textContent = 'ค้นหาได้ทั้งรหัส ADP / TMT / TTMT หรือชื่อยา/บริการภาษาไทยและอังกฤษ';
        inp.value = '';
      }
      modal.classList.remove('hidden');
      modal.classList.add('flex');
      runCatalogSearch();
      setTimeout(() => inp.focus(), 60);
    }

    function closeCatalogModal() {
      const modal = document.getElementById('catalogSearchModal');
      modal.classList.add('hidden');
      modal.classList.remove('flex');
      modalTargetItem = null;
    }

    function debouncedCatalogSearch() {
      if (catalogSearchTimer) clearTimeout(catalogSearchTimer);
      catalogSearchTimer = setTimeout(runCatalogSearch, 220);
    }

    async function runCatalogSearch() {
      const q = document.getElementById('catalogSearchInput').value.trim();
      const scope = document.getElementById('catalogSearchScope').value;
      const tbody = document.getElementById('catalogSearchBody');
      try {
        const res = await fetch('/api/catalog/search', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ hcode: getCurrentHcode(), query: q, scope, limit: 50 })
        });
        const data = await res.json();
        const rows = data.rows || [];
        if (!rows.length) {
          tbody.innerHTML = '<tr><td colspan="7" class="p-6 text-center text-slate-400">ไม่พบรายการที่ตรงกับคำค้นหา</td></tr>';
          return;
        }
        window._lastCatalogSearchRows = rows;
        tbody.innerHTML = rows.map((r, idx) => `
          <tr class="hover:bg-blue-50/60">
            <td class="p-2"><span class="px-1.5 py-0.5 rounded bg-indigo-100 text-indigo-800 font-semibold text-[10px]">${escapeHtml(r.kind)}</span></td>
            <td class="p-2 font-mono font-bold text-blue-700">${escapeHtml(r.code)}</td>
            <td class="p-2 max-w-[360px]" title="${escapeAttr(r.name)}">${escapeHtml(r.name)}</td>
            <td class="p-2 text-center font-mono">${escapeHtml(r.income || '-')}</td>
            <td class="p-2 text-slate-500">${escapeHtml(r.sheet || '')}</td>
            <td class="p-2 text-right font-mono">${r.price ? Number(r.price).toFixed(0) : '-'}</td>
            <td class="p-2 text-center">
              ${modalTargetItem
                ? `<button onclick="pickCatalogMatch(${idx})" class="px-2.5 py-1 bg-emerald-600 hover:bg-emerald-700 text-white rounded-lg text-[11px] font-semibold">เลือกใช้รหัสนี้</button>`
                : `<button onclick="navigator.clipboard.writeText('${escapeAttr(r.code)}')" class="px-2 py-0.5 bg-slate-200 hover:bg-slate-300 rounded-lg text-[11px]">คัดลอก</button>`}
            </td>
          </tr>
        `).join('');
      } catch (e) {
        tbody.innerHTML = `<tr><td colspan="7" class="p-6 text-center text-rose-500">ค้นหาไม่สำเร็จ: ${escapeHtml(e.message)}</td></tr>`;
      }
    }

    async function pickCatalogMatch(idx) {
      if (!modalTargetItem || !window._lastCatalogSearchRows || !window._lastCatalogSearchRows[idx]) return;
      const chosen = window._lastCatalogSearchRows[idx];
      const dcode = modalTargetItem.drugcode;
      itemCatalogMap[dcode] = { confidence: 'saved', score: 1000, match: chosen, suggestions: [chosen] };
      try {
        await fetch('/api/catalog/save-map', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ hcode: getCurrentHcode(), drugcode: dcode, match: chosen })
        });
      } catch (_) {}
      closeCatalogModal();
      renderCatalogMapTable();
      generateSQL();
    }

    // ================= JHCIS Data Fetching & SQL Generation =================
    function toIsoDate(d) { return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`; }
    function formatThaiDate(iso) {
      if (!iso || !iso.includes('-')) return iso || '-';
      const [y, m, d] = iso.split('-');
      return `${d}/${m}/${parseInt(y, 10) + 543}`;
    }
    function setQuickRange(sOff, eOff) {
      const s = new Date(); s.setDate(s.getDate() + sOff);
      const e = new Date(); e.setDate(e.getDate() + eOff);
      document.getElementById('start_date').value = toIsoDate(s);
      document.getElementById('end_date').value = toIsoDate(e);
      fetchVisits();
    }
    function setThisMonth() {
      const now = new Date();
      document.getElementById('start_date').value = toIsoDate(new Date(now.getFullYear(), now.getMonth(), 1));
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
      el.classList.remove('hidden', 'text-emerald-600', 'text-rose-600');
      el.classList.add(ok ? 'text-emerald-600' : 'text-rose-600');
      el.textContent = msg;
      badge.className = ok ? 'px-2.5 py-1 rounded-full text-xs font-medium bg-emerald-100 text-emerald-700' : 'px-2.5 py-1 rounded-full text-xs font-medium bg-rose-100 text-rose-700';
      badge.textContent = ok ? 'JHCIS: เชื่อมต่อแล้ว' : 'JHCIS: ไม่สำเร็จ';
    }
    function syncDetectedHcode(hcode) {
      if (!hcode) return;
      const el = document.getElementById('ehp_hcode');
      if (!el.value.trim()) { el.value = hcode; saveSettings(true); }
      if (!document.getElementById('lic_hcode').value.trim()) document.getElementById('lic_hcode').value = hcode;
    }

    async function testConnection() {
      saveSettings(true);
      const res = await fetch('/api/test', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ ...getDbPayload(), hcode: getCurrentHcode() })
      });
      const data = await res.json();
      if (res.status === 403) { showConnStatus(false, data.message || 'ยังไม่ได้รับอนุมัติ'); refreshLicenseCheck(false); return; }
      if (data.ok && data.hcode) { syncDetectedHcode(data.hcode); generateSQL(); refreshLicenseCheck(false); }
      showConnStatus(data.ok, data.message);
    }

    async function fetchVisits() {
      saveSettings(true);
      const btn = document.getElementById('btnFetch');
      btn.disabled = true; btn.textContent = 'กำลังดึงข้อมูล...'; doneStepMap = {}; const stInp = document.getElementById('ehp_start_step'); if (stInp) stInp.value = '1';
      let sDate = document.getElementById('start_date').value;
      let eDate = document.getElementById('end_date').value || sDate;
      if (sDate && eDate && sDate > eDate) { [sDate, eDate] = [eDate, sDate]; document.getElementById('start_date').value = sDate; document.getElementById('end_date').value = eDate; }
      try {
        const res = await fetch('/api/visits', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ ...getDbPayload(), hcode: getCurrentHcode(), start_date: sDate, end_date: eDate })
        });
        const data = await res.json();
        if (res.status === 403) { showConnStatus(false, data.message || 'ยังไม่ได้รับอนุมัติ'); refreshLicenseCheck(false); return; }
        if (!data.ok) { showConnStatus(false, data.message); return; }
        if (data.hcode) { syncDetectedHcode(data.hcode); refreshLicenseCheck(false); }
        allVisits = data.rows;
        existingInEhpSet = new Set();
        checkedMap = {}; allVisits.forEach(r => { checkedMap[r.visit_key] = true; });
        const epCount = allVisits.filter(r => r.auth_code).length;
        const dayCount = new Set(allVisits.map(r => r.vstdate)).size;
        showConnStatus(true, `ดึงข้อมูลสำเร็จ ${allVisits.length} Visit (${dayCount} วัน | มีเลข EP ${epCount} รายการ)`);
        document.getElementById('checkAll').checked = true;
        applyFiltersAndRender();
        rematchAllItems();
      } catch (e) { showConnStatus(false, 'Error: ' + e.message); }
      finally { btn.disabled = false; btn.textContent = 'ดึงข้อมูลผู้มารับบริการ'; }
    }

    async function skipExistingInEhp() {
      if (!allVisits.length) {
        alert('กรุณากด "ดึงข้อมูลผู้มารับบริการ" จาก JHCIS ก่อนครับ');
        return;
      }
      saveSettings(true);
      const btn = document.getElementById('btnDeltaSync');
      if (btn) { btn.disabled = true; btn.textContent = 'กำลังเช็กเคสใน EHP...'; }
      try {
        const sDate = document.getElementById('start_date').value;
        const eDate = document.getElementById('end_date').value || sDate;
        const res = await fetch('/api/ehp/existing-visits', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            hcode: getCurrentHcode(),
            start_date: sDate,
            end_date: eDate,
            cid_password: document.getElementById('ehp_cid_pass').value.trim()
          })
        });
        const data = await res.json();
        if (!data.ok) {
          alert(data.message || 'เช็กเคสใน EHP ไม่สำเร็จ');
          return;
        }
        existingInEhpSet = new Set(data.existing_keys || []);
        const ovDate = document.getElementById('ehp_override_date').value.trim();
        let skipped = 0, remaining = 0;
        allVisits.forEach(v => {
          const eff = ovDate || v.vstdate;
          const k = `${eff}_${v.cid}`;
          if (existingInEhpSet.has(k)) {
            checkedMap[v.visit_key] = false;
            skipped += 1;
          } else {
            checkedMap[v.visit_key] = true;
            remaining += 1;
          }
        });
        renderTable();
        generateSQL();
        showConnStatus(true, `Delta Sync: ข้ามเคสที่มีใน EHP แล้ว ${skipped} รายการ → เหลือต้องนำเข้าใหม่ ${remaining} รายการ`);
      } catch (e) {
        alert('เช็กเคสใน EHP ไม่สำเร็จ: ' + e.message);
      } finally {
        if (btn) { btn.disabled = false; btn.textContent = 'ข้ามเคสที่มีใน EHP แล้ว (Delta)'; }
      }
    }

    function evaluateVisitPreFlight(v) {
      const blockers = [];
      const autoNotes = [];
      if (!v.auth_code) blockers.push('ขาด EP (เสี่ยง S137)');
      else if (!String(v.auth_code).toUpperCase().startsWith('EP')) blockers.push('ไม่ใช่เลขปิดสิทธิ์ EP');
      if (!v.pdx) blockers.push('ขาด ICD-10 (ติด Diag)');
      if (!(v.chwpart && v.amppart && v.tmbpart)) autoNotes.push('เติมพื้นที่หลัก');
      if (!(v.items && v.items.length)) autoNotes.push('เติมค่าบริการ OPD');
      return {
        ready: blockers.length === 0,
        blockers,
        autoNotes
      };
    }

    function applyFiltersAndRender() {
      const onlyEP = document.getElementById('filterOnlyEP').checked;
      const readyOnlyEl = document.getElementById('filterReadyOnly');
      const readyOnly = readyOnlyEl ? readyOnlyEl.checked : false;
      const allowMulti = document.getElementById('allowMultiVisit').checked;
      let list = allVisits.slice();
      if (onlyEP) list = list.filter(v => v.auth_code && v.auth_code.toUpperCase().startsWith('EP'));
      if (readyOnly) list = list.filter(v => evaluateVisitPreFlight(v).ready);
      if (!allowMulti) {
        const best = new Map();
        for (const v of list) {
          const k = `${v.vstdate}_${v.cid}`, prev = best.get(k);
          if (!prev || (!prev.auth_code && v.auth_code) || (Boolean(prev.auth_code) === Boolean(v.auth_code) && v.visitno > prev.visitno)) best.set(k, v);
        }
        visibleVisits = Array.from(best.values());
      } else visibleVisits = list;
      renderTable(); generateSQL();
    }

    function renderTable() {
      const tbody = document.getElementById('patientBody');
      if (!visibleVisits.length) {
        tbody.innerHTML = '<tr><td colspan="14" class="p-6 text-center text-slate-400">ไม่พบรายการตามเงื่อนไขที่เลือก</td></tr>';
        updateCount(); return;
      }
      tbody.innerHTML = visibleVisits.map((v) => {
        const bp = (v.bps !== null && v.bpd !== null) ? `${v.bps}/${v.bpd}` : '-';
        const secDx = (v.sec_dx || []).map(d => d.icd10).join(', ') || '-';
        const itemCount = (v.items || []).length;
        const isChecked = checkedMap[v.visit_key] !== false;
        const epBadge = v.auth_code ? `<span class="px-1.5 py-0.5 rounded bg-emerald-100 text-emerald-800 font-semibold">${v.auth_code}</span>` : `<span class="text-slate-400">-</span>`;
        const pf = evaluateVisitPreFlight(v);
        const inEhp = existingInEhpSet.has(`${v.vstdate}_${v.cid}`);
        const ehpDoneTag = inEhp ? `<span class="px-1.5 py-0.5 rounded bg-slate-200 text-slate-700 font-semibold text-[10px] mr-1">เข้า EHP แล้ว</span>` : '';
        const pfBadges = ehpDoneTag + (pf.ready
          ? `<span class="px-2 py-0.5 rounded-full bg-emerald-100 text-emerald-800 font-semibold text-[10px]">พร้อมส่ง ✓</span>` +
            (pf.autoNotes.length ? ` <span class="px-1.5 py-0.5 rounded bg-blue-50 text-blue-700 text-[10px]">${escapeHtml(pf.autoNotes.join(', '))}</span>` : '')
          : pf.blockers.map(b => `<span class="px-1.5 py-0.5 rounded bg-rose-100 text-rose-700 font-semibold text-[10px] mr-1">${escapeHtml(b)}</span>`).join(''));
        return `<tr class="hover:bg-slate-50 ${pf.ready ? '' : 'bg-rose-50/30'}">
          <td class="p-2 text-center"><input type="checkbox" ${isChecked ? 'checked' : ''} onchange="toggleRow('${v.visit_key}', this.checked)" class="rounded" /></td>
          <td class="p-2 font-mono">${formatThaiDate(v.vstdate)}</td>
          <td class="p-2 font-mono">${v.vsttime}</td>
          <td class="p-2 font-mono">${v.cid}</td>
          <td class="p-2 font-medium">${escapeHtml(v.fullname)}</td>
          <td class="p-2 font-mono">${epBadge}</td>
          <td class="p-2 font-mono text-slate-600">${escapeHtml(v.rightcode || '-')} / ${escapeHtml(v.rightno || '-')}</td>
          <td class="p-2 max-w-[160px] truncate" title="${escapeAttr(v.symptoms)}">${escapeHtml(v.symptoms || '-')}</td>
          <td class="p-2 font-mono">${bp}</td>
          <td class="p-2 font-mono font-semibold text-blue-700">${v.pdx || '-'}</td>
          <td class="p-2 font-mono text-slate-500">${secDx}</td>
          <td class="p-2 text-right font-mono text-slate-600">${itemCount}</td>
          <td class="p-2 text-right font-mono">${Number(v.income || 0).toFixed(0)}</td>
          <td class="p-2">${pfBadges}</td>
        </tr>`;
      }).join('');
      updateCount();
    }

    function escapeAttr(s) { return String(s || '').replace(/"/g, '&quot;'); }
    function escapeHtml(t) { return String(t || '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;'); }
    function toggleRow(k, c) { checkedMap[k] = c; updateCount(); generateSQL(); }
    function toggleAll(c) { visibleVisits.forEach(v => { checkedMap[v.visit_key] = c; }); renderTable(); generateSQL(); }
    function updateCount() {
      const sel = visibleVisits.filter(v => checkedMap[v.visit_key] !== false);
      const readyCnt = sel.filter(v => evaluateVisitPreFlight(v).ready).length;
      const issueCnt = sel.length - readyCnt;
      document.getElementById('summaryCount').textContent = `แสดง ${visibleVisits.length} | เลือก ${sel.length} (พร้อมส่ง ${readyCnt} | ขาดข้อมูล ${issueCnt})`;
    }

    function downloadCSVFile(filename, headers, rows) {
      const esc = (v) => `"${String(v === null || v === undefined ? '' : v).replace(/"/g, '""')}"`;
      const lines = [headers.map(esc).join(',')].concat(rows.map(r => r.map(esc).join(',')));
      const blob = new Blob(['\uFEFF' + lines.join('\r\n')], { type: 'text/csv;charset=utf-8;' });
      const a = document.createElement('a');
      a.href = URL.createObjectURL(blob);
      a.download = filename;
      a.click();
    }

    function exportPreFlightIssuesCSV() {
      const issues = visibleVisits
        .map(v => ({ v, pf: evaluateVisitPreFlight(v) }))
        .filter(x => !x.pf.ready);
      if (!issues.length) {
        alert('เยี่ยมเลย! ไม่มีเคสที่ขาดข้อมูลต้นทาง (EP / ICD-10) ในรายการที่แสดง');
        return;
      }
      downloadCSVFile(
        `jhcis_missing_data_${document.getElementById('start_date').value}.csv`,
        ['วันที่รับบริการ', 'เวลา', 'CID', 'ชื่อ-สกุล', 'สิทธิ', 'เลข EP', 'Primary Dx', 'ปัญหาที่พบ', 'คำแนะนำ'],
        issues.map(({ v, pf }) => [
          formatThaiDate(v.vstdate),
          v.vsttime,
          "'" + (v.cid || ''),
          v.fullname,
          v.rightcode || '-',
          v.auth_code || 'ไม่มี',
          v.pdx || 'ไม่มี',
          pf.blockers.join(', '),
          'แก้ไขข้อมูลต้นทางใน JHCIS แล้วดึงข้อมูลใหม่'
        ])
      );
    }

    // ================= Step 5: FDH Error Scanner & 1-Click Auto-Repair =================
    async function openFdhPortalTab() {
      if (!currentStep5Enabled) { alert('ฟังก์ชันส่วนที่ 5 สำหรับหน่วยบริการแพ็กเกจรายปีเท่านั้น กรุณาติดต่อผู้ดูแลระบบเพื่อเปิดสิทธิ์'); return; }
      const btn = document.getElementById('btnOpenFdh');
      const badge = document.getElementById('fdhErrSummaryBadge');
      btn.disabled = true; btn.textContent = 'กำลังเปิด FDH...';
      try {
        const res = await fetch('/api/fdh/open', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ hcode: getCurrentHcode() })
        });
        const data = await res.json();
        badge.className = data.ok
          ? 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-blue-100 text-blue-800'
          : 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-rose-100 text-rose-700';
        badge.textContent = data.message || 'เปิดหน้าเว็บ FDH แล้ว';
      } catch (e) {
        badge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-rose-100 text-rose-700';
        badge.textContent = 'เปิดเว็บ FDH ไม่สำเร็จ: ' + e.message;
      } finally {
        btn.disabled = false; btn.textContent = 'เปิดเว็บ FDH';
      }
    }

    async function scanFdhPortalApi() {
      if (!currentStep5Enabled) { alert('ฟังก์ชันส่วนที่ 5 สำหรับหน่วยบริการแพ็กเกจรายปีเท่านั้น กรุณาติดต่อผู้ดูแลระบบเพื่อเปิดสิทธิ์'); return; }
      saveSettings(true);
      const btn = document.getElementById('btnScanFdhPortal');
      const badge = document.getElementById('fdhErrSummaryBadge');
      btn.disabled = true; btn.textContent = 'กำลังดึง API จาก FDH...';
      badge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-blue-100 text-blue-800';
      badge.textContent = 'กำลังยิง API ดึงผลเคลมและรหัส Error จริงจาก fdh.moph.go.th...';
      try {
        const sDate = document.getElementById('start_date').value;
        const eDate = document.getElementById('end_date').value || sDate;
        const filterDate = document.getElementById('fdhFilterDate') ? document.getElementById('fdhFilterDate').checked : true;
        const sentOnly = document.getElementById('fdhSentOnly') ? document.getElementById('fdhSentOnly').checked : true;
        const res = await fetch('/api/fdh/scan-portal', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            hcode: getCurrentHcode(),
            start_date: sDate,
            end_date: eDate,
            filter_by_date: filterDate,
            sent_only: sentOnly
          })
        });
        const data = await res.json();
        if (!data.ok) {
          badge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-rose-100 text-rose-700';
          badge.textContent = data.message || 'ดึงข้อมูลจาก FDH ไม่สำเร็จ';
          return;
        }
        fdhErrorData = data;
        fdhErrFilterMode = 'all';
        fdhErrFilterCode = '';
        renderFdhErrorsPanel();
      } catch (e) {
        badge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-rose-100 text-rose-700';
        badge.textContent = 'ดึงข้อมูลจาก FDH ไม่สำเร็จ: ' + e.message;
      } finally {
        btn.disabled = false; btn.textContent = 'เช็กผลเคลมจริงจาก FDH (API)';
      }
    }

    async function scanFdhErrors() {
      if (!currentStep5Enabled) { alert('ฟังก์ชันส่วนที่ 5 สำหรับหน่วยบริการแพ็กเกจรายปีเท่านั้น กรุณาติดต่อผู้ดูแลระบบเพื่อเปิดสิทธิ์'); return; }
      saveSettings(true);
      const btn = document.getElementById('btnScanFdhErrors');
      const badge = document.getElementById('fdhErrSummaryBadge');
      btn.disabled = true; btn.textContent = 'กำลังสแกน EHP...';
      badge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-blue-100 text-blue-800';
      badge.textContent = 'กำลังดึงผลตีกลับจากตาราง fdh_fee_schedule...';
      try {
        const sDate = document.getElementById('start_date').value;
        const eDate = document.getElementById('end_date').value || sDate;
        const res = await fetch('/api/ehp/scan-errors', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            hcode: getCurrentHcode(),
            start_date: sDate,
            end_date: eDate,
            cid_password: document.getElementById('ehp_cid_pass').value.trim(),
            sent_only: document.getElementById('fdhSentOnly') ? document.getElementById('fdhSentOnly').checked : true
          })
        });
        const data = await res.json();
        if (!data.ok) {
          badge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-rose-100 text-rose-700';
          badge.textContent = data.message || 'สแกนไม่สำเร็จ';
          return;
        }
        fdhErrorData = data;
        fdhErrFilterMode = 'all';
        fdhErrFilterCode = '';
        renderFdhErrorsPanel();
      } catch (e) {
        badge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-rose-100 text-rose-700';
        badge.textContent = 'สแกนไม่สำเร็จ: ' + e.message;
      } finally {
        btn.disabled = false; btn.textContent = 'สแกนจากฐาน EHP';
      }
    }

    function setFdhErrFilter(mode) {
      fdhErrFilterMode = mode;
      fdhErrFilterCode = '';
      ['all', 'auto', 'source'].forEach(m => {
        const b = document.getElementById('fdhFlt_' + m);
        if (!b) return;
        b.className = m === mode
          ? 'px-2.5 py-1 rounded-lg bg-slate-900 text-white font-medium'
          : 'px-2.5 py-1 rounded-lg bg-white border text-slate-700 font-medium';
      });
      renderFdhErrorsPanel();
    }

    function toggleFdhCodeChip(code) {
      fdhErrFilterCode = (fdhErrFilterCode === code) ? '' : code;
      renderFdhErrorsPanel();
    }

    function renderFdhErrorsPanel() {
      const badge = document.getElementById('fdhErrSummaryBadge');
      const filterBar = document.getElementById('fdhErrFilterBar');
      const chipsEl = document.getElementById('fdhErrCodeChips');
      const tbody = document.getElementById('fdhErrBody');
      const btnRepair = document.getElementById('btnRepairScannedErrors');
      const btnExport = document.getElementById('btnExportFdhErrors');

      if (!fdhErrorData) return;
      const rows = fdhErrorData.rows || [];
      if (!rows.length) {
        badge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-emerald-100 text-emerald-800';
        badge.textContent = fdhErrorData.message;
        filterBar.classList.add('hidden');
        btnRepair.classList.add('hidden');
        btnExport.classList.add('hidden');
        tbody.innerHTML = '<tr><td colspan="8" class="p-6 text-center text-emerald-700 font-medium">ไม่พบเคส Error หรือตีกลับในช่วงวันที่เลือก (ข้อมูลสะอาดพร้อมส่ง/ผ่านแล้ว)</td></tr>';
        return;
      }

      badge.className = 'px-2.5 py-0.5 rounded-full text-[11px] font-semibold bg-amber-100 text-amber-900';
      badge.textContent = fdhErrorData.message;
      filterBar.classList.remove('hidden');
      filterBar.classList.add('flex');
      btnExport.classList.remove('hidden');
      if (fdhErrorData.auto_fix_count > 0) btnRepair.classList.remove('hidden');
      else btnRepair.classList.add('hidden');

      chipsEl.innerHTML = '<span class="text-slate-500 font-medium mr-1">สรุปรหัส Error:</span>' +
        (fdhErrorData.code_summary || []).map(item => {
          const active = fdhErrFilterCode === item.code;
          return `<button onclick="toggleFdhCodeChip('${escapeAttr(item.code)}')" class="px-2 py-0.5 rounded-full font-mono text-[11px] font-semibold border ${active ? 'bg-rose-600 text-white border-rose-600' : 'bg-white text-rose-700 border-rose-200 hover:bg-rose-50'}">${escapeHtml(item.code)} (${item.count})</button>`;
        }).join('');

      const filtered = rows.filter(r => {
        if (fdhErrFilterCode && !(r.codes || []).includes(fdhErrFilterCode)) return false;
        if (fdhErrFilterMode === 'auto') return r.fix_type === 'auto_fix' || r.fix_type === 'adp_only_fix' || r.fix_type === 'mixed_fix';
        if (fdhErrFilterMode === 'source') return r.fix_type === 'source_fix' || r.fix_type === 'mixed_fix';
        return true;
      });

      if (!filtered.length) {
        tbody.innerHTML = '<tr><td colspan="8" class="p-5 text-center text-slate-400">ไม่มีรายการตรงตามตัวกรองที่เลือก</td></tr>';
        return;
      }

      tbody.innerHTML = filtered.map(r => {
        const typeBadge = r.fix_type === 'auto_fix'
          ? '<span class="px-2 py-0.5 rounded-full bg-emerald-100 text-emerald-800 font-semibold text-[10px]">โปรแกรมแก้ได้</span>'
          : (r.fix_type === 'adp_only_fix'
            ? '<span class="px-2 py-0.5 rounded-full bg-blue-100 text-blue-800 font-semibold text-[10px]">แก้ได้ (โหมดข้ามยา 03)</span>'
            : (r.fix_type === 'mixed_fix'
              ? '<span class="px-2 py-0.5 rounded-full bg-amber-100 text-amber-800 font-semibold text-[10px]">แก้บางส่วน+ต้นทาง</span>'
              : '<span class="px-2 py-0.5 rounded-full bg-rose-100 text-rose-700 font-semibold text-[10px]">แก้ต้นทาง/กองทุน</span>'));
        const codeTags = (r.codes || []).map(c => `<span class="px-1.5 py-0.5 rounded bg-rose-100 text-rose-800 font-mono font-bold text-[10px] mr-1">${escapeHtml(c)}</span>`).join('');
        return `<tr class="hover:bg-slate-50 align-top">
          <td class="p-2 font-mono whitespace-nowrap">${formatThaiDate(r.vstdate)}</td>
          <td class="p-2 font-mono whitespace-nowrap">${escapeHtml(r.vn)}</td>
          <td class="p-2 font-mono whitespace-nowrap">${escapeHtml(r.hn)}</td>
          <td class="p-2 font-medium whitespace-nowrap">${escapeHtml(r.fullname || '-')}</td>
          <td class="p-2 font-mono whitespace-nowrap text-slate-600">${escapeHtml(r.fdh_st || r.send_st || '-')}</td>
          <td class="p-2 whitespace-nowrap">${codeTags}</td>
          <td class="p-2 text-slate-700 max-w-[300px] break-words">${escapeHtml(r.reason)}</td>
          <td class="p-2 max-w-[260px]">
            <div class="mb-1">${typeBadge}</div>
            <div class="text-[11px] text-slate-600">${escapeHtml(r.advice)}</div>
          </td>
        </tr>`;
      }).join('');
    }

    async function autoRepairScannedErrors() {
      if (!currentStep5Enabled) { alert('ฟังก์ชันส่วนที่ 5 สำหรับหน่วยบริการแพ็กเกจรายปีเท่านั้น กรุณาติดต่อผู้ดูแลระบบเพื่อเปิดสิทธิ์'); return; }
      if (!fdhErrorData || !fdhErrorData.rows || !fdhErrorData.rows.length) {
        alert('กรุณากด "สแกนเคส Error จาก EHP" ก่อนครับ');
        return;
      }
      if (fdhErrorData.has_l208 && document.getElementById('ehp_charge_mode').value === 'auto') {
        const useAdpOnly = confirm(
          'ตรวจพบ Error L208 (ค่ายาหมวด 03 ยังไม่ได้รับอนุมัติใน Drug Catalog สปสช.)\n\n' +
          'ต้องการให้โปรแกรมสลับเป็นโหมด "เฉพาะบริการ/หัตถการ (ADP) ข้ามค่ายา 03" เพื่อซ่อมให้ผ่านทันทีหรือไม่?\n' +
          '(กด ตกลง = สลับเป็นโหมดข้ามยา 03 แล้วซ่อม | กด ยกเลิก = คงโหมดเดิมแล้วซ่อมเฉพาะ Error อื่น)'
        );
        if (useAdpOnly) {
          document.getElementById('ehp_charge_mode').value = 'adp_only';
          saveSettings(true);
          generateSQL();
        }
      }
      await runAutoBatch('fix_13f');
    }

    function exportFdhErrorsCSV() {
      if (!currentStep5Enabled) { alert('ฟังก์ชันส่วนที่ 5 สำหรับหน่วยบริการแพ็กเกจรายปีเท่านั้น กรุณาติดต่อผู้ดูแลระบบเพื่อเปิดสิทธิ์'); return; }
      if (!fdhErrorData || !fdhErrorData.rows || !fdhErrorData.rows.length) return;
      const typeLabel = {
        auto_fix: 'โปรแกรมซ่อมได้อัตโนมัติ',
        adp_only_fix: 'โปรแกรมซ่อมได้ (โหมดข้ามยา 03)',
        mixed_fix: 'ซ่อมบางส่วน + แก้ต้นทาง',
        source_fix: 'ต้องแก้ต้นทาง (JHCIS / เงื่อนไขกองทุน)'
      };
      downloadCSVFile(
        `fdh_errors_${fdhErrorData.start_date}_to_${fdhErrorData.end_date}.csv`,
        ['วันที่รับบริการ', 'VN (SEQ)', 'HN', 'CID', 'ชื่อ-สกุล', 'สถานะ EHP', 'รหัส Error', 'ประเภทการแก้ไข', 'เหตุผลจาก สปสช./EHP', 'คำแนะนำ'],
        fdhErrorData.rows.map(r => [
          formatThaiDate(r.vstdate),
          "'" + r.vn,
          "'" + r.hn,
          "'" + (r.cid || ''),
          r.fullname,
          r.fdh_st || r.send_st || '-',
          (r.codes || []).join(', '),
          typeLabel[r.fix_type] || r.fix_type,
          r.reason,
          r.advice
        ])
      );
    }
    function sanitizeSqlText(val) {
      return String(val === null || val === undefined ? '' : val)
        .replace(/[\r\n\t\u0000]+/g, ' ')
        .replace(/[\\'"]/g, '')
        .replace(/\s+/g, ' ')
        .trim();
    }
    function qStr(val) {
      const s = sanitizeSqlText(val);
      return s === '' ? 'NULL' : `'${s}'`;
    }
    function qStrOrEmpty(val) {
      return `'${sanitizeSqlText(val)}'`;
    }
    function qNum(val, fallback = 'NULL') { return (val === null || val === undefined || val === '' || isNaN(Number(val))) ? fallback : String(Number(val)); }
    function makeVN(targetDate, vsttime) {
      const [y, m, d] = targetDate.split('-');
      return `${String((parseInt(y, 10) + 543) % 100).padStart(2, '0')}${m}${d}${vsttime.replace(/:/g, '')}`;
    }

    function buildOvstSrcCTE(selected, cfg, dayCounter) {
      return selected.map((v) => {
        const effDate = cfg.overrideDate || v.vstdate;
        dayCounter[effDate] = (dayCounter[effDate] || 0) + 1;
        const vn = makeVN(effDate, v.vsttime);
        const ovstost = cfg.ovstostMode === 'auto' ? (v.pdx ? '01' : '00') : cfg.ovstostMode;
        const visitType = cfg.visitTypeMode === 'auto' ? v.auto_visit_type : cfg.visitTypeMode;
        return `  SELECT ${dayCounter[effDate]} AS day_rn, ${qStr(vn)} AS vn, ${qStr(v.cid)} AS cid, ${qStr(effDate)} AS vstdate, ${qStr(v.vsttime)} AS vsttime, ${qStr(ovstost)} AS ovstost, ${qStr(visitType)} AS visit_type, ${qStr(v.rightcode)} AS rightcode, ${qStr(v.inscl_hint)} AS inscl_hint, ${qStr(v.rightno)} AS rightno, ${qStr(v.hosmain)} AS hospmain, ${qStr(v.hossub)} AS hospsub, ${qStr(v.auth_code)} AS auth_code`;
      }).join('\n  UNION ALL\n');
    }

    function buildOpdscreenSrcCTE(selected, cfg) {
      return selected.map((v) => {
        const effDate = cfg.overrideDate || v.vstdate;
        const vn = makeVN(effDate, v.vsttime);
        const cc = v.symptoms || cfg.defaultCC || '';
        return `  SELECT ${qStr(vn)} AS vn, ${qStr(cc)} AS cc, ${qStr(v.diagnote)} AS pe, ${qNum(v.bps)} AS bps, ${qNum(v.bpd)} AS bpd, ${qNum(v.temperature)} AS temperature, ${qNum(v.bw)} AS bw, ${qNum(v.height)} AS height, ${qNum(v.pulse)} AS pulse, ${qNum(v.rr)} AS rr, ${qNum(v.waist)} AS waist`;
      }).join('\n  UNION ALL\n');
    }

    function buildVnStatSrcCTE(selected, cfg) {
      return selected.map((v) => {
        const effDate = cfg.overrideDate || v.vstdate;
        const vn = makeVN(effDate, v.vsttime);
        const sec = (v.sec_dx || []).map(d => d.icd10);
        return `  SELECT ${qStr(vn)} AS vn, ${qStr(v.pdx)} AS pdx, ${qStr(sec[0])} AS dx0, ${qStr(sec[1])} AS dx1, ${qStr(sec[2])} AS dx2, ${qStr(sec[3])} AS dx3, ${qStr(sec[4])} AS dx4, ${qStr(sec[5])} AS dx5, ${qNum(v.income, '0')} AS income, ${qNum(v.paid_money, '0')} AS paid_money, ${qNum(v.rcpt_money, '0')} AS rcpt_money`;
      }).join('\n  UNION ALL\n');
    }

    function buildPatientAddrSteps(selected, chunkSize = 200) {
      const addrMap = new Map();
      (selected || []).forEach(v => {
        if (v.cid && v.chwpart && v.amppart && v.tmbpart && !addrMap.has(v.cid)) {
          addrMap.set(v.cid, {
            cid: v.cid,
            chw: v.chwpart,
            amp: v.amppart,
            tmb: v.tmbpart,
            moo: v.moopart || '',
            addr: (v.addrpart || '').slice(0, 50)
          });
        }
      });
      if (!addrMap.size) return [];
      const allList = Array.from(addrMap.values());
      const CHUNK = Math.max(25, chunkSize || 200);
      const totalBatches = Math.ceil(allList.length / CHUNK);
      const out = [];
      for (let i = 0; i < allList.length; i += CHUNK) {
        const list = allList.slice(i, i + CHUNK);
        const batchNo = Math.floor(i / CHUNK) + 1;
        const cids = list.map(a => qStr(a.cid)).join(', ');
        const chwCases = list.map(a => `WHEN ${qStr(a.cid)} THEN ${qStr(a.chw)}`).join(' ');
        const ampCases = list.map(a => `WHEN ${qStr(a.cid)} THEN ${qStr(a.amp)}`).join(' ');
        const tmbCases = list.map(a => `WHEN ${qStr(a.cid)} THEN ${qStr(a.tmb)}`).join(' ');
        const mooEntries = list.filter(a => a.moo);
        const addrEntries = list.filter(a => a.addr);
        const mooExpr = mooEntries.length
          ? `IF(IFNULL(TRIM(moopart), '') = '', CASE cid ${mooEntries.map(a => `WHEN ${qStr(a.cid)} THEN ${qStr(a.moo)}`).join(' ')} ELSE moopart END, TRIM(moopart))`
          : `TRIM(IFNULL(moopart, ''))`;
        const addrExpr = addrEntries.length
          ? `IF(IFNULL(TRIM(addrpart), '') = '', CASE cid ${addrEntries.map(a => `WHEN ${qStr(a.cid)} THEN ${qStr(a.addr)}`).join(' ')} ELSE addrpart END, addrpart)`
          : `addrpart`;
        out.push({
          label: totalBatches > 1
            ? `ซ่อมที่อยู่ผู้ป่วย 6 หลักใน patient จาก JHCIS (กัน F103 ชุด ${batchNo}/${totalBatches})`
            : `ซ่อมที่อยู่ผู้ป่วย 6 หลักใน patient จาก JHCIS (กัน F103)`,
          sql: `UPDATE patient
SET chwpart = IF(TRIM(IFNULL(chwpart, '')) REGEXP '^[0-9]{2}$' AND TRIM(chwpart) != '00', TRIM(chwpart), CASE cid ${chwCases} ELSE chwpart END),
    amppart = IF(TRIM(IFNULL(amppart, '')) REGEXP '^[0-9]{2}$' AND TRIM(amppart) != '00', TRIM(amppart), CASE cid ${ampCases} ELSE amppart END),
    tmbpart = IF(TRIM(IFNULL(tmbpart, '')) REGEXP '^[0-9]{2}$' AND TRIM(tmbpart) != '00', TRIM(tmbpart), CASE cid ${tmbCases} ELSE tmbpart END),
    moopart = ${mooExpr},
    addrpart = ${addrExpr}
WHERE cid IN (${cids});`
        });
      }
      return out;
    }

    function getFacilityDefaultAddr(visits) {
      const counts = new Map();
      (visits || []).forEach(v => {
        if (v.chwpart && v.amppart && v.tmbpart && v.chwpart !== '00' && v.amppart !== '00' && v.tmbpart !== '00') {
          const k = `${v.chwpart}|${v.amppart}|${v.tmbpart}`;
          counts.set(k, (counts.get(k) || 0) + 1);
        }
      });
      let best = null, bestCnt = 0;
      counts.forEach((cnt, k) => {
        if (cnt > bestCnt) { bestCnt = cnt; best = k; }
      });
      if (!best) return null;
      const [chw, amp, tmb] = best.split('|');
      return { chw, amp, tmb };
    }

    function generateSQL() {
      const selected = visibleVisits.filter(v => checkedMap[v.visit_key] !== false);
      const spCfg = getSpeedConfig();
      const overrideDate = document.getElementById('ehp_override_date').value.trim();
      const sDateInput = document.getElementById('start_date').value;
      const eDateInput = document.getElementById('end_date').value || sDateInput;
      const allowMulti = document.getElementById('allowMultiVisit').checked;
      let minDate = overrideDate || sDateInput, maxDate = overrideDate || eDateInput;
      if (selected.length && !overrideDate) {
        const effDates = selected.map(v => v.vstdate).sort();
        minDate = effDates[0]; maxDate = effDates[effDates.length - 1];
      }
      const cfg = {
        overrideDate, minDate, maxDate,
        hcode: document.getElementById('ehp_hcode').value.trim(),
        spclty: (document.getElementById('ehp_spclty').value.trim().split(/\s+/)[0]) || '98',
        mainDep: document.getElementById('ehp_main_dep').value.trim() || '004',
        curDep: document.getElementById('ehp_cur_dep').value.trim() || '004',
        priority: parseInt(document.getElementById('ehp_priority').value, 10) || 0,
        doctor: document.getElementById('ehp_doctor').value.trim(),
        staff: document.getElementById('ehp_staff').value.trim(),
        hospDepId: document.getElementById('ehp_hosp_dep_id').value.trim(),
        pttypeCheck: document.getElementById('ehp_pttype_check').value || 'Y',
        ovstostMode: document.getElementById('ehp_ovstost').value,
        visitTypeMode: document.getElementById('ehp_visit_type').value,
        pttypeMode: document.getElementById('ehp_pttype_mode').value,
        pttypeVal: document.getElementById('ehp_pttype_val').value.trim() || '99',
        claimType: document.getElementById('ehp_claim_type').value.trim() || 'PG0060001',
        defaultCC: document.getElementById('ehp_default_cc').value.trim(),
        defaultIcode: document.getElementById('ehp_default_icode').value.trim(),
        defaultPrice: parseFloat(document.getElementById('ehp_default_price').value) || 0,
        chargeMode: document.getElementById('ehp_charge_mode').value || 'auto',
        drugTmtCol: (document.getElementById('ehp_drug_tmt_col') ? document.getElementById('ehp_drug_tmt_col').value.trim() : ''),
        incOvstDiag: document.getElementById('inc_ovstdiag').checked,
        incOpitemrece: document.getElementById('inc_opitemrece').checked,
        incVisitPttype: document.getElementById('inc_visit_pttype').checked,
        incNhsoAgent: document.getElementById('inc_nhso_agent').checked,
        incNhsoConfirm: document.getElementById('inc_nhso_confirm').checked
      };

      const fallbackDocExpr = `(SELECT code FROM doctor WHERE active = 'Y' ORDER BY (IFNULL(TRIM(cid), '') != '' AND IFNULL(TRIM(licenseno), '') != '') DESC, (IFNULL(TRIM(cid), '') != '') DESC, code ASC LIMIT 1)`;
      const doctorLookupSQL = cfg.doctor
        ? `SELECT COALESCE((SELECT code FROM doctor WHERE (code = ${qStrOrEmpty(cfg.doctor)} OR licenseno = ${qStrOrEmpty(cfg.doctor)} OR cid = ${qStrOrEmpty(cfg.doctor)} OR name LIKE ${qStrOrEmpty('%' + cfg.doctor + '%')}) AND active = 'Y' LIMIT 1), ${fallbackDocExpr}, ${qStrOrEmpty(cfg.doctor)}) AS doctor_code`
        : `SELECT ${fallbackDocExpr} AS doctor_code`;

      const safeDefaultOpdSQL = `SELECT icode, income, IFNULL(price, 0) AS price FROM nondrugitems WHERE istatus = 'Y' AND IFNULL(TRIM(nhso_adp_code), '') != '' AND IFNULL(TRIM(income), '') != '' AND income NOT IN ('01', '02') AND IFNULL(nhso_adp_code, '') != '55010' AND IFNULL(name, '') NOT LIKE '%IPD%' AND IFNULL(name, '') NOT LIKE '%ผู้ป่วยใน%' AND IFNULL(price, 0) > 0 ORDER BY (nhso_adp_code IN ('55020','55021')) DESC, (name LIKE '%ค่าบริการผู้ป่วยนอก%' OR name LIKE '%ผู้ป่วยนอก%') DESC, income ASC, icode ASC LIMIT 1`;
      const defaultItemLookupSQL = cfg.defaultIcode
        ? `SELECT icode, income, price FROM (
  SELECT 1 AS prio, icode, income, IFNULL(price, 0) AS price FROM nondrugitems WHERE istatus = 'Y' AND IFNULL(TRIM(nhso_adp_code), '') != '' AND IFNULL(TRIM(income), '') != '' AND (icode = ${qStrOrEmpty(cfg.defaultIcode)} OR nhso_adp_code = ${qStrOrEmpty(cfg.defaultIcode)} OR billcode = ${qStrOrEmpty(cfg.defaultIcode)})
  UNION ALL
  SELECT 2 AS prio, icode, income, IFNULL(unitprice, 0) AS price FROM drugitems WHERE istatus = 'Y' AND IFNULL(TRIM(sks_drug_code), '') != '' AND IFNULL(TRIM(income), '') != '' AND (icode = ${qStrOrEmpty(cfg.defaultIcode)} OR did = ${qStrOrEmpty(cfg.defaultIcode)})
  UNION ALL
  SELECT 3 AS prio, icode, income, price FROM (${safeDefaultOpdSQL}) fb
) t ORDER BY prio ASC LIMIT 1`
        : safeDefaultOpdSQL;

      const fallbackPriceExpr = cfg.defaultPrice > 0
        ? String(cfg.defaultPrice)
        : `IF(IFNULL(def_item.price, 0) > 0, def_item.price, 50)`;

      const staffLookupSQL = cfg.staff
        ? `SELECT IFNULL((SELECT loginname FROM opduser WHERE loginname = ${qStrOrEmpty(cfg.staff)} OR name LIKE ${qStrOrEmpty('%' + cfg.staff + '%')} LIMIT 1), ${qStrOrEmpty(cfg.staff)}) AS staff_login`
        : `SELECT NULL AS staff_login`;
      const hcodeExpr = cfg.hcode ? `COALESCE((SELECT NULLIF(TRIM(hospitalcode), '') FROM opdconfig LIMIT 1), ${qStrOrEmpty(cfg.hcode)})` : `(SELECT hospitalcode FROM opdconfig LIMIT 1)`;
      const spcltyExpr = `COALESCE((SELECT spclty FROM spclty WHERE spclty = ${qStrOrEmpty(cfg.spclty)} LIMIT 1), (SELECT spclty FROM spclty ORDER BY (name LIKE '%ผู้ป่วยนอก%' OR name LIKE '%OPD%' OR spclty IN ('98','01')) DESC, spclty ASC LIMIT 1), ${qStrOrEmpty(cfg.spclty)})`;
      const mainDepExpr = `COALESCE((SELECT depcode FROM kskdepartment WHERE depcode = ${qStrOrEmpty(cfg.mainDep)} LIMIT 1), (SELECT depcode FROM kskdepartment ORDER BY (department LIKE '%ตรวจโรค%' OR department LIKE '%ผู้ป่วยนอก%' OR department LIKE '%OPD%') DESC, depcode ASC LIMIT 1), ${qStrOrEmpty(cfg.mainDep)})`;
      const curDepExpr = `COALESCE((SELECT depcode FROM kskdepartment WHERE depcode = ${qStrOrEmpty(cfg.curDep)} LIMIT 1), ${mainDepExpr}, ${qStrOrEmpty(cfg.curDep)})`;

      // SQL กลางที่ใช้ร่วมกัน (Single-table UPDATE/DELETE พร้อม WHERE ทุกคำสั่ง เพื่อผ่านตัวกรอง EHP 4.69+)

      const safeTmtCol = /^(sks_drug_code|tpu_code|tmt_code)$/.test(cfg.drugTmtCol) ? cfg.drugTmtCol : 'sks_drug_code';
      const stdCodeRegex = "^[A-Za-z0-9._()-]+$";
      const drugValidCond = `(IFNULL(TRIM(d.${safeTmtCol}), '') != '' AND TRIM(d.${safeTmtCol}) REGEXP '${stdCodeRegex}')`;
      const nondrugValidCond = `(IFNULL(TRIM(n.nhso_adp_code), '') != '' AND TRIM(n.nhso_adp_code) REGEXP '${stdCodeRegex}')`;

      // แก้ F115 ถาวร: ล้างช่องว่าง/ลูกน้ำในรหัสมาตรฐาน nhso_adp_code และ sks_drug_code ที่ไม่ผ่านรูปแบบตัวอักษรอังกฤษ/ตัวเลข
      const fixF115NondrugSQL = `UPDATE nondrugitems
SET nhso_adp_code = TRIM(SUBSTRING_INDEX(TRIM(nhso_adp_code), ',', 1))
WHERE IFNULL(TRIM(nhso_adp_code), '') != ''
  AND TRIM(nhso_adp_code) LIKE '%,%'
  AND TRIM(SUBSTRING_INDEX(TRIM(nhso_adp_code), ',', 1)) REGEXP '${stdCodeRegex}';`;

      const fixF115DrugSQL = `UPDATE drugitems
SET ${safeTmtCol} = TRIM(SUBSTRING_INDEX(TRIM(${safeTmtCol}), ',', 1))
WHERE IFNULL(TRIM(${safeTmtCol}), '') != ''
  AND TRIM(${safeTmtCol}) LIKE '%,%'
  AND TRIM(SUBSTRING_INDEX(TRIM(${safeTmtCol}), ',', 1)) REGEXP '${stdCodeRegex}';`;

      const syncDrugSksInternalSQL = `UPDATE drugitems
SET sks_drug_code = LEFT(SUBSTRING_INDEX(TRIM(COALESCE(NULLIF(TRIM(tpu_code_list), ''), NULLIF(TRIM(ttmt_code), ''))), ',', 1), 15)
WHERE IFNULL(TRIM(sks_drug_code), '') = ''
  AND (IFNULL(TRIM(tpu_code_list), '') != '' OR IFNULL(TRIM(ttmt_code), '') != '');`;

      // สร้างคำสั่งอัปเดตรหัสมาตรฐาน สปสช. จริง (ADP / TMT / TTMT / 24 หลัก) เข้า nondrugitems และ drugitems ของ EHP
      const adpSyncPairs = new Map();
      const drugSyncPairs = new Map();
      selected.forEach(v => {
        (v.items || []).forEach(it => {
          const dcode = (it.drugcode || '').trim();
          const dname = (it.drugname || '').trim();
          const mInfo = (itemCatalogMap[dcode] || {}).match || null;
          const mappedCode = mInfo ? (mInfo.code || '').trim() : '';
          const mappedKind = mInfo ? (mInfo.kind || '') : '';
          if (mappedCode && mappedKind === 'ADP') {
            if (!adpSyncPairs.has(dcode)) adpSyncPairs.set(dcode, { dcode, dname, stdcode: mappedCode });
          } else if (it.adpcode && !adpSyncPairs.has(dcode)) {
            adpSyncPairs.set(dcode, { dcode, dname, stdcode: it.adpcode.trim() });
          }
          const c24 = (it.code24 || '').trim();
          const valid24 = /^[0-9]{24}$/.test(c24) ? c24 : '';
          const tmtVal = (mappedKind === 'TMT' || mappedKind === 'TTMT') ? mappedCode : ((it.tmtcode || '').trim());
          if ((valid24 || (safeTmtCol && tmtVal)) && !drugSyncPairs.has(dcode)) {
            drugSyncPairs.set(dcode, { dcode, dname, code24: valid24, tmt: tmtVal });
          }
        });
      });

      let syncNondrugStdCodeSQL = '';
      if (adpSyncPairs.size) {
        const list = Array.from(adpSyncPairs.values());
        const whenByCode = list.map(x => `WHEN icode = ${qStr(x.dcode)} THEN ${qStr(x.stdcode)}`).join(' ');
        const whenByName = list.filter(x => x.dname).map(x => `WHEN TRIM(name) = ${qStr(x.dname)} THEN ${qStr(x.stdcode)}`).join(' ');
        const inCodes = list.map(x => qStr(x.dcode)).join(', ');
        const inNames = list.filter(x => x.dname).map(x => qStr(x.dname)).join(', ');
        const caseExpr = `CASE ${whenByCode} ${whenByName} ELSE nhso_adp_code END`;
        const whereMatch = inNames ? `(icode IN (${inCodes}) OR TRIM(name) IN (${inNames}))` : `icode IN (${inCodes})`;
        syncNondrugStdCodeSQL = `UPDATE nondrugitems
SET nhso_adp_code = IF(IFNULL(TRIM(nhso_adp_code), '') = '', ${caseExpr}, nhso_adp_code),
    billcode = IF(IFNULL(TRIM(billcode), '') = '', ${caseExpr}, billcode)
WHERE ${whereMatch}
  AND (IFNULL(TRIM(nhso_adp_code), '') = '' OR IFNULL(TRIM(billcode), '') = '');`;
      }

      let syncDrugStdCodeSQL = '';
      if (drugSyncPairs.size) {
        const list = Array.from(drugSyncPairs.values());
        const with24 = list.filter(x => x.code24);
        const withTmt = safeTmtCol ? list.filter(x => x.tmt) : [];
        const sets = [];
        const wheres = [];
        if (with24.length) {
          const w24Code = with24.map(x => `WHEN icode = ${qStr(x.dcode)} THEN ${qStr(x.code24)}`).join(' ');
          const w24Name = with24.filter(x => x.dname).map(x => `WHEN TRIM(name) = ${qStr(x.dname)} THEN ${qStr(x.code24)}`).join(' ');
          sets.push(`did = IF(LENGTH(TRIM(IFNULL(did, ''))) != 24, CASE ${w24Code} ${w24Name} ELSE did END, did)`);
          wheres.push(`LENGTH(TRIM(IFNULL(did, ''))) != 24`);
        }
        if (withTmt.length && safeTmtCol) {
          const wTmtCode = withTmt.map(x => `WHEN icode = ${qStr(x.dcode)} THEN ${qStr(x.tmt)}`).join(' ');
          const wTmtName = withTmt.filter(x => x.dname).map(x => `WHEN TRIM(name) = ${qStr(x.dname)} THEN ${qStr(x.tmt)}`).join(' ');
          const tmtCase = `CASE ${wTmtCode} ${wTmtName} ELSE ${safeTmtCol} END`;
          sets.push(`${safeTmtCol} = IF(IFNULL(TRIM(${safeTmtCol}), '') = '', ${tmtCase}, ${safeTmtCol})`);
          if (safeTmtCol === 'sks_drug_code') {
            sets.push(`tpu_code_list = IF(IFNULL(TRIM(tpu_code_list), '') = '', CASE ${wTmtCode} ${wTmtName} ELSE tpu_code_list END, tpu_code_list)`);
          }
          wheres.push(`IFNULL(TRIM(${safeTmtCol}), '') = ''`);
        }
        if (sets.length) {
          const inCodes = list.map(x => qStr(x.dcode)).join(', ');
          const inNames = list.filter(x => x.dname).map(x => qStr(x.dname)).join(', ');
          const whereMatch = inNames ? `(icode IN (${inCodes}) OR TRIM(name) IN (${inNames}))` : `icode IN (${inCodes})`;
          syncDrugStdCodeSQL = `UPDATE drugitems
SET ${sets.join(',\n    ')}
WHERE ${whereMatch}
  AND (${wheres.join(' OR ')});`;
        }
      }

      const adpStdCodeExpr = `COALESCE(NULLIF(TRIM(nhso_adp_code), ''), TRIM(IFNULL(billcode, '')))`;
      const adpTargetIncomeCase = `CASE
  WHEN LEFT(${adpStdCodeExpr}, 2) = '55' THEN '12'
  WHEN LEFT(${adpStdCodeExpr}, 2) IN ('56', '57') THEN '14'
  WHEN LEFT(${adpStdCodeExpr}, 2) = '58' THEN '15'
  WHEN LEFT(${adpStdCodeExpr}, 2) IN ('60', '61', '62', '63', '64', '67', '68') THEN '13'
  WHEN LEFT(${adpStdCodeExpr}, 2) = '51' THEN '09'
  WHEN LEFT(${adpStdCodeExpr}, 2) = '52' THEN '10'
  WHEN LEFT(${adpStdCodeExpr}, 2) = '71' THEN '11'
  ELSE income
END`;
      const fixNondrug55SQL = `UPDATE nondrugitems
SET income = ${adpTargetIncomeCase}
WHERE LENGTH(${adpStdCodeExpr}) = 5
  AND LEFT(${adpStdCodeExpr}, 2) IN ('51', '52', '55', '56', '57', '58', '60', '61', '62', '63', '64', '67', '68', '71')
  AND IFNULL(TRIM(income), '') != ${adpTargetIncomeCase};`;

      const fixOpdHeightSQL = `UPDATE opdscreen SET height = IF(height <= 0 OR height > 250, NULL, ROUND(height)) WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}' AND height IS NOT NULL AND (height <= 0 OR height > 250 OR height != FLOOR(height));`;

      const activeClaimGuard = `NOT EXISTS (SELECT 1 FROM fdh_fee_schedule f WHERE f.vn = opitemrece.vn AND f.fdh_fee_schedule_status = 'Y' AND IFNULL(LOWER(TRIM(f.fdh_status)), '') NOT IN ('canceled', 'cancelled', 'rejected', 'error', 'fail'))`;
      const cleanMissingStdCodeOpitemreceSQL = cfg.chargeMode === 'adp_only'
        ? `DELETE FROM opitemrece
WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND ${activeClaimGuard}
  AND (
    income = '03'
    OR EXISTS (SELECT 1 FROM drugitems d WHERE d.icode = opitemrece.icode)
    OR NOT EXISTS (SELECT 1 FROM nondrugitems n WHERE n.icode = opitemrece.icode AND ${nondrugValidCond})
  );`
        : (cfg.chargeMode === 'default_only'
          ? `DELETE FROM opitemrece
WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND ${activeClaimGuard}
  AND icode != IFNULL((SELECT icode FROM (${defaultItemLookupSQL}) d0 LIMIT 1), '');`
          : `DELETE FROM opitemrece
WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND ${activeClaimGuard}
  AND NOT EXISTS (
    SELECT 1 FROM drugitems d
    WHERE d.icode = opitemrece.icode
      AND ${drugValidCond}
  )
  AND NOT EXISTS (
    SELECT 1 FROM nondrugitems n
    WHERE n.icode = opitemrece.icode
      AND ${nondrugValidCond}
  );`);

      // แก้ S140 ถาวร: ลบแถว opitemrece ที่มี STDCODE (nhso_adp_code หรือ sks_drug_code) ซ้ำภายใน Visit เดียวกัน เหลือไว้ 1 แถว/STDCODE
      const dedupOpitemreceStdCodeSQL = `DELETE FROM opitemrece
WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND ${activeClaimGuard}
  AND IFNULL(TRIM(hos_guid), '') != ''
  AND NOT EXISTS (
    SELECT 1 FROM (
      SELECT MIN(op.hos_guid) AS keep_guid
      FROM opitemrece op
      LEFT JOIN nondrugitems n ON n.icode = op.icode
      LEFT JOIN drugitems d ON d.icode = op.icode
      WHERE op.vstdate BETWEEN '${minDate}' AND '${maxDate}'
        AND IFNULL(TRIM(op.hos_guid), '') != ''
      GROUP BY op.vn, COALESCE(NULLIF(TRIM(n.nhso_adp_code), ''), NULLIF(TRIM(d.${safeTmtCol}), ''), op.icode)
    ) k
    WHERE k.keep_guid = opitemrece.hos_guid
  );`;

      const rcptDebtInsertSQL = `INSERT INTO rcpt_debt (debt_id, vn, hn, debt_date, debt_time, staff, amount, pt_type, computer, finance_number, pttype, discount_amount, total_amount, debt_date_time, debt_doc_id, hos_guid, department, special_discount_amount, ofc_paid_amount)
SELECT s.new_id, s.vn, s.hn, s.vstdate, NULL, s.staff, s.tot_amt, 'OPD', 'EHP-AUTO', LEFT(LPAD(s.new_id, 7, '0'), 7), s.pttype, 0, s.tot_amt, CONCAT(s.vstdate, ' ', s.vsttime), CONCAT(s.pttype, '/', s.new_id), NULL, 'OPD', 0, 0
FROM (
  SELECT m.max_id + ROW_NUMBER() OVER (ORDER BY t.vstdate ASC, t.vsttime ASC, t.vn ASC) AS new_id, t.vn, t.hn, t.vstdate, t.vsttime, t.staff, t.pttype, t.tot_amt
  FROM (
    SELECT o.vn, MAX(o.hn) AS hn, MAX(o.vstdate) AS vstdate, MAX(o.vsttime) AS vsttime, LEFT(IFNULL(MAX(o.staff), ''), 50) AS staff, LEFT(COALESCE(NULLIF(TRIM(MAX(o.pttype)), ''), '99'), 2) AS pttype, SUM(IFNULL(op.sum_price, 0)) AS tot_amt
    FROM ovst o
    INNER JOIN opitemrece op ON op.vn = o.vn
    WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
      AND NOT EXISTS (SELECT 1 FROM rcpt_debt rd WHERE rd.vn = o.vn)
    GROUP BY o.vn
    HAVING SUM(IFNULL(op.sum_price, 0)) > 0
  ) t
  CROSS JOIN (SELECT IFNULL(MAX(debt_id), 0) AS max_id FROM rcpt_debt) m
) s;`;

      const rcptDebtUpdateAmtSQL = `UPDATE rcpt_debt
SET amount = IFNULL((SELECT SUM(IFNULL(sum_price, 0)) FROM opitemrece WHERE opitemrece.vn = rcpt_debt.vn), amount),
    total_amount = IFNULL((SELECT SUM(IFNULL(sum_price, 0)) FROM opitemrece WHERE opitemrece.vn = rcpt_debt.vn), total_amount),
    finance_number = IF(EXISTS (SELECT 1 FROM opd_opi_fn_cr_list c WHERE c.vn = rcpt_debt.vn), finance_number, LPAD(debt_id, 7, '0')),
    debt_time = NULL,
    hos_guid = NULL
WHERE EXISTS (SELECT 1 FROM ovst o WHERE o.vn = rcpt_debt.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}')
  AND NOT EXISTS (SELECT 1 FROM fdh_fee_schedule f WHERE f.vn = rcpt_debt.vn AND f.fdh_fee_schedule_status = 'Y' AND IFNULL(LOWER(TRIM(f.fdh_status)), '') NOT IN ('canceled', 'cancelled', 'rejected', 'error', 'fail'));`;

      const rcptDebtDetailCleanSQL = `DELETE FROM rcpt_debt_detail
WHERE EXISTS (
    SELECT 1 FROM rcpt_debt rd INNER JOIN ovst o ON o.vn = rd.vn
    WHERE rd.debt_id = rcpt_debt_detail.debt_id AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
  )
  AND NOT EXISTS (
    SELECT 1 FROM rcpt_debt rd INNER JOIN opitemrece op ON op.vn = rd.vn
    WHERE rd.debt_id = rcpt_debt_detail.debt_id AND op.income = rcpt_debt_detail.income
  );`;

      const rcptDebtDetailUpsertSQL = `INSERT INTO rcpt_debt_detail (debt_id, income, amount, discount, total_amount, hos_guid, special_discount)
SELECT rd.debt_id, op.income, SUM(IFNULL(op.sum_price, 0)), 0, SUM(IFNULL(op.sum_price, 0)), NULL, 0
FROM (
  SELECT r.vn, MIN(r.debt_id) AS debt_id
  FROM rcpt_debt r INNER JOIN ovst o2 ON o2.vn = r.vn
  WHERE o2.vstdate BETWEEN '${minDate}' AND '${maxDate}'
  GROUP BY r.vn
) rd
INNER JOIN opitemrece op ON op.vn = rd.vn
WHERE IFNULL(TRIM(op.income), '') != ''
GROUP BY rd.debt_id, op.income
ON DUPLICATE KEY UPDATE amount = VALUES(amount), total_amount = VALUES(total_amount);`;

      const fnTrListInsertSQL = `INSERT INTO opd_opi_fn_tr_list (opd_opi_fn_tr_list_id, opd_opi_fn_tr_date, opd_opi_fn_tr_time, vn, transfer_amount, opd_opi_fn_tr_staff)
SELECT m.max_id + ROW_NUMBER() OVER (ORDER BY t.debt_id ASC), t.vstdate, t.vsttime, t.vn, t.total_amount, t.staff
FROM (
  SELECT o.vn, MAX(o.vstdate) AS vstdate, MAX(o.vsttime) AS vsttime, LEFT(IFNULL(MAX(o.staff), ''), 50) AS staff, MIN(rd.debt_id) AS debt_id, SUM(IFNULL(rd.total_amount, 0)) AS total_amount
  FROM ovst o
  INNER JOIN rcpt_debt rd ON rd.vn = o.vn
  WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
    AND NOT EXISTS (SELECT 1 FROM opd_opi_fn_tr_list x WHERE x.vn = o.vn)
  GROUP BY o.vn
) t
CROSS JOIN (SELECT IFNULL(MAX(opd_opi_fn_tr_list_id), 0) AS max_id FROM opd_opi_fn_tr_list) m;`;

      const fnGuidTransferInsertSQL = `INSERT INTO opd_opi_hos_guid_transfer (opi_guid, hos_guid, vn, opd_opi_fn_tr_list_id)
SELECT op.hos_guid, op.hos_guid, op.vn, tr.opd_opi_fn_tr_list_id
FROM opitemrece op
INNER JOIN ovst o ON o.vn = op.vn
INNER JOIN (SELECT l.vn, MAX(l.opd_opi_fn_tr_list_id) AS opd_opi_fn_tr_list_id FROM opd_opi_fn_tr_list l INNER JOIN ovst o2 ON o2.vn = l.vn WHERE o2.vstdate BETWEEN '${minDate}' AND '${maxDate}' GROUP BY l.vn) tr ON tr.vn = op.vn
WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND IFNULL(TRIM(op.hos_guid), '') != ''
  AND NOT EXISTS (SELECT 1 FROM opd_opi_hos_guid_transfer x WHERE x.opi_guid = op.hos_guid);`;

      const fnCrListInsertSQL = `INSERT INTO opd_opi_fn_cr_list (opd_opi_fn_cr_list_id, vn, pttype, opd_opi_fn_cr_date, opd_opi_fn_cr_time, opd_opi_fn_cr_staff, clear_amount, finance_number, status_ok)
SELECT m.max_id + ROW_NUMBER() OVER (ORDER BY t.debt_id ASC), t.vn, t.pttype, t.debt_date, t.vsttime, t.staff, t.total_amount, t.finance_number, 'Y'
FROM (
  SELECT o.vn,
    LEFT(COALESCE(NULLIF(TRIM(MAX(rd.pttype)), ''), NULLIF(TRIM(MAX(o.pttype)), ''), '99'), 2) AS pttype,
    COALESCE(MAX(rd.debt_date), MAX(o.vstdate)) AS debt_date,
    MAX(o.vsttime) AS vsttime,
    LEFT(COALESCE(MAX(rd.staff), MAX(o.staff), ''), 50) AS staff,
    SUM(IFNULL(rd.total_amount, 0)) AS total_amount,
    LEFT(COALESCE(NULLIF(TRIM(MAX(rd.finance_number)), ''), LPAD(MIN(rd.debt_id), 7, '0')), 7) AS finance_number,
    MIN(rd.debt_id) AS debt_id
  FROM ovst o
  INNER JOIN rcpt_debt rd ON rd.vn = o.vn
  WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
    AND NOT EXISTS (SELECT 1 FROM opd_opi_fn_cr_list x WHERE x.vn = o.vn)
  GROUP BY o.vn
) t
CROSS JOIN (SELECT IFNULL(MAX(opd_opi_fn_cr_list_id), 0) AS max_id FROM opd_opi_fn_cr_list) m;`;

      const fnTrDetailInsertSQL = `INSERT INTO opd_opi_fn_tr_detail (opd_opi_fn_tr_detail_id, opd_opi_fn_tr_list_id, income, pttype, amount_paidst_01, amount_paidst_02, amount_paidst_03, total_amount, amount_paidst_04, opd_opi_finance_clear_list_id, amount_clear_01, amount_clear_02, amount_clear_03, amount_clear_04, hos_guid, opd_opi_fn_cr_list_id, prcess_flag, process_order, amount_paidst_04a, amount_paidst_04b)
SELECT m.max_id + ROW_NUMBER() OVER (ORDER BY t.tr_id ASC, t.income ASC), t.tr_id, t.income, t.pttype, t.p01, t.p02, t.p03, t.tot, t.p04, NULL, 0, NULL, 0, 0, NULL, t.cr_id, NULL, 1000, NULL, NULL
FROM (
  SELECT tr.opd_opi_fn_tr_list_id AS tr_id, cr.opd_opi_fn_cr_list_id AS cr_id, op.income, LEFT(COALESCE(NULLIF(TRIM(MAX(o.pttype)), ''), '99'), 2) AS pttype,
    SUM(IF(COALESCE(NULLIF(TRIM(op.paidst), ''), '02') = '01', IFNULL(op.sum_price, 0), 0)) AS p01,
    SUM(IF(COALESCE(NULLIF(TRIM(op.paidst), ''), '02') = '02', IFNULL(op.sum_price, 0), 0)) AS p02,
    SUM(IF(COALESCE(NULLIF(TRIM(op.paidst), ''), '02') = '03', IFNULL(op.sum_price, 0), 0)) AS p03,
    SUM(IF(COALESCE(NULLIF(TRIM(op.paidst), ''), '02') = '04', IFNULL(op.sum_price, 0), 0)) AS p04,
    SUM(IFNULL(op.sum_price, 0)) AS tot
  FROM ovst o
  INNER JOIN opitemrece op ON op.vn = o.vn
  INNER JOIN (SELECT l.vn, MAX(l.opd_opi_fn_tr_list_id) AS opd_opi_fn_tr_list_id FROM opd_opi_fn_tr_list l INNER JOIN ovst o2 ON o2.vn = l.vn WHERE o2.vstdate BETWEEN '${minDate}' AND '${maxDate}' GROUP BY l.vn) tr ON tr.vn = o.vn
  INNER JOIN (SELECT c.vn, MAX(c.opd_opi_fn_cr_list_id) AS opd_opi_fn_cr_list_id FROM opd_opi_fn_cr_list c INNER JOIN ovst o2 ON o2.vn = c.vn WHERE o2.vstdate BETWEEN '${minDate}' AND '${maxDate}' GROUP BY c.vn) cr ON cr.vn = o.vn
  WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND IFNULL(TRIM(op.income), '') != ''
    AND NOT EXISTS (SELECT 1 FROM opd_opi_fn_tr_detail x WHERE x.opd_opi_fn_tr_list_id = tr.opd_opi_fn_tr_list_id AND x.income = op.income)
  GROUP BY tr.opd_opi_fn_tr_list_id, cr.opd_opi_fn_cr_list_id, op.income
) t
CROSS JOIN (SELECT IFNULL(MAX(opd_opi_fn_tr_detail_id), 0) AS max_id FROM opd_opi_fn_tr_detail) m;`;

      const fnCrDetailInsertSQL = `INSERT INTO opd_opi_fn_cr_detail (opd_opi_fn_cr_detail_id, opd_opi_fn_cr_list_id, income, amount_paidst_01, amount_paidst_02, amount_paidst_03, amount_paidst_04, total_amount, original_total_amount, hos_guid, arrear_amount, remain_arrear_amount, amount_arrear_01, amount_arrear_03, amount_paidst_05)
SELECT m.max_id + ROW_NUMBER() OVER (ORDER BY t.cr_id ASC, t.income ASC), t.cr_id, t.income, t.p01, t.p02, t.p03, t.p04, t.tot, t.tot, NULL, 0, NULL, 0, 0, NULL
FROM (
  SELECT cr.opd_opi_fn_cr_list_id AS cr_id, op.income,
    SUM(IF(COALESCE(NULLIF(TRIM(op.paidst), ''), '02') = '01', IFNULL(op.sum_price, 0), 0)) AS p01,
    SUM(IF(COALESCE(NULLIF(TRIM(op.paidst), ''), '02') = '02', IFNULL(op.sum_price, 0), 0)) AS p02,
    SUM(IF(COALESCE(NULLIF(TRIM(op.paidst), ''), '02') = '03', IFNULL(op.sum_price, 0), 0)) AS p03,
    SUM(IF(COALESCE(NULLIF(TRIM(op.paidst), ''), '02') = '04', IFNULL(op.sum_price, 0), 0)) AS p04,
    SUM(IFNULL(op.sum_price, 0)) AS tot
  FROM ovst o
  INNER JOIN opitemrece op ON op.vn = o.vn
  INNER JOIN (SELECT c.vn, MAX(c.opd_opi_fn_cr_list_id) AS opd_opi_fn_cr_list_id FROM opd_opi_fn_cr_list c INNER JOIN ovst o2 ON o2.vn = c.vn WHERE o2.vstdate BETWEEN '${minDate}' AND '${maxDate}' GROUP BY c.vn) cr ON cr.vn = o.vn
  WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND IFNULL(TRIM(op.income), '') != ''
    AND NOT EXISTS (SELECT 1 FROM opd_opi_fn_cr_detail x WHERE x.opd_opi_fn_cr_list_id = cr.opd_opi_fn_cr_list_id AND x.income = op.income)
  GROUP BY cr.opd_opi_fn_cr_list_id, op.income
) t
CROSS JOIN (SELECT IFNULL(MAX(opd_opi_fn_cr_detail_id), 0) AS max_id FROM opd_opi_fn_cr_detail) m;`;

      const finSummaryInsertSQL = `INSERT INTO opd_opi_finance_summary (opd_opi_finance_summary_id, vn, income, total_paidst_01, total_paidst_02, total_paidst_03, total_paidst_04, total_amount, clear_amount, balance_amount, total_clear_01, total_clear_02, total_clear_03, total_clear_04, total_balance_01, total_balance_02, total_balance_03, total_balance_04, pttype, status_ok, hos_guid, total_arrear, inc_arrear, total_clear_arrear, rcp_no_list, inc_arrear_01, inc_arrear_03, total_clear_05, total_paidst_04a, total_paidst_04b, total_balance_04a, total_balance_04b, total_clear_04a, total_clear_04b, total_amount_a)
SELECT m.max_id + ROW_NUMBER() OVER (ORDER BY t.vn ASC, t.income ASC), t.vn, t.income, t.p01, t.p02, t.p03, t.p04, t.tot, t.tot, 0, t.p01, t.p02, t.p03, t.p04, 0, 0, 0, 0, t.pttype, 'Y', NULL, 0, 0, 0, NULL, 0, 0, 0, 0, 0, 0, 0, 0, 0, t.tot
FROM (
  SELECT o.vn, op.income, LEFT(COALESCE(NULLIF(TRIM(MAX(o.pttype)), ''), '99'), 2) AS pttype,
    SUM(IF(COALESCE(NULLIF(TRIM(op.paidst), ''), '02') = '01', IFNULL(op.sum_price, 0), 0)) AS p01,
    SUM(IF(COALESCE(NULLIF(TRIM(op.paidst), ''), '02') = '02', IFNULL(op.sum_price, 0), 0)) AS p02,
    SUM(IF(COALESCE(NULLIF(TRIM(op.paidst), ''), '02') = '03', IFNULL(op.sum_price, 0), 0)) AS p03,
    SUM(IF(COALESCE(NULLIF(TRIM(op.paidst), ''), '02') = '04', IFNULL(op.sum_price, 0), 0)) AS p04,
    SUM(IFNULL(op.sum_price, 0)) AS tot
  FROM ovst o
  INNER JOIN opitemrece op ON op.vn = o.vn
  WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND IFNULL(TRIM(op.income), '') != ''
    AND EXISTS (SELECT 1 FROM opd_opi_fn_cr_list cr WHERE cr.vn = o.vn)
    AND NOT EXISTS (SELECT 1 FROM opd_opi_finance_summary x WHERE x.vn = o.vn AND x.income = op.income)
  GROUP BY o.vn, op.income
) t
CROSS JOIN (SELECT IFNULL(MAX(opd_opi_finance_summary_id), 0) AS max_id FROM opd_opi_finance_summary) m;`;

      const fnGuidCleanOrphanSQL = `DELETE FROM opd_opi_hos_guid_transfer
WHERE EXISTS (SELECT 1 FROM ovst o WHERE o.vn = opd_opi_hos_guid_transfer.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}')
  AND NOT EXISTS (SELECT 1 FROM fdh_fee_schedule f WHERE f.vn = opd_opi_hos_guid_transfer.vn AND f.fdh_fee_schedule_status = 'Y' AND IFNULL(LOWER(TRIM(f.fdh_status)), '') NOT IN ('canceled', 'cancelled', 'rejected', 'error', 'fail'))
  AND NOT EXISTS (SELECT 1 FROM opitemrece op WHERE op.hos_guid = opd_opi_hos_guid_transfer.opi_guid);`;

      const fnTrListSyncAmtSQL = `UPDATE opd_opi_fn_tr_list
SET transfer_amount = IFNULL((SELECT SUM(IFNULL(sum_price, 0)) FROM opitemrece WHERE opitemrece.vn = opd_opi_fn_tr_list.vn), transfer_amount)
WHERE EXISTS (SELECT 1 FROM ovst o WHERE o.vn = opd_opi_fn_tr_list.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}')
  AND NOT EXISTS (SELECT 1 FROM fdh_fee_schedule f WHERE f.vn = opd_opi_fn_tr_list.vn AND f.fdh_fee_schedule_status = 'Y' AND IFNULL(LOWER(TRIM(f.fdh_status)), '') NOT IN ('canceled', 'cancelled', 'rejected', 'error', 'fail'));`;

      const fnCrListSyncAmtSQL = `UPDATE opd_opi_fn_cr_list
SET clear_amount = IFNULL((SELECT SUM(IFNULL(sum_price, 0)) FROM opitemrece WHERE opitemrece.vn = opd_opi_fn_cr_list.vn), clear_amount)
WHERE EXISTS (SELECT 1 FROM ovst o WHERE o.vn = opd_opi_fn_cr_list.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}')
  AND NOT EXISTS (SELECT 1 FROM fdh_fee_schedule f WHERE f.vn = opd_opi_fn_cr_list.vn AND f.fdh_fee_schedule_status = 'Y' AND IFNULL(LOWER(TRIM(f.fdh_status)), '') NOT IN ('canceled', 'cancelled', 'rejected', 'error', 'fail'));`;

      const fnTrDetailCleanStaleSQL = `DELETE FROM opd_opi_fn_tr_detail
WHERE EXISTS (
    SELECT 1 FROM opd_opi_fn_tr_list tr
    INNER JOIN ovst o ON o.vn = tr.vn
    WHERE tr.opd_opi_fn_tr_list_id = opd_opi_fn_tr_detail.opd_opi_fn_tr_list_id
      AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
      AND NOT EXISTS (SELECT 1 FROM fdh_fee_schedule f WHERE f.vn = o.vn AND f.fdh_fee_schedule_status = 'Y' AND IFNULL(LOWER(TRIM(f.fdh_status)), '') NOT IN ('canceled', 'cancelled', 'rejected', 'error', 'fail'))
  )
  AND ABS(IFNULL((
    SELECT SUM(IFNULL(op.sum_price, 0))
    FROM opd_opi_fn_tr_list tr INNER JOIN opitemrece op ON op.vn = tr.vn
    WHERE tr.opd_opi_fn_tr_list_id = opd_opi_fn_tr_detail.opd_opi_fn_tr_list_id
      AND op.income = opd_opi_fn_tr_detail.income
  ), -1) - IFNULL(opd_opi_fn_tr_detail.total_amount, 0)) >= 0.01;`;

      const fnCrDetailCleanStaleSQL = `DELETE FROM opd_opi_fn_cr_detail
WHERE EXISTS (
    SELECT 1 FROM opd_opi_fn_cr_list cr
    INNER JOIN ovst o ON o.vn = cr.vn
    WHERE cr.opd_opi_fn_cr_list_id = opd_opi_fn_cr_detail.opd_opi_fn_cr_list_id
      AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
      AND NOT EXISTS (SELECT 1 FROM fdh_fee_schedule f WHERE f.vn = o.vn AND f.fdh_fee_schedule_status = 'Y' AND IFNULL(LOWER(TRIM(f.fdh_status)), '') NOT IN ('canceled', 'cancelled', 'rejected', 'error', 'fail'))
  )
  AND ABS(IFNULL((
    SELECT SUM(IFNULL(op.sum_price, 0))
    FROM opd_opi_fn_cr_list cr INNER JOIN opitemrece op ON op.vn = cr.vn
    WHERE cr.opd_opi_fn_cr_list_id = opd_opi_fn_cr_detail.opd_opi_fn_cr_list_id
      AND op.income = opd_opi_fn_cr_detail.income
  ), -1) - IFNULL(opd_opi_fn_cr_detail.total_amount, 0)) >= 0.01;`;

      const finSummaryCleanStaleSQL = `DELETE FROM opd_opi_finance_summary
WHERE EXISTS (SELECT 1 FROM ovst o WHERE o.vn = opd_opi_finance_summary.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}')
  AND NOT EXISTS (SELECT 1 FROM fdh_fee_schedule f WHERE f.vn = opd_opi_finance_summary.vn AND f.fdh_fee_schedule_status = 'Y' AND IFNULL(LOWER(TRIM(f.fdh_status)), '') NOT IN ('canceled', 'cancelled', 'rejected', 'error', 'fail'))
  AND ABS(IFNULL((
    SELECT SUM(IFNULL(op.sum_price, 0))
    FROM opitemrece op
    WHERE op.vn = opd_opi_finance_summary.vn
      AND op.income = opd_opi_finance_summary.income
  ), -1) - IFNULL(opd_opi_finance_summary.total_amount, 0)) >= 0.01;`;

      const opitemreceBindDebtSQL = `UPDATE opitemrece
SET finance_number = IFNULL((SELECT LEFT(CAST(MAX(opd_opi_fn_tr_list_id) AS CHAR), 7) FROM opd_opi_hos_guid_transfer gt WHERE gt.opi_guid = opitemrece.hos_guid), finance_number),
    \`print\` = 'Y',
    paidst = IF(IFNULL(TRIM(paidst), '') = '', '02', paidst)
WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}';`;

      const opitemreceInvCleanSQL = `DELETE FROM opitemrece_inv
WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND NOT EXISTS (SELECT 1 FROM fdh_fee_schedule f WHERE f.vn = opitemrece_inv.vn AND f.fdh_fee_schedule_status = 'Y' AND IFNULL(LOWER(TRIM(f.fdh_status)), '') NOT IN ('canceled', 'cancelled', 'rejected', 'error', 'fail'));`;

      const incothCleanSQL = `DELETE FROM incoth
WHERE EXISTS (SELECT 1 FROM ovst o WHERE o.vn = incoth.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}')
  AND NOT EXISTS (SELECT 1 FROM opitemrece op WHERE op.vn = incoth.vn AND op.income = incoth.income);`;

      const incothUpsertSQL = `INSERT INTO incoth (vn, billdate, billtime, hn, incdate, inctime, income, paidst, rcpno, rcptamt, \`user\`, finance_number, discount, verify, pttype, hos_guid)
SELECT o.vn, MAX(o.vstdate), MAX(o.vsttime), MAX(o.hn), MAX(o.vstdate), MAX(o.vsttime), op.income, COALESCE(NULLIF(TRIM(op.paidst), ''), '02'), NULL, SUM(IFNULL(op.sum_price, 0)), LEFT(IFNULL(MAX(o.staff), ''), 15), NULL, 0, 'N', LEFT(COALESCE(NULLIF(TRIM(o.pttype), ''), '99'), 2), CONCAT('{', UPPER(UUID()), '}')
FROM ovst o
INNER JOIN opitemrece op ON op.vn = o.vn
WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND IFNULL(TRIM(op.income), '') != ''
  AND EXISTS (SELECT 1 FROM rcpt_debt rd WHERE rd.vn = o.vn)
GROUP BY o.vn, op.income, COALESCE(NULLIF(TRIM(op.paidst), ''), '02'), o.pttype
ON DUPLICATE KEY UPDATE rcptamt = VALUES(rcptamt), finance_number = NULL, rcpno = NULL, verify = 'N';`;

      const visitPttypeClearSQL = `UPDATE visit_pttype
SET finance_clear_ok = 'Y',
    confirm_and_locked = NULL,
    debt_amount = 0
WHERE EXISTS (SELECT 1 FROM ovst o WHERE o.vn = visit_pttype.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}')
  AND EXISTS (SELECT 1 FROM opd_opi_fn_cr_list c WHERE c.vn = visit_pttype.vn);`;

      const ovstSeqFinFlagSQL = `UPDATE ovst_seq
SET er_pt_type = IF(er_pt_type IS NULL OR er_pt_type = 0, 3, er_pt_type),
    finance_status_flag = 2
WHERE EXISTS (SELECT 1 FROM ovst o WHERE o.vn = ovst_seq.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}')
  AND EXISTS (SELECT 1 FROM opd_opi_fn_cr_list c WHERE c.vn = ovst_seq.vn);`;

      const serialSyncSQL = `UPDATE serial SET serial_no = GREATEST(IFNULL(serial_no, 0), (SELECT IFNULL(MAX(debt_id), 0) FROM rcpt_debt)) WHERE name IN ('rcpt_debt_id', 'debt_id');`;

      // ตรวจความสมบูรณ์ 13 แฟ้มใน SQL ทันที (ขึ้น 'Ready' บนหน้า FDH หลังกด Refresh โดยไม่ต้องรอหน้าเว็บ EHP วนตรวจจนค้าง)
      const buildFdhCheckExpr = (vnRef, hnRef) => `COALESCE(NULLIF(CONCAT_WS(', ',
  IF(EXISTS (SELECT 1 FROM visit_pttype vp WHERE vp.vn = ${vnRef} AND IFNULL(TRIM(vp.auth_code), '') != ''), NULL, 'ไม่มีเลขAuth Code, Opd.PERMITNO ห้ามว่าง'),
  IF(EXISTS (SELECT 1 FROM ovst o1 INNER JOIN pttype pt ON pt.pttype = o1.pttype WHERE o1.vn = ${vnRef} AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON')), NULL, 'L100 สิทธิ์ INSCL ไม่ถูกต้อง'),
  IF(EXISTS (SELECT 1 FROM patient p1 WHERE p1.hn = ${hnRef} AND TRIM(IFNULL(p1.chwpart, '')) REGEXP '^[0-9]{2}$' AND TRIM(p1.chwpart) != '00' AND TRIM(IFNULL(p1.amppart, '')) REGEXP '^[0-9]{2}$' AND TRIM(p1.amppart) != '00' AND TRIM(IFNULL(p1.tmbpart, '')) REGEXP '^[0-9]{2}$' AND TRIM(p1.tmbpart) != '00'), NULL, 'F103 ที่อยู่ไม่ครบ 6 หลัก'),
  IF(EXISTS (SELECT 1 FROM ovst o2 INNER JOIN doctor dc ON dc.code = o2.doctor WHERE o2.vn = ${vnRef} AND IFNULL(TRIM(dc.cid), '') != ''), NULL, 'ขาดผู้ให้บริการ(doctor/CID)'),
  IF(EXISTS (SELECT 1 FROM ovstdiag dx WHERE dx.vn = ${vnRef} AND IFNULL(TRIM(dx.icd10), '') != ''), NULL, 'ขาดรหัสโรค(ovstdiag)'),
  IF(EXISTS (SELECT 1 FROM opitemrece op1 WHERE op1.vn = ${vnRef} AND IFNULL(op1.sum_price, 0) > 0), NULL, 'ขาดค่ารักษา(opitemrece)'),
  IF(NOT EXISTS (SELECT 1 FROM opitemrece op2 WHERE op2.vn = ${vnRef} AND NOT EXISTS (SELECT 1 FROM drugitems d WHERE d.icode = op2.icode AND ${drugValidCond}) AND NOT EXISTS (SELECT 1 FROM nondrugitems n WHERE n.icode = op2.icode AND ${nondrugValidCond})), NULL, 'F115/Chad.STDCODE ว่างหรือรูปแบบผิด'),
  IF(EXISTS (SELECT 1 FROM rcpt_debt rd WHERE rd.vn = ${vnRef}) AND EXISTS (SELECT 1 FROM opd_opi_fn_cr_list cr WHERE cr.vn = ${vnRef}) AND EXISTS (SELECT 1 FROM opd_opi_fn_tr_list tr INNER JOIN opd_opi_fn_tr_detail td ON td.opd_opi_fn_tr_list_id = tr.opd_opi_fn_tr_list_id WHERE tr.vn = ${vnRef}), NULL, 'Cha.INVOICE_NO, Chad.INVOICE_NO'),
  IF(NOT EXISTS (SELECT 1 FROM opitemrece op3 LEFT JOIN nondrugitems n3 ON n3.icode = op3.icode LEFT JOIN drugitems d3 ON d3.icode = op3.icode WHERE op3.vn = ${vnRef} GROUP BY COALESCE(NULLIF(TRIM(n3.nhso_adp_code), ''), NULLIF(TRIM(d3.${safeTmtCol}), ''), op3.icode) HAVING COUNT(*) > 1), NULL, 'S140 STDCODE ซ้ำใน Visit'),
  IF(EXISTS (SELECT 1 FROM ovst_seq sq WHERE sq.vn = ${vnRef} AND IFNULL(sq.er_pt_type, 0) > 0), NULL, 'M101 ขาด er_pt_type')
), ''), 'Ready')`;

      const fdhCheckUpdateSQL = `UPDATE fdh_fee_schedule
SET fdh_fee_schedule_check_req = ${buildFdhCheckExpr('fdh_fee_schedule.vn', 'fdh_fee_schedule.hn')},
    last_update = NOW()
WHERE EXISTS (SELECT 1 FROM ovst o WHERE o.vn = fdh_fee_schedule.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}')
  AND (IFNULL(fdh_fee_schedule_status, '') != 'Y' OR IFNULL(LOWER(TRIM(fdh_status)), '') IN ('canceled', 'cancelled', 'rejected', 'error', 'fail'));`;

      const fdhCheckInsertSQL = `INSERT INTO fdh_fee_schedule (fdh_fee_schedule_id, vn, hn, fdh_fee_schedule_check_req, last_update)
SELECT m.max_id + ROW_NUMBER() OVER (ORDER BY o.vstdate ASC, o.vsttime ASC, o.vn ASC),
       o.vn,
       o.hn,
       ${buildFdhCheckExpr('o.vn', 'o.hn')},
       NOW()
FROM ovst o
CROSS JOIN (SELECT IFNULL(MAX(fdh_fee_schedule_id), 0) AS max_id FROM fdh_fee_schedule) m
WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND NOT EXISTS (SELECT 1 FROM fdh_fee_schedule x WHERE x.vn = o.vn);`;

      const fdhSerialSyncSQL = `UPDATE serial SET serial_no = GREATEST(IFNULL(serial_no, 0), (SELECT IFNULL(MAX(fdh_fee_schedule_id), 0) FROM fdh_fee_schedule)) WHERE name = 'fdh_fee_schedule_id';`;

      parts.check = `SELECT 'ovst' AS tbl, COUNT(*) AS total FROM ovst WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}'
UNION ALL SELECT 'ovst (ขาด doctor)', COUNT(*) FROM ovst WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}' AND IFNULL(TRIM(doctor), '') = ''
UNION ALL SELECT 'ovstdiag (ขาด doctor)', COUNT(*) FROM ovstdiag WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}' AND IFNULL(TRIM(doctor), '') = ''
UNION ALL SELECT 'opdscreen (height ผิดปกติ/มีทศนิยม)', COUNT(*) FROM opdscreen WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}' AND height IS NOT NULL AND (height <= 0 OR height > 250 OR height != FLOOR(height))
UNION ALL SELECT 'ovst_seq (ขาด er_pt_type/UCAE)', COUNT(*) FROM ovst_seq q INNER JOIN ovst o ON o.vn = q.vn WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND (q.er_pt_type IS NULL OR q.er_pt_type = 0)
UNION ALL SELECT 'patient (ที่อยู่ไม่ครบ 6 หลัก/F103)', COUNT(DISTINCT o.hn) FROM ovst o INNER JOIN patient p ON p.hn = o.hn WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND (NOT (TRIM(IFNULL(p.chwpart,'')) REGEXP '^[0-9]{2}$' AND TRIM(p.chwpart) != '00') OR NOT (TRIM(IFNULL(p.amppart,'')) REGEXP '^[0-9]{2}$' AND TRIM(p.amppart) != '00') OR NOT (TRIM(IFNULL(p.tmbpart,'')) REGEXP '^[0-9]{2}$' AND TRIM(p.tmbpart) != '00'))
UNION ALL SELECT 'ovst (สิทธิ์ 99/XXX ติด L100)', COUNT(*) FROM ovst o WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND NOT EXISTS (SELECT 1 FROM pttype pt WHERE pt.pttype = o.pttype AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON'))
UNION ALL SELECT 'opitemrece (มี CHA/CHAD)', COUNT(DISTINCT vn) FROM opitemrece WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}'
UNION ALL SELECT 'opitemrece (หมวดผิด/L108 เช่น 55/62)', COUNT(*) FROM opitemrece op INNER JOIN nondrugitems n ON n.icode = op.icode WHERE op.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND ((LEFT(IFNULL(n.nhso_adp_code, ''), 2) = '55' AND op.income != '12') OR (LEFT(IFNULL(n.nhso_adp_code, ''), 2) IN ('60','61','62','63','64','67','68') AND op.income != '13') OR (LEFT(IFNULL(n.nhso_adp_code, ''), 2) = '58' AND op.income != '15'))
UNION ALL SELECT 'opitemrece (STDCODE ซ้ำใน Visit/S140)', COUNT(*) FROM (SELECT op.vn FROM opitemrece op LEFT JOIN nondrugitems n ON n.icode = op.icode LEFT JOIN drugitems d ON d.icode = op.icode WHERE op.vstdate BETWEEN '${minDate}' AND '${maxDate}' GROUP BY op.vn, COALESCE(NULLIF(TRIM(n.nhso_adp_code), ''), NULLIF(TRIM(d.${safeTmtCol}), ''), op.icode) HAVING COUNT(*) > 1) dup
UNION ALL SELECT 'opitemrece (ขาดรหัสมาตรฐาน STDCODE)', COUNT(*) FROM opitemrece op WHERE op.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND NOT EXISTS (SELECT 1 FROM drugitems d WHERE d.icode = op.icode AND ${drugValidCond}) AND NOT EXISTS (SELECT 1 FROM nondrugitems n WHERE n.icode = op.icode AND ${nondrugValidCond})
UNION ALL SELECT 'rcpt_debt (มีเลขใบแจ้งหนี้)', COUNT(DISTINCT rd.vn) FROM rcpt_debt rd INNER JOIN ovst o ON o.vn = rd.vn WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
UNION ALL SELECT 'fn_tr_detail (สะพานโอน-เคลียร์บิล)', COUNT(DISTINCT tr.vn) FROM opd_opi_fn_tr_list tr INNER JOIN opd_opi_fn_tr_detail td ON td.opd_opi_fn_tr_list_id = tr.opd_opi_fn_tr_list_id INNER JOIN ovst o ON o.vn = tr.vn WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
UNION ALL SELECT 'fn_cr_detail (รายละเอียดเคลียร์บิล)', COUNT(DISTINCT cr.vn) FROM opd_opi_fn_cr_list cr INNER JOIN opd_opi_fn_cr_detail cd ON cd.opd_opi_fn_cr_list_id = cr.opd_opi_fn_cr_list_id INNER JOIN ovst o ON o.vn = cr.vn WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
UNION ALL SELECT 'fin_summary (สรุปยอดการเงิน)', COUNT(DISTINCT fs.vn) FROM opd_opi_finance_summary fs INNER JOIN ovst o ON o.vn = fs.vn WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
UNION ALL SELECT 'vn_stat (ขาด debt_id_list)', COUNT(*) FROM vn_stat WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}' AND IFNULL(TRIM(debt_id_list), '') = ''
UNION ALL SELECT 'visit_pttype (EP)', COUNT(*) FROM visit_pttype vp INNER JOIN ovst o ON vp.vn = o.vn WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND vp.auth_code LIKE 'EP%'
UNION ALL SELECT 'fdh_fee_schedule (Ready พร้อมส่ง)', COUNT(DISTINCT f.vn) FROM fdh_fee_schedule f INNER JOIN ovst o ON o.vn = f.vn WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND f.fdh_fee_schedule_check_req = 'Ready';`;

      const simpleDocCode = /^[0-9A-Za-z_-]{2,15}$/.test(cfg.doctor) ? cfg.doctor : '';
      const docValForUpdate = simpleDocCode ? qStrOrEmpty(simpleDocCode) : `(${doctorLookupSQL})`;
      const fixPatientAddrSteps = buildPatientAddrSteps(selected, spCfg.patChunk);

      // F103 Catch-All: ซ่อม patient.chwpart/amppart/tmbpart ที่ยังว่าง/NULL/ไม่ใช่เลข 2 หลัก โดยอิงรหัสพื้นที่หลักของหน่วยบริการนั้นเอง (ไม่ hardcode)
      const domAddr = getFacilityDefaultAddr(allVisits.length ? allVisits : selected);
      const defChwExpr = domAddr
        ? qStrOrEmpty(domAddr.chw)
        : `IFNULL((SELECT LEFT(TRIM(aid), 2) FROM vn_stat WHERE TRIM(IFNULL(aid, '')) REGEXP '^[0-9]{6}$' AND LEFT(TRIM(aid), 2) != '00' GROUP BY LEFT(TRIM(aid), 2) ORDER BY COUNT(*) DESC LIMIT 1), '10')`;
      const defAmpExpr = domAddr
        ? qStrOrEmpty(domAddr.amp)
        : `IFNULL((SELECT SUBSTRING(TRIM(aid), 3, 2) FROM vn_stat WHERE TRIM(IFNULL(aid, '')) REGEXP '^[0-9]{6}$' AND SUBSTRING(TRIM(aid), 3, 2) != '00' GROUP BY SUBSTRING(TRIM(aid), 3, 2) ORDER BY COUNT(*) DESC LIMIT 1), '01')`;
      const defTmbExpr = domAddr
        ? qStrOrEmpty(domAddr.tmb)
        : `IFNULL((SELECT SUBSTRING(TRIM(aid), 5, 2) FROM vn_stat WHERE TRIM(IFNULL(aid, '')) REGEXP '^[0-9]{6}$' AND SUBSTRING(TRIM(aid), 5, 2) != '00' GROUP BY SUBSTRING(TRIM(aid), 5, 2) ORDER BY COUNT(*) DESC LIMIT 1), '01')`;

      const fixPatientAddrCatchAllSQL = `UPDATE patient
SET chwpart = CASE
      WHEN TRIM(IFNULL(chwpart, '')) REGEXP '^[0-9]{2}$' AND TRIM(chwpart) != '00' THEN TRIM(chwpart)
      WHEN TRIM(IFNULL(chwpart, '')) REGEXP '^[1-9]$' THEN LPAD(TRIM(chwpart), 2, '0')
      ELSE ${defChwExpr}
    END,
    amppart = CASE
      WHEN TRIM(IFNULL(amppart, '')) REGEXP '^[0-9]{2}$' AND TRIM(amppart) != '00' THEN TRIM(amppart)
      WHEN TRIM(IFNULL(amppart, '')) REGEXP '^[1-9]$' THEN LPAD(TRIM(amppart), 2, '0')
      WHEN TRIM(IFNULL(chwpart, '')) = '' OR TRIM(IFNULL(chwpart, '')) = '00' OR TRIM(IFNULL(chwpart, '')) = ${defChwExpr} THEN ${defAmpExpr}
      ELSE '01'
    END,
    tmbpart = CASE
      WHEN TRIM(IFNULL(tmbpart, '')) REGEXP '^[0-9]{2}$' AND TRIM(tmbpart) != '00' THEN TRIM(tmbpart)
      WHEN TRIM(IFNULL(tmbpart, '')) REGEXP '^[1-9]$' THEN LPAD(TRIM(tmbpart), 2, '0')
      WHEN TRIM(IFNULL(chwpart, '')) = '' OR TRIM(IFNULL(chwpart, '')) = '00' OR TRIM(IFNULL(chwpart, '')) = ${defChwExpr} THEN ${defTmbExpr}
      ELSE '01'
    END
WHERE EXISTS (SELECT 1 FROM ovst o WHERE o.hn = patient.hn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}')
  AND (
    NOT (TRIM(IFNULL(chwpart, '')) REGEXP '^[0-9]{2}$' AND TRIM(chwpart) != '00')
    OR NOT (TRIM(IFNULL(amppart, '')) REGEXP '^[0-9]{2}$' AND TRIM(amppart) != '00')
    OR NOT (TRIM(IFNULL(tmbpart, '')) REGEXP '^[0-9]{2}$' AND TRIM(tmbpart) != '00')
  );`;

      // L100 Guard: สิทธิ์มาตรฐาน สปสช. จริงจากตาราง pttype ของหน่วยบริการนั้น (กัน pttype=99/XXX ที่ สปสช. ตีกลับ L100)
      const defaultUcsPttypeSQL = `(SELECT pt.pttype FROM pttype pt WHERE IFNULL(pt.isuse, 'Y') = 'Y' AND IFNULL(TRIM(pt.hipdata_code), '') IN ('UCS', 'WEL') ORDER BY (pt.hipdata_code = 'UCS') DESC, (pt.pttype = '89') DESC, pt.pttype ASC LIMIT 1)`;

      // ซ่อม patient.pttype ที่ว่าง/NULL หรือ hipdata_code='XXX' จาก rightcode/inscl_hint ของ JHCIS (แบ่งชุดละ 40 คน)
      const buildPatientPttypeFixSteps = () => {
        const ptMap = new Map();
        selected.forEach(v => {
          if (v.cid && (v.rightcode || v.inscl_hint || v.auth_code || v.hosmain) && !ptMap.has(v.cid)) {
            ptMap.set(v.cid, {
              cid: v.cid,
              rightcode: v.rightcode || '',
              inscl_hint: v.inscl_hint || '',
              has_nhso: Boolean(v.auth_code || v.hosmain)
            });
          }
        });
        if (!ptMap.size) return [];
        const listAll = Array.from(ptMap.values());
        const CHUNK = spCfg.patChunk;
        const totalB = Math.ceil(listAll.length / CHUNK);
        const stepsOut = [];
        for (let i = 0; i < listAll.length; i += CHUNK) {
          const chunk = listAll.slice(i, i + CHUNK);
          const bNo = Math.floor(i / CHUNK) + 1;
          const bTag = totalB > 1 ? ` (ชุด ${bNo}/${totalB})` : '';
          const cids = chunk.map(x => qStr(x.cid)).join(', ');
          const rcCase = `CASE cid ${chunk.map(x => `WHEN ${qStr(x.cid)} THEN ${qStr(x.rightcode)}`).join(' ')} ELSE NULL END`;
          const insCase = `CASE cid ${chunk.map(x => `WHEN ${qStr(x.cid)} THEN ${qStr(x.inscl_hint)}`).join(' ')} ELSE NULL END`;
          const hasNhsoCase = `CASE cid ${chunk.map(x => `WHEN ${qStr(x.cid)} THEN ${x.has_nhso ? 1 : 0}`).join(' ')} ELSE 0 END`;
          stepsOut.push({
            label: `ซ่อมสิทธิ์ patient.pttype ที่ว่าง/XXX จากสิทธิ์ JHCIS (กัน L100${bTag})`,
            sql: `UPDATE patient
SET pttype = COALESCE(
  (SELECT pt.pttype FROM pttype pt
   WHERE IFNULL(pt.isuse, 'Y') = 'Y'
     AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON')
     AND (
       (${rcCase} IS NOT NULL AND (pt.pttype = ${rcCase} OR pt.nhso_code = ${rcCase} OR pt.pttype_std_code = ${rcCase}))
       OR (${insCase} IS NOT NULL AND pt.hipdata_code = ${insCase})
     )
   ORDER BY (${rcCase} IS NOT NULL AND pt.pttype = ${rcCase}) DESC,
            (${rcCase} IS NOT NULL AND pt.nhso_code = ${rcCase}) DESC,
            (${insCase} IS NOT NULL AND pt.hipdata_code = ${insCase}) DESC,
            (pt.pttype = '89') DESC, pt.pttype ASC
   LIMIT 1),
  IF(${hasNhsoCase} = 1, ${defaultUcsPttypeSQL}, pttype)
)
WHERE cid IN (${cids})
  AND NOT EXISTS (
    SELECT 1 FROM pttype pt2
    WHERE pt2.pttype = patient.pttype
      AND IFNULL(TRIM(pt2.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON')
  );`
          });
        }
        return stepsOut;
      };
      const fixPatientPttypeSteps = buildPatientPttypeFixSteps();

      // ซ่อม ovst.pttype และตารางลูกที่ติดสิทธิ์ 99/XXX ให้เป็นสิทธิ์ สปสช. ที่ถูกต้อง (กัน L100)
      const fixInvalidInsclSteps = [
        {
          label: `ซ่อม ovst.pttype ที่เป็น 99/XXX ให้ตรงสิทธิ์ สปสช. จริง (แก้ L100)`,
          sql: `UPDATE ovst
SET pttype = COALESCE(
  (SELECT p.pttype FROM patient p INNER JOIN pttype pt ON pt.pttype = p.pttype WHERE p.hn = ovst.hn AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON') LIMIT 1),
  ${defaultUcsPttypeSQL},
  pttype
)
WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND NOT EXISTS (SELECT 1 FROM fdh_fee_schedule f WHERE f.vn = ovst.vn AND f.fdh_fee_schedule_status = 'Y' AND IFNULL(LOWER(TRIM(f.fdh_status)), '') NOT IN ('canceled', 'cancelled', 'rejected', 'error', 'fail'))
  AND NOT EXISTS (SELECT 1 FROM pttype pt WHERE pt.pttype = ovst.pttype AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON'))
  AND (
    IFNULL(TRIM(hospmain), '') != ''
    OR EXISTS (SELECT 1 FROM visit_pttype vp WHERE vp.vn = ovst.vn AND IFNULL(TRIM(vp.auth_code), '') != '')
    OR EXISTS (SELECT 1 FROM patient p INNER JOIN pttype pt ON pt.pttype = p.pttype WHERE p.hn = ovst.hn AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON'))
  );`
        },
        {
          label: `ซิงก์ visit_pttype.pttype ให้ตรง ovst.pttype (แก้ L100)`,
          sql: `UPDATE visit_pttype
SET pttype = (SELECT o.pttype FROM ovst o WHERE o.vn = visit_pttype.vn LIMIT 1)
WHERE EXISTS (
    SELECT 1 FROM ovst o INNER JOIN pttype pt ON pt.pttype = o.pttype
    WHERE o.vn = visit_pttype.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
      AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON')
      AND o.pttype != IFNULL(visit_pttype.pttype, '')
  )
  AND NOT EXISTS (SELECT 1 FROM pttype pt2 WHERE pt2.pttype = visit_pttype.pttype AND IFNULL(TRIM(pt2.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON'))
  AND NOT EXISTS (
    SELECT 1 FROM (SELECT vn, pttype FROM visit_pttype GROUP BY vn, pttype) dup
    INNER JOIN ovst o2 ON o2.vn = dup.vn
    WHERE dup.vn = visit_pttype.vn AND dup.pttype = o2.pttype
  );`
        },
        {
          label: `ซิงก์ opitemrece.pttype ให้ตรง ovst.pttype`,
          sql: `UPDATE opitemrece
SET pttype = (SELECT o.pttype FROM ovst o WHERE o.vn = opitemrece.vn LIMIT 1)
WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND EXISTS (
    SELECT 1 FROM ovst o INNER JOIN pttype pt ON pt.pttype = o.pttype
    WHERE o.vn = opitemrece.vn AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON')
      AND o.pttype != IFNULL(opitemrece.pttype, '')
  )
  AND NOT EXISTS (SELECT 1 FROM pttype pt2 WHERE pt2.pttype = opitemrece.pttype AND IFNULL(TRIM(pt2.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON'));`
        },
        {
          label: `ซิงก์ rcpt_debt.pttype และ opd_opi_fn_cr_list.pttype ให้ตรง ovst.pttype`,
          sql: `UPDATE rcpt_debt
SET pttype = (SELECT o.pttype FROM ovst o WHERE o.vn = rcpt_debt.vn LIMIT 1)
WHERE EXISTS (
    SELECT 1 FROM ovst o INNER JOIN pttype pt ON pt.pttype = o.pttype
    WHERE o.vn = rcpt_debt.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
      AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON')
      AND o.pttype != IFNULL(rcpt_debt.pttype, '')
  )
  AND NOT EXISTS (SELECT 1 FROM pttype pt2 WHERE pt2.pttype = rcpt_debt.pttype AND IFNULL(TRIM(pt2.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON'));`
        },
        {
          label: `ซิงก์ opd_opi_fn_cr_list.pttype ให้ตรง ovst.pttype`,
          sql: `UPDATE opd_opi_fn_cr_list
SET pttype = (SELECT o.pttype FROM ovst o WHERE o.vn = opd_opi_fn_cr_list.vn LIMIT 1)
WHERE EXISTS (
    SELECT 1 FROM ovst o INNER JOIN pttype pt ON pt.pttype = o.pttype
    WHERE o.vn = opd_opi_fn_cr_list.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
      AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON')
      AND o.pttype != IFNULL(opd_opi_fn_cr_list.pttype, '')
  )
  AND NOT EXISTS (SELECT 1 FROM pttype pt2 WHERE pt2.pttype = opd_opi_fn_cr_list.pttype AND IFNULL(TRIM(pt2.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON'));`
        },
        {
          label: `ซิงก์ opd_opi_finance_summary.pttype ให้ตรง ovst.pttype`,
          sql: `UPDATE opd_opi_finance_summary
SET pttype = (SELECT o.pttype FROM ovst o WHERE o.vn = opd_opi_finance_summary.vn LIMIT 1)
WHERE EXISTS (
    SELECT 1 FROM ovst o INNER JOIN pttype pt ON pt.pttype = o.pttype
    WHERE o.vn = opd_opi_finance_summary.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
      AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON')
      AND o.pttype != IFNULL(opd_opi_finance_summary.pttype, '')
  )
  AND NOT EXISTS (SELECT 1 FROM pttype pt2 WHERE pt2.pttype = opd_opi_finance_summary.pttype AND IFNULL(TRIM(pt2.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON'));`
        },
        {
          label: `ซิงก์ incoth.pttype ให้ตรง ovst.pttype`,
          sql: `UPDATE incoth
SET pttype = (SELECT o.pttype FROM ovst o WHERE o.vn = incoth.vn LIMIT 1)
WHERE EXISTS (
    SELECT 1 FROM ovst o INNER JOIN pttype pt ON pt.pttype = o.pttype
    WHERE o.vn = incoth.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
      AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON')
      AND o.pttype != IFNULL(incoth.pttype, '')
  )
  AND NOT EXISTS (SELECT 1 FROM pttype pt2 WHERE pt2.pttype = incoth.pttype AND IFNULL(TRIM(pt2.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON'));`
        }
      ];

      const fixRealItemRows = [];
      if ((cfg.chargeMode === 'auto' || cfg.chargeMode === 'adp_only') && selected.length) {
        selected.forEach(v => {
          const effDate = cfg.overrideDate || v.vstdate;
          const visitItemDedup = new Map();
          (v.items || []).forEach((it) => {
            const dcode = (it.drugcode || '').trim();
            if (!dcode) return;
            const catM = (itemCatalogMap[dcode] || {}).match || null;
            const effAdp = (catM && catM.kind === 'ADP' ? catM.code : '') || it.adpcode || '';
            const effTmt = (catM && (catM.kind === 'TMT' || catM.kind === 'TTMT') ? catM.code : '') || it.tmtcode || '';
            if (cfg.chargeMode === 'adp_only' && !effAdp && (effTmt || it.drugtype === '01' || it.drugtype === '10')) return;
            const dedupKey = effAdp ? `ADP:${effAdp}` : (effTmt ? `TMT:${effTmt}` : `CODE:${dcode}`);
            const qty = Math.max(1, Number(it.qty || 1));
            const up = Number(it.unitprice || 0);
            const prev = visitItemDedup.get(dedupKey);
            if (prev) {
              prev.qty += qty;
              if (prev.unitprice <= 0 && up > 0) prev.unitprice = up;
            } else {
              visitItemDedup.set(dedupKey, {
                drugcode: dcode,
                drugname: it.drugname || '',
                code24: it.code24 || '',
                tmtcode: effTmt,
                adpcode: effAdp,
                qty,
                unitprice: up
              });
            }
          });
          let idx = 0;
          visitItemDedup.forEach((it) => {
            idx += 1;
            fixRealItemRows.push(`  SELECT ${qStr(v.cid)} AS cid, ${qStr(effDate)} AS vstdate, ${Math.min(idx, 120)} AS item_no, ${qStr(it.drugcode)} AS drugcode, ${qStr(it.drugname)} AS drugname, ${qStr(it.code24)} AS code24, ${qStr(it.tmtcode)} AS tmtcode, ${qStr(it.adpcode)} AS adpcode, ${qNum(it.qty, '1')} AS qty, ${qNum(it.unitprice, '0')} AS unitprice`);
          });
        });
      }
      const fixMatchedPriceExpr = cfg.defaultPrice > 0
        ? `IF(dedup.unitprice > 0, dedup.unitprice, IF(IFNULL(dedup.item_price, 0) > 0, dedup.item_price, ${cfg.defaultPrice}))`
        : `IF(dedup.unitprice > 0, dedup.unitprice, IF(IFNULL(dedup.item_price, 0) > 0, dedup.item_price, 50))`;

      const drugMatchBranchSQL = cfg.chargeMode === 'adp_only'
        ? 'NULL'
        : `(SELECT d.icode FROM drugitems d WHERE d.istatus = 'Y' AND IFNULL(TRIM(d.income), '') != '' AND ${drugValidCond} AND ((src.code24 IS NOT NULL AND d.did = src.code24)${safeTmtCol ? ` OR (src.tmtcode IS NOT NULL AND d.${safeTmtCol} = src.tmtcode)` : ''} OR d.icode = src.drugcode OR (src.drugname IS NOT NULL AND TRIM(d.name) = src.drugname)) ORDER BY (src.code24 IS NOT NULL AND d.did = src.code24) DESC${safeTmtCol ? `, (src.tmtcode IS NOT NULL AND d.${safeTmtCol} = src.tmtcode) DESC` : ''} LIMIT 1)`;

      const buildFixMappedChunkSQL = (rowsChunk) => `INSERT INTO opitemrece (hos_guid, vn, hn, icode, qty, unitprice, sum_price, cost, income, paidst, pttype, vstdate, vsttime, rxdate, rxtime, doctor, staff, hcode, dep_code, finance_number, item_no)
SELECT CONCAT('{', UPPER(UUID()), '}'), dedup.vn, dedup.hn, dedup.icode, dedup.qty, ${fixMatchedPriceExpr}, dedup.qty * (${fixMatchedPriceExpr}), 0, dedup.income, '02', dedup.pttype, dedup.vstdate, dedup.vsttime, dedup.vstdate, dedup.vsttime, dedup.doctor, dedup.staff, dedup.hcode, dedup.main_dep, '1', dedup.item_no
FROM (
  SELECT o.vn, o.hn, mapped.matched_icode AS icode,
    COALESCE(NULLIF(TRIM(n_it.income), ''), NULLIF(TRIM(d_it.income), ''), '12') AS income,
    IF(n_it.icode IS NOT NULL, IFNULL(n_it.price, 0), IFNULL(d_it.unitprice, 0)) AS item_price,
    COALESCE(NULLIF(TRIM(n_it.nhso_adp_code), ''), NULLIF(TRIM(d_it.${safeTmtCol}), ''), '') AS stdcode,
    mapped.qty, mapped.unitprice, mapped.item_no,
    o.pttype, o.vstdate, o.vsttime, COALESCE(NULLIF(TRIM(o.doctor), ''), doc.doctor_code) AS doctor, o.staff, o.hcode, o.main_dep,
    ROW_NUMBER() OVER (PARTITION BY o.vn, COALESCE(NULLIF(TRIM(n_it.nhso_adp_code), ''), NULLIF(TRIM(d_it.${safeTmtCol}), ''), mapped.matched_icode) ORDER BY mapped.item_no ASC) AS rn_std
  FROM (
    SELECT src.cid, src.vstdate, src.item_no, src.qty, src.unitprice,
      COALESCE(
        (SELECT n.icode FROM nondrugitems n WHERE n.istatus = 'Y' AND IFNULL(TRIM(n.income), '') != '' AND n.income NOT IN ('01', '02') AND ${nondrugValidCond} AND IFNULL(n.nhso_adp_code, '') != '55010' AND ((src.adpcode IS NOT NULL AND (n.nhso_adp_code = src.adpcode OR n.billcode = src.adpcode)) OR n.icode = src.drugcode OR n.nhso_adp_code = src.drugcode OR n.billcode = src.drugcode OR (src.drugname IS NOT NULL AND TRIM(n.name) = src.drugname)) ORDER BY (src.adpcode IS NOT NULL AND n.nhso_adp_code = src.adpcode) DESC, (n.icode = src.drugcode) DESC LIMIT 1),
        ${drugMatchBranchSQL}
      ) AS matched_icode
    FROM (${rowsChunk.join('\n  UNION ALL\n')}) src
  ) mapped
  INNER JOIN patient p ON p.cid = mapped.cid
  INNER JOIN ovst o ON o.hn = p.hn AND o.vstdate = mapped.vstdate
  CROSS JOIN (${doctorLookupSQL}) doc
  LEFT JOIN nondrugitems n_it ON n_it.icode = mapped.matched_icode
  LEFT JOIN drugitems d_it ON d_it.icode = mapped.matched_icode
  WHERE mapped.matched_icode IS NOT NULL
    AND (n_it.icode IS NOT NULL OR d_it.icode IS NOT NULL)
    AND NOT EXISTS (
      SELECT 1 FROM opitemrece x
      LEFT JOIN nondrugitems nx ON nx.icode = x.icode
      LEFT JOIN drugitems dx ON dx.icode = x.icode
      WHERE x.vn = o.vn
        AND (
          x.icode = mapped.matched_icode
          OR (
            COALESCE(NULLIF(TRIM(n_it.nhso_adp_code), ''), NULLIF(TRIM(d_it.${safeTmtCol}), ''), '') != ''
            AND COALESCE(NULLIF(TRIM(nx.nhso_adp_code), ''), NULLIF(TRIM(dx.${safeTmtCol}), ''), '') = COALESCE(NULLIF(TRIM(n_it.nhso_adp_code), ''), NULLIF(TRIM(d_it.${safeTmtCol}), ''), '')
          )
        )
    )
) dedup
WHERE dedup.rn_std = 1;`;

      const fixMappedRealItemSteps = [];
      const FIX_ITEM_CHUNK = spCfg.itemChunk;
      for (let i = 0; i < fixRealItemRows.length; i += FIX_ITEM_CHUNK) {
        const chunk = fixRealItemRows.slice(i, i + FIX_ITEM_CHUNK);
        const batchNo = Math.floor(i / FIX_ITEM_CHUNK) + 1;
        const totalBatches = Math.ceil(fixRealItemRows.length / FIX_ITEM_CHUNK);
        fixMappedRealItemSteps.push({
          label: totalBatches > 1
            ? `ลงรายการยา/บริการจริงจาก JHCIS ที่มีรหัสมาตรฐานครบ (ชุด ${batchNo}/${totalBatches})`
            : `ลงเฉพาะรายการยา/บริการจาก JHCIS ที่มีรหัสมาตรฐานครบ`,
          sql: buildFixMappedChunkSQL(chunk)
        });
      }

      // ชุดเตรียมรหัสมาตรฐานฐานกลาง (ใช้ร่วมกันทั้งปุ่มนำเข้าและปุ่มซ่อม)
      const catalogPrepSteps = [
        ...fixPatientAddrSteps,
        ...fixPatientPttypeSteps,
        {
          label: `ปรับหมวด nondrugitems ตามรหัสมาตรฐาน ADP (55→12, 62→13, 58→15 กัน L108)`,
          sql: fixNondrug55SQL
        },
        ...(syncNondrugStdCodeSQL ? [{
          label: `เติมรหัสมาตรฐาน ADP สปสช. จริงเข้า nondrugitems จาก Service Catalog`,
          sql: syncNondrugStdCodeSQL
        }] : []),
        {
          label: `ซิงก์ drugitems.sks_drug_code จาก tpu_code_list / ttmt_code (แก้ Chad.STDCODE ยาว่าง)`,
          sql: syncDrugSksInternalSQL
        },
        {
          label: `ล้างรูปแบบรหัสมาตรฐาน nondrugitems ที่มีอักขระแปลกปลอม (กัน F115)`,
          sql: fixF115NondrugSQL
        },
        {
          label: `ล้างรูปแบบรหัสมาตรฐาน drugitems ที่มีอักขระแปลกปลอม (กัน F115)`,
          sql: fixF115DrugSQL
        },
        ...(syncDrugStdCodeSQL ? [{
          label: `เติมรหัสมาตรฐานยา sks_drug_code/TMT เข้า drugitems จาก Service Catalog`,
          sql: syncDrugStdCodeSQL
        }] : [])
      ];

      // ชุดเติมเลข EP / Auth Code อัตโนมัติ (แบ่งชุดละ 40 คน จับคู่ cid + vstdate ใช้ร่วมกันทั้งนำเข้าและซ่อม)
      const buildEpSyncSteps = (includeAgent, includeConfirm) => {
        const epOnly = selected.filter(v => v.auth_code);
        if (!epOnly.length) return [];
        const epDedupMap = new Map();
        epOnly.forEach(v => {
          const eff = cfg.overrideDate || v.vstdate;
          epDedupMap.set(`${eff}_${v.cid}`, {
            vstdate: eff,
            cid: v.cid,
            auth_code: v.auth_code,
            nhso_seq: v.nhso_seq || '',
            paid_money: Number(v.paid_money || 0)
          });
        });
        const epList = Array.from(epDedupMap.values());
        const EP_CHUNK = spCfg.epChunk;
        const totalEpBatches = Math.ceil(epList.length / EP_CHUNK);
        const out = [];
        for (let i = 0; i < epList.length; i += EP_CHUNK) {
          const chunk = epList.slice(i, i + EP_CHUNK);
          const bNo = Math.floor(i / EP_CHUNK) + 1;
          const bTag = totalEpBatches > 1 ? ` (ชุด ${bNo}/${totalEpBatches})` : '';
          const epRows = chunk.map(e =>
            `  SELECT ${qStr(e.vstdate)} AS vstdate, ${qStr(e.cid)} AS cid, ${qStr(e.auth_code)} AS auth_code`
          ).join('\n  UNION ALL\n');

          out.push({
            label: `เติมเลข EP / Auth Code เข้า visit_pttype จาก JHCIS อัตโนมัติ${bTag}`,
            sql: `INSERT INTO visit_pttype (vn, pttype, pttype_number, pttype_order, staff, pttypeno, hospmain, hospsub, auth_code, claim_code, finance_clear_ok, debt_amount, update_datetime, hos_guid)
SELECT o.vn, LEFT(COALESCE(NULLIF(TRIM(o.pttype), ''), '99'), 2), 1, 1, LEFT(IFNULL(o.staff, ''), 25), LEFT(IFNULL(o.pttypeno, ''), 20), LEFT(IFNULL(o.hospmain, ''), 5), LEFT(IFNULL(o.hospsub, ''), 5), LEFT(ep.auth_code, 15), LEFT(ep.auth_code, 25), 'Y', 0, NOW(), CONCAT('{', UPPER(UUID()), '}')
FROM ovst o
INNER JOIN patient p ON p.hn = o.hn
INNER JOIN (${epRows}) ep ON ep.cid = p.cid AND ep.vstdate = o.vstdate
WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
ON DUPLICATE KEY UPDATE auth_code = IF(IFNULL(TRIM(visit_pttype.auth_code), '') = '' OR (LEFT(UPPER(TRIM(visit_pttype.auth_code)), 2) != 'EP' AND LEFT(UPPER(TRIM(VALUES(auth_code))), 2) = 'EP'), VALUES(auth_code), visit_pttype.auth_code), claim_code = IF(IFNULL(TRIM(visit_pttype.claim_code), '') = '' OR (LEFT(UPPER(TRIM(visit_pttype.claim_code)), 2) != 'EP' AND LEFT(UPPER(TRIM(VALUES(claim_code))), 2) = 'EP'), VALUES(claim_code), visit_pttype.claim_code), finance_clear_ok = 'Y', debt_amount = 0, update_datetime = NOW();`
          });
        }

        if (includeAgent) {
          out.push({
            label: `เติมประวัติ EP เข้า nhso_smartcard_agent ทั้งช่วงวันที่ในคำสั่งเดียว`,
            sql: `INSERT INTO nhso_smartcard_agent (nhso_smartcard_agent_id, vn, pid, claim_type, created_datetime, claim_code)
SELECT m.max_id + ROW_NUMBER() OVER (ORDER BY o.vstdate ASC, o.vsttime ASC, o.vn ASC), o.vn, p.cid, ${qStrOrEmpty(cfg.claimType)}, CONCAT(o.vstdate, ' ', o.vsttime), vp.auth_code
FROM ovst o
INNER JOIN patient p ON p.hn = o.hn
INNER JOIN visit_pttype vp ON vp.vn = o.vn
CROSS JOIN (SELECT IFNULL(MAX(nhso_smartcard_agent_id), 0) AS max_id FROM nhso_smartcard_agent) m
WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND IFNULL(TRIM(vp.auth_code), '') != ''
  AND NOT EXISTS (SELECT 1 FROM nhso_smartcard_agent x WHERE x.vn = o.vn);`
          });
        }

        if (includeConfirm) {
          const hasAnyNhsoSeq = epList.some(e => e.nhso_seq);
          if (!hasAnyNhsoSeq) {
            out.push({
              label: `เติมประวัติปิดสิทธิ์เข้า nhso_confirm_privilege ทั้งช่วงวันที่ในคำสั่งเดียว`,
              sql: `INSERT INTO nhso_confirm_privilege (nhso_confirm_privilege_id, vn, nhso_seq, nhso_authen_code, nhso_requst_datetime, nhso_response_datetime, confirm_staff, nhso_status, nhso_total_amount, nhso_privilege_amount, nhso_cash_amount, pttype)
SELECT m.max_id + ROW_NUMBER() OVER (ORDER BY o.vstdate ASC, o.vsttime ASC, o.vn ASC), o.vn, NULL, LEFT(vp.auth_code, 20), CONCAT(o.vstdate, ' ', o.vsttime), CONCAT(o.vstdate, ' ', o.vsttime), o.staff, 'Y',
  IFNULL((SELECT SUM(IFNULL(op.sum_price, 0)) FROM opitemrece op WHERE op.vn = o.vn), 0),
  GREATEST(IFNULL((SELECT SUM(IFNULL(op.sum_price, 0)) FROM opitemrece op WHERE op.vn = o.vn), 0) - IFNULL(vs.paid_money, 0), 0),
  IFNULL(vs.paid_money, 0), LEFT(COALESCE(NULLIF(TRIM(o.pttype), ''), '99'), 2)
FROM ovst o
INNER JOIN visit_pttype vp ON vp.vn = o.vn
LEFT JOIN vn_stat vs ON vs.vn = o.vn
CROSS JOIN (SELECT IFNULL(MAX(nhso_confirm_privilege_id), 0) AS max_id FROM nhso_confirm_privilege) m
WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND IFNULL(TRIM(vp.auth_code), '') != ''
  AND NOT EXISTS (SELECT 1 FROM nhso_confirm_privilege x WHERE x.vn = o.vn);`
            });
          } else {
            for (let i = 0; i < epList.length; i += EP_CHUNK) {
              const chunk = epList.slice(i, i + EP_CHUNK);
              const bNo = Math.floor(i / EP_CHUNK) + 1;
              const bTag = totalEpBatches > 1 ? ` (ชุด ${bNo}/${totalEpBatches})` : '';
              const cRows = chunk.map(e =>
                `  SELECT ${qStr(e.vstdate)} AS vstdate, ${qStr(e.cid)} AS cid, ${qStr(e.auth_code)} AS auth_code, ${qStr(e.nhso_seq)} AS nhso_seq, ${qNum(e.paid_money, '0')} AS paid_money`
              ).join('\n  UNION ALL\n');
              out.push({
                label: `เติมประวัติปิดสิทธิ์เข้า nhso_confirm_privilege จาก JHCIS${bTag}`,
                sql: `INSERT INTO nhso_confirm_privilege (nhso_confirm_privilege_id, vn, nhso_seq, nhso_authen_code, nhso_requst_datetime, nhso_response_datetime, confirm_staff, nhso_status, nhso_total_amount, nhso_privilege_amount, nhso_cash_amount, pttype)
SELECT m.max_id + ROW_NUMBER() OVER (ORDER BY o.vstdate ASC, o.vsttime ASC, o.vn ASC), o.vn, ep.nhso_seq, LEFT(ep.auth_code, 20), CONCAT(o.vstdate, ' ', o.vsttime), CONCAT(o.vstdate, ' ', o.vsttime), o.staff, 'Y',
  IFNULL((SELECT SUM(IFNULL(op.sum_price, 0)) FROM opitemrece op WHERE op.vn = o.vn), 0),
  GREATEST(IFNULL((SELECT SUM(IFNULL(op.sum_price, 0)) FROM opitemrece op WHERE op.vn = o.vn), 0) - ep.paid_money, 0),
  ep.paid_money, LEFT(COALESCE(NULLIF(TRIM(o.pttype), ''), '99'), 2)
FROM ovst o
INNER JOIN patient p ON p.hn = o.hn
INNER JOIN (${cRows}) ep ON ep.cid = p.cid AND ep.vstdate = o.vstdate
CROSS JOIN (SELECT IFNULL(MAX(nhso_confirm_privilege_id), 0) AS max_id FROM nhso_confirm_privilege) m
WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND NOT EXISTS (SELECT 1 FROM nhso_confirm_privilege x WHERE x.vn = o.vn);`
              });
            }
          }
        }
        return out;
      };

      const ensureVisitPttypeBaseSQL = `INSERT INTO visit_pttype (vn, pttype, pttype_number, pttype_order, staff, pttypeno, hospmain, hospsub, finance_clear_ok, debt_amount, update_datetime, hos_guid)
SELECT o.vn, LEFT(COALESCE(NULLIF(TRIM(o.pttype), ''), '99'), 2), 1, 1, LEFT(IFNULL(o.staff, ''), 25), LEFT(IFNULL(o.pttypeno, ''), 20), LEFT(IFNULL(o.hospmain, ''), 5), LEFT(IFNULL(o.hospsub, ''), 5), 'Y', 0, NOW(), CONCAT('{', UPPER(UUID()), '}')
FROM ovst o
WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}'
  AND NOT EXISTS (SELECT 1 FROM visit_pttype x WHERE x.vn = o.vn);`;

      // ชุดค่ารักษา + สายใบแจ้งหนี้ INVOICE_NO เต็มระบบ (ใช้ตัวเดียวกันเป๊ะทั้งปุ่มนำเข้าและปุ่มซ่อม!)
      const fullBillingChainSteps = [
        {
          label: `ตัดรายการ opitemrece ที่ขาดรหัสมาตรฐานออก (กัน Chad.STDCODE ว่าง)`,
          sql: cleanMissingStdCodeOpitemreceSQL
        },
        ...fixMappedRealItemSteps,
        {
          label: `เติมค่าบริการ OPD มาตรฐาน (55020) ให้ Visit ที่ยังไม่มีรายการ`,
          sql: `INSERT INTO opitemrece (hos_guid, vn, hn, icode, qty, unitprice, sum_price, cost, income, paidst, pttype, vstdate, vsttime, rxdate, rxtime, doctor, staff, hcode, dep_code, finance_number, item_no) SELECT CONCAT('{', UPPER(UUID()), '}'), o.vn, o.hn, def_item.icode, 1, ${fallbackPriceExpr}, ${fallbackPriceExpr}, 0, def_item.income, '02', o.pttype, o.vstdate, o.vsttime, o.vstdate, o.vsttime, COALESCE(NULLIF(TRIM(o.doctor), ''), doc.doctor_code), o.staff, o.hcode, o.main_dep, '1', 1 FROM ovst o CROSS JOIN (${doctorLookupSQL}) doc CROSS JOIN (${defaultItemLookupSQL}) def_item WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND NOT EXISTS (SELECT 1 FROM opitemrece x WHERE x.vn = o.vn);`
        },
        {
          label: `ซิงก์หมวด opitemrece ให้ตรง nondrugitems มาตรฐาน (กัน L108 ทุกหมวด) + เติม doctor/paidst`,
          sql: `UPDATE opitemrece SET income = IFNULL((SELECT n.income FROM nondrugitems n WHERE n.icode = opitemrece.icode AND IFNULL(TRIM(n.income), '') != '' LIMIT 1), income), doctor = IF(IFNULL(TRIM(doctor), '') = '', ${docValForUpdate}, doctor), paidst = IF(IFNULL(TRIM(paidst), '') = '', '02', paidst) WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}';`
        },
        {
          label: `ตัดรายการ opitemrece ที่มี STDCODE ซ้ำใน Visit เดียวกัน (แก้ S140 ถาวร)`,
          sql: dedupOpitemreceStdCodeSQL
        },
        {
          label: `สร้างใบแจ้งหนี้ rcpt_debt (แก้ Cha/Chad.INVOICE_NO = 0)`,
          sql: rcptDebtInsertSQL
        },
        {
          label: `อัปเดตยอดรวมและเลขใบแจ้งหนี้ใน rcpt_debt`,
          sql: rcptDebtUpdateAmtSQL
        },
        {
          label: `ล้างหมวดเก่าที่ค้างใน rcpt_debt_detail`,
          sql: rcptDebtDetailCleanSQL
        },
        {
          label: `สร้าง/อัปเดต rcpt_debt_detail รวมยอดตามหมวด`,
          sql: rcptDebtDetailUpsertSQL
        },
        {
          label: `สร้างหัวรายการโอนค่ารักษา (opd_opi_fn_tr_list)`,
          sql: fnTrListInsertSQL
        },
        {
          label: `ซิงก์ยอดโอนใน opd_opi_fn_tr_list ให้ตรงรายการล่าสุด`,
          sql: fnTrListSyncAmtSQL
        },
        {
          label: `ล้าง hos_guid โอนที่รายการเดิมถูกลบออก`,
          sql: fnGuidCleanOrphanSQL
        },
        {
          label: `ผูก hos_guid รายการโอน (opd_opi_hos_guid_transfer)`,
          sql: fnGuidTransferInsertSQL
        },
        {
          label: `สร้างหัวใบเคลียร์ยอดผูกเลขบิล (opd_opi_fn_cr_list)`,
          sql: fnCrListInsertSQL
        },
        {
          label: `ซิงก์ยอดเคลียร์ใน opd_opi_fn_cr_list ให้ตรงรายการล่าสุด`,
          sql: fnCrListSyncAmtSQL
        },
        {
          label: `ล้างแถวเก่าที่ยอด/หมวดเปลี่ยนใน opd_opi_fn_tr_detail`,
          sql: fnTrDetailCleanStaleSQL
        },
        {
          label: `สร้างสะพานเชื่อมโอน-เคลียร์บิล (opd_opi_fn_tr_detail — แก้ INVOICE_NO = 0)`,
          sql: fnTrDetailInsertSQL
        },
        {
          label: `ล้างแถวเก่าที่ยอด/หมวดเปลี่ยนใน opd_opi_fn_cr_detail`,
          sql: fnCrDetailCleanStaleSQL
        },
        {
          label: `สร้างรายละเอียดเคลียร์ยอดตามหมวด (opd_opi_fn_cr_detail)`,
          sql: fnCrDetailInsertSQL
        },
        {
          label: `ล้างแถวเก่าที่ยอด/หมวดเปลี่ยนใน opd_opi_finance_summary`,
          sql: finSummaryCleanStaleSQL
        },
        {
          label: `สร้างสรุปยอดปิดการเงินต่อหมวด (opd_opi_finance_summary)`,
          sql: finSummaryInsertSQL
        },
        {
          label: `ผูก opitemrece.finance_number ตรงชุดโอน + ตั้ง print = Y`,
          sql: opitemreceBindDebtSQL
        },
        {
          label: `ล้าง opitemrece_inv ค้างเก่าที่ยังไม่ส่ง FDH`,
          sql: opitemreceInvCleanSQL
        },
        {
          label: `ล้างหมวดเก่าที่ค้างใน incoth`,
          sql: incothCleanSQL
        },
        {
          label: `สร้าง/อัปเดต incoth มาตรฐาน EHP`,
          sql: incothUpsertSQL
        },
        {
          label: `อัปเดตเลขรันใบแจ้งหนี้ล่าสุดใน serial`,
          sql: serialSyncSQL
        }
      ];

      const finalVnStatUpdateSQL = `UPDATE vn_stat SET pttype = IFNULL((SELECT o.pttype FROM ovst o INNER JOIN pttype pt ON pt.pttype = o.pttype WHERE o.vn = vn_stat.vn AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON') LIMIT 1), pttype), dx_doctor = IF(IFNULL(TRIM(dx_doctor), '') = '', ${docValForUpdate}, dx_doctor), income = IFNULL((SELECT SUM(IFNULL(sum_price, 0)) FROM opitemrece WHERE opitemrece.vn = vn_stat.vn), income), item_money = IFNULL((SELECT SUM(IFNULL(sum_price, 0)) FROM opitemrece WHERE opitemrece.vn = vn_stat.vn), item_money), uc_money = GREATEST(IFNULL((SELECT SUM(IFNULL(sum_price, 0)) FROM opitemrece WHERE opitemrece.vn = vn_stat.vn), income) - IFNULL(paid_money, 0), 0), debt_id_list = IFNULL((SELECT CAST(MIN(debt_id) AS CHAR) FROM rcpt_debt WHERE rcpt_debt.vn = vn_stat.vn), debt_id_list), rcp_no = IF(EXISTS (SELECT 1 FROM rcpt_debt WHERE rcpt_debt.vn = vn_stat.vn), NULL, rcp_no), rcpno_list = IF(EXISTS (SELECT 1 FROM rcpt_debt WHERE rcpt_debt.vn = vn_stat.vn), '''''', rcpno_list), aid = IFNULL((SELECT IF(LENGTH(CONCAT(TRIM(IFNULL(chwpart,'')), TRIM(IFNULL(amppart,'')), TRIM(IFNULL(tmbpart,'')))) = 6 AND TRIM(IFNULL(chwpart,'')) != '00' AND TRIM(IFNULL(amppart,'')) != '00' AND TRIM(IFNULL(tmbpart,'')) != '00', CONCAT(TRIM(chwpart), TRIM(amppart), TRIM(tmbpart)), NULL) FROM patient WHERE patient.hn = vn_stat.hn LIMIT 1), aid), moopart = IF(IFNULL(TRIM(moopart), '') = '', IFNULL((SELECT TRIM(moopart) FROM patient WHERE patient.hn = vn_stat.hn LIMIT 1), moopart), moopart) WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}';`;

      // ---------------- ชุดปุ่มซ่อม 13 แฟ้มย้อนหลัง ----------------
      const rawFixSteps = [
        ...catalogPrepSteps,
        {
          label: `ซ่อมที่อยู่ patient ที่ยังว่าง/NULL/ไม่ใช่เลข 2 หลัก อัตโนมัติ (กัน F103 ทุกเคส)`,
          sql: fixPatientAddrCatchAllSQL
        },
        {
          label: `ซ่อม ovst: เติม doctor + at_hospital/PCU (${minDate} ถึง ${maxDate})`,
          sql: `UPDATE ovst SET doctor = IF(IFNULL(TRIM(doctor), '') = '', ${docValForUpdate}, doctor), at_hospital = IFNULL(NULLIF(TRIM(at_hospital), ''), 'Y'), anonymous_visit = IFNULL(NULLIF(TRIM(anonymous_visit), ''), 'N'), oldcode = IFNULL(NULLIF(TRIM(oldcode), ''), 'PCU') WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}';`
        },
        ...fixInvalidInsclSteps,
        {
          label: `ซ่อม opdscreen: ปัดเศษส่วนสูงเป็นจำนวนเต็ม + ล้างค่าผิดปกติ (กัน Opd.HEIGHT)`,
          sql: fixOpdHeightSQL
        },
        {
          label: `ซ่อม ovstdiag: เติม doctor (Diagnosis.PROFESSION)`,
          sql: `UPDATE ovstdiag SET doctor = ${docValForUpdate} WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}' AND IFNULL(TRIM(doctor), '') = '';`
        },
        {
          label: `ซ่อม ovst_seq: เติม er_pt_type = 3 ให้ออก aer.UCAE = N (กัน M101)`,
          sql: `UPDATE ovst_seq SET er_pt_type = 3 WHERE EXISTS (SELECT 1 FROM ovst o WHERE o.vn = ovst_seq.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}') AND (er_pt_type IS NULL OR er_pt_type = 0);`
        },
        ...fullBillingChainSteps,
        {
          label: `สร้างแถว visit_pttype ตั้งต้นให้ Visit ที่ยังไม่มีแถวสิทธิ์`,
          sql: ensureVisitPttypeBaseSQL
        },
        ...buildEpSyncSteps(true, true),
        {
          label: `อัปเดต visit_pttype ปิดสถานะการเงิน (finance_clear_ok = Y)`,
          sql: visitPttypeClearSQL
        },
        {
          label: `อัปเดต ovst_seq ตั้งค่า finance_status_flag = 2`,
          sql: ovstSeqFinFlagSQL
        },
        {
          label: `อัปเดต vn_stat: debt_id_list + ยอดเงิน + aid 6 หลัก + ล้าง rcp_no`,
          sql: finalVnStatUpdateSQL
        },
        {
          label: `ตรวจ 13 แฟ้มอัตโนมัติในฐาน (อัปเดต Ready ให้รายการเดิมใน fdh_fee_schedule)`,
          sql: fdhCheckUpdateSQL
        },
        {
          label: `ตรวจ 13 แฟ้มอัตโนมัติในฐาน (ขึ้น Ready พร้อมส่งทันทีใน fdh_fee_schedule)`,
          sql: fdhCheckInsertSQL
        },
        {
          label: `อัปเดตเลขรัน fdh_fee_schedule_id ล่าสุดใน serial`,
          sql: fdhSerialSyncSQL
        }
      ];
      parts.fix_13f_steps = rawFixSteps.map((s, idx) => ({
        title: `ซ่อม ${idx + 1}/${rawFixSteps.length}: ${s.label}`,
        sql: s.sql
      }));

      if (!selected.length) {
        parts.full_steps = [];
        parts.ep_sync_steps = [];
        parts.ep_sync = '';
        const prevEl = document.getElementById('batchStepPreview');
        if (prevEl) prevEl.textContent = `นำเข้า 0 ขั้น | ซ่อม ${rawFixSteps.length} ขั้น`;
        renderSQLView(); return;
      }

      // ---------------- ชุดปุ่มนำเข้าใหม่ครบ 13 แฟ้ม (แบ่งชุดย่อย + ปิดสายใบแจ้งหนี้ INVOICE_NO เต็มระบบเหมือนปุ่มซ่อม) ----------------
      const pttypeExpr = cfg.pttypeMode === 'force'
        ? qStrOrEmpty(cfg.pttypeVal)
        : `COALESCE(
  IF(EXISTS (SELECT 1 FROM pttype pt0 WHERE pt0.pttype = p.pttype AND IFNULL(TRIM(pt0.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON')), p.pttype, NULL),
  (SELECT pt.pttype FROM pttype pt
   WHERE IFNULL(pt.isuse, 'Y') = 'Y'
     AND IFNULL(TRIM(pt.hipdata_code), '') NOT IN ('', 'XXX', '000', 'NON')
     AND (
       (src.rightcode IS NOT NULL AND (pt.pttype = src.rightcode OR pt.nhso_code = src.rightcode OR pt.pttype_std_code = src.rightcode))
       OR (src.inscl_hint IS NOT NULL AND pt.hipdata_code = src.inscl_hint)
     )
   ORDER BY (src.rightcode IS NOT NULL AND pt.pttype = src.rightcode) DESC,
            (src.rightcode IS NOT NULL AND pt.nhso_code = src.rightcode) DESC,
            (src.inscl_hint IS NOT NULL AND pt.hipdata_code = src.inscl_hint) DESC,
            (pt.pttype = '89') DESC, pt.pttype ASC
   LIMIT 1),
  IF((src.auth_code IS NOT NULL AND src.auth_code != '') OR (src.hospmain IS NOT NULL AND src.hospmain != ''), ${defaultUcsPttypeSQL}, NULL),
  NULLIF(p.pttype, ''),
  ${qStrOrEmpty(cfg.pttypeVal)}
)`;
      const dupCheck = allowMulti ? `WHERE NOT EXISTS (SELECT 1 FROM ovst x WHERE x.vn = src.vn)` : `WHERE NOT EXISTS (SELECT 1 FROM ovst x WHERE x.vn = src.vn)\n  AND NOT EXISTS (SELECT 1 FROM ovst x WHERE x.hn = p.hn AND x.vstdate = src.vstdate)`;
      const VISIT_CHUNK = spCfg.visitChunk;
      const totalVisitBatches = Math.ceil(selected.length / VISIT_CHUNK);

      const ovstInsertSteps = [];
      const opdscreenInsertSteps = [];
      const vnStatInsertSteps = [];
      const vnStatIncomeExpr = `COALESCE(NULLIF((SELECT SUM(IFNULL(op.sum_price, 0)) FROM opitemrece op WHERE op.vn = o.vn), 0), src.income)`;
      const sharedDayCounter = {};

      for (let i = 0; i < selected.length; i += VISIT_CHUNK) {
        const chunk = selected.slice(i, i + VISIT_CHUNK);
        const bNo = Math.floor(i / VISIT_CHUNK) + 1;
        const bTag = totalVisitBatches > 1 ? ` (ชุด ${bNo}/${totalVisitBatches})` : '';
        const ovstSrcSQL = buildOvstSrcCTE(chunk, cfg, sharedDayCounter);
        const opdSrcSQL = buildOpdscreenSrcCTE(chunk, cfg);
        const vnSrcSQL = buildVnStatSrcCTE(chunk, cfg);

        ovstInsertSteps.push({
          label: `นำเข้า ovst ข้อมูลมารับบริการ + PCU/at_hospital${bTag}`,
          sql: `INSERT INTO ovst (hos_guid, vn, hn, vstdate, vsttime, oqueue, ovstist, ovstost, pttype, pttypeno, hospmain, hospsub, spclty, main_dep, cur_dep, main_dep_queue, pt_subtype, pt_priority, visit_type, doctor, staff, hcode, at_hospital, anonymous_visit, oldcode)
SELECT CONCAT('{', UPPER(UUID()), '}'), src.vn, p.hn, src.vstdate, src.vsttime, IFNULL(m.max_q, 0) + src.day_rn, '01', src.ovstost, LEFT(${pttypeExpr}, 2), LEFT(IFNULL(NULLIF(src.rightno, ''), p.cid), 20), LEFT(src.hospmain, 5), LEFT(src.hospsub, 5), ${spcltyExpr}, ${mainDepExpr}, ${curDepExpr}, IFNULL(m.max_q, 0) + src.day_rn, 0, ${cfg.priority}, src.visit_type, doc.doctor_code, LEFT(stf.staff_login, 25), ${hcodeExpr}, 'Y', 'N', 'PCU'
FROM (${ovstSrcSQL}) src INNER JOIN patient p ON p.cid = src.cid
LEFT JOIN (SELECT vstdate, IFNULL(MAX(oqueue), 0) AS max_q FROM ovst WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}' GROUP BY vstdate) m ON m.vstdate = src.vstdate
CROSS JOIN (${doctorLookupSQL}) doc
CROSS JOIN (${staffLookupSQL}) stf ${dupCheck};`
        });

        opdscreenInsertSteps.push({
          label: `นำเข้า opdscreen ซักประวัติ / สัญญาณชีพ${bTag}`,
          sql: `INSERT INTO opdscreen (hos_guid, vn, hn, vstdate, vsttime, cc, bps, bpd, temperature, bw, height, pulse, rr, waist, pe)
SELECT CONCAT('{', UPPER(UUID()), '}'), o.vn, o.hn, o.vstdate, o.vsttime, LEFT(src.cc, 250), src.bps, src.bpd, src.temperature, src.bw, IF(src.height IS NOT NULL AND src.height > 0 AND src.height <= 250, ROUND(src.height), NULL), src.pulse, src.rr, src.waist, LEFT(src.pe, 250)
FROM (${opdSrcSQL}) src INNER JOIN ovst o ON o.vn = src.vn LEFT JOIN opdscreen s ON s.vn = o.vn WHERE s.vn IS NULL;`
        });

        vnStatInsertSteps.push({
          label: `นำเข้า vn_stat สรุปข้อมูลราย Visit${bTag}`,
          sql: `INSERT INTO vn_stat (vn, hn, vstdate, pttype, pttypeno, hospmain, hospsub, cid, sex, age_y, age_m, age_d, aid, moopart, count_in_day, count_in_month, count_in_year, pdx, dx0, dx1, dx2, dx3, dx4, dx5, dx_doctor, spclty, income, item_money, uc_money, paid_money, rcpt_money, rcp_no, rcpno_list, debt_id_list, hcode)
SELECT o.vn, o.hn, o.vstdate, o.pttype, o.pttypeno, o.hospmain, o.hospsub, p.cid, p.sex,
  IFNULL(TIMESTAMPDIFF(YEAR, p.birthday, o.vstdate), 0),
  IFNULL(TIMESTAMPDIFF(MONTH, p.birthday, o.vstdate) % 12, 0),
  IFNULL(DATEDIFF(o.vstdate, DATE_ADD(DATE_ADD(p.birthday, INTERVAL TIMESTAMPDIFF(YEAR, p.birthday, o.vstdate) YEAR), INTERVAL (TIMESTAMPDIFF(MONTH, p.birthday, o.vstdate) % 12) MONTH)), 0),
  IF(LENGTH(CONCAT(TRIM(IFNULL(p.chwpart,'')), TRIM(IFNULL(p.amppart,'')), TRIM(IFNULL(p.tmbpart,'')))) = 6 AND TRIM(IFNULL(p.chwpart,'')) != '00' AND TRIM(IFNULL(p.amppart,'')) != '00' AND TRIM(IFNULL(p.tmbpart,'')) != '00', CONCAT(TRIM(p.chwpart), TRIM(p.amppart), TRIM(p.tmbpart)), TRIM(IFNULL(p.chwpart,''))),
  LEFT(TRIM(IFNULL(p.moopart, '')), 5),
  (SELECT COUNT(*) FROM ovst c WHERE c.hn = o.hn AND c.vstdate = o.vstdate),
  (SELECT COUNT(*) FROM ovst c WHERE c.hn = o.hn AND YEAR(c.vstdate) = YEAR(o.vstdate) AND MONTH(c.vstdate) = MONTH(o.vstdate)),
  (SELECT COUNT(*) FROM ovst c WHERE c.hn = o.hn AND YEAR(c.vstdate) = YEAR(o.vstdate)),
  src.pdx, src.dx0, src.dx1, src.dx2, src.dx3, src.dx4, src.dx5, COALESCE(NULLIF(TRIM(o.doctor), ''), doc.doctor_code), o.spclty, ${vnStatIncomeExpr}, ${vnStatIncomeExpr}, GREATEST(${vnStatIncomeExpr} - src.paid_money, 0), src.paid_money, src.rcpt_money, NULL, ${cfg.incOpitemrece ? "''''''" : 'NULL'}, (SELECT CAST(MIN(rd.debt_id) AS CHAR) FROM rcpt_debt rd WHERE rd.vn = o.vn), o.hcode
FROM (${vnSrcSQL}) src INNER JOIN ovst o ON o.vn = src.vn INNER JOIN patient p ON p.hn = o.hn CROSS JOIN (${doctorLookupSQL}) doc LEFT JOIN vn_stat v ON v.vn = o.vn WHERE v.vn IS NULL;`
        });
      }

      const hospDepExpr = cfg.hospDepId ? String(parseInt(cfg.hospDepId, 10) || 1) : 'm.hosp_dep_id';
      const statusIdExpr = cfg.pttypeCheck === 'Y' ? 'pcs.status_id' : 'NULL';
      const checkDtExpr = cfg.pttypeCheck === 'Y' ? "CONCAT(o.vstdate, ' ', o.vsttime)" : 'NULL';
      const checkStaffExpr = cfg.pttypeCheck === 'Y' ? 'o.staff' : 'NULL';

      const ovstSeqInsertSQL = `INSERT INTO ovst_seq (vn, seq_id, hospital_department_id, pttype_check, pttype_check_status_id, pttype_check_datetime, pttype_check_staff, register_depcode, er_pt_type, finance_status_flag, update_datetime, hos_guid)
SELECT o.vn, m.max_seq + ROW_NUMBER() OVER (ORDER BY o.vstdate ASC, o.vsttime ASC, o.vn ASC), ${hospDepExpr}, ${qStrOrEmpty(cfg.pttypeCheck)}, ${statusIdExpr}, ${checkDtExpr}, ${checkStaffExpr}, o.main_dep, 3, ${cfg.incOpitemrece ? '2' : 'NULL'}, NOW(), CONCAT('{', UPPER(UUID()), '}')
FROM ovst o LEFT JOIN ovst_seq q ON o.vn = q.vn
CROSS JOIN (SELECT IFNULL(MAX(seq_id), 0) AS max_seq, IFNULL(MAX(hospital_department_id), 1) AS hosp_dep_id FROM ovst_seq) m
CROSS JOIN (SELECT IFNULL(MIN(pttype_check_status_id), 1) AS status_id FROM pttype_check_status WHERE pttype_check_status_name LIKE '%ตรวจสอบแล้ว%') pcs
WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND q.vn IS NULL;`;

      const diagRows = [];
      selected.forEach(v => {
        const vn = makeVN(cfg.overrideDate || v.vstdate, v.vsttime);
        if (v.pdx) diagRows.push(`  SELECT ${qStr(vn)} AS vn, ${qStr(v.pdx)} AS icd10, '1' AS diagtype`);
        (v.sec_dx || []).forEach(d => { if (d.icd10) diagRows.push(`  SELECT ${qStr(vn)} AS vn, ${qStr(d.icd10)} AS icd10, ${qStr(d.diagtype || '2')} AS diagtype`); });
      });
      const ovstdiagInsertSteps = [];
      if (cfg.incOvstDiag && diagRows.length) {
        const DIAG_CHUNK = spCfg.diagChunk;
        const totalDiagBatches = Math.ceil(diagRows.length / DIAG_CHUNK);
        for (let i = 0; i < diagRows.length; i += DIAG_CHUNK) {
          const chunk = diagRows.slice(i, i + DIAG_CHUNK);
          const bNo = Math.floor(i / DIAG_CHUNK) + 1;
          const bTag = totalDiagBatches > 1 ? ` (ชุด ${bNo}/${totalDiagBatches})` : '';
          ovstdiagInsertSteps.push({
            label: `นำเข้า ovstdiag รหัสโรค + Diagnosis.PROFESSION${bTag}`,
            sql: `INSERT INTO ovstdiag (ovst_diag_id, vn, icd10, hn, vstdate, vsttime, diagtype, doctor, hos_guid)
SELECT m.max_id + ROW_NUMBER() OVER (ORDER BY o.vn ASC, src.diagtype ASC, src.icd10 ASC), o.vn, LEFT(src.icd10, 9), o.hn, o.vstdate, o.vsttime, src.diagtype, COALESCE(NULLIF(TRIM(o.doctor), ''), doc.doctor_code), CONCAT('{', UPPER(UUID()), '}')
FROM (${chunk.join('\n  UNION ALL\n')}) src INNER JOIN ovst o ON o.vn = src.vn
CROSS JOIN (${doctorLookupSQL}) doc
CROSS JOIN (SELECT IFNULL(MAX(ovst_diag_id), 0) AS max_id FROM ovstdiag) m
WHERE NOT EXISTS (SELECT 1 FROM ovstdiag x WHERE x.vn = o.vn AND x.icd10 = src.icd10);`
          });
        }
      }

      const ptdepartInsertSQL = `INSERT INTO ptdepart (vn, depcode, intime, status, outdepcode, hos_guid)
SELECT o.vn, o.main_dep, o.vsttime, '1', o.cur_dep, CONCAT('{', UPPER(UUID()), '}')
FROM ovst o LEFT JOIN ptdepart d ON o.vn = d.vn WHERE o.vstdate BETWEEN '${minDate}' AND '${maxDate}' AND d.vn IS NULL;`;

      const rawFullSteps = [
        ...catalogPrepSteps,
        ...ovstInsertSteps,
        {
          label: `ซ่อมที่อยู่ patient ที่ยังว่าง/NULL/ไม่ใช่เลข 2 หลัก อัตโนมัติ (กัน F103 ทุกเคส)`,
          sql: fixPatientAddrCatchAllSQL
        },
        {
          label: `ซ่อม ovst: เติม doctor + at_hospital/PCU (${minDate} ถึง ${maxDate})`,
          sql: `UPDATE ovst SET doctor = IF(IFNULL(TRIM(doctor), '') = '', ${docValForUpdate}, doctor), at_hospital = IFNULL(NULLIF(TRIM(at_hospital), ''), 'Y'), anonymous_visit = IFNULL(NULLIF(TRIM(anonymous_visit), ''), 'N'), oldcode = IFNULL(NULLIF(TRIM(oldcode), ''), 'PCU') WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}';`
        },
        fixInvalidInsclSteps[0],
        ...opdscreenInsertSteps,
        {
          label: `ซ่อม opdscreen: ปัดเศษส่วนสูงเป็นจำนวนเต็ม + ล้างค่าผิดปกติ (กัน Opd.HEIGHT)`,
          sql: fixOpdHeightSQL
        },
        {
          label: `นำเข้า ovst_seq ลำดับตรวจ + er_pt_type=3 (กัน M101)`,
          sql: ovstSeqInsertSQL
        },
        {
          label: `ซ่อม ovst_seq: เติม er_pt_type = 3 (กัน M101)`,
          sql: `UPDATE ovst_seq SET er_pt_type = 3 WHERE EXISTS (SELECT 1 FROM ovst o WHERE o.vn = ovst_seq.vn AND o.vstdate BETWEEN '${minDate}' AND '${maxDate}') AND (er_pt_type IS NULL OR er_pt_type = 0);`
        },
        ...ovstdiagInsertSteps,
        ...(cfg.incOvstDiag ? [{
          label: `ซ่อม ovstdiag: เติม doctor (Diagnosis.PROFESSION)`,
          sql: `UPDATE ovstdiag SET doctor = ${docValForUpdate} WHERE vstdate BETWEEN '${minDate}' AND '${maxDate}' AND IFNULL(TRIM(doctor), '') = '';`
        }] : []),
        {
          label: `นำเข้า ptdepart จุดบริการ`,
          sql: ptdepartInsertSQL
        },
        ...vnStatInsertSteps,
        ...(cfg.incOpitemrece ? fullBillingChainSteps : []),
        ...(cfg.incVisitPttype ? [{
          label: `สร้างแถว visit_pttype ตั้งต้นให้ Visit ที่ยังไม่มีแถวสิทธิ์`,
          sql: ensureVisitPttypeBaseSQL
        }] : []),
        ...(cfg.incVisitPttype ? buildEpSyncSteps(cfg.incNhsoAgent, cfg.incNhsoConfirm) : []),
        ...(cfg.incOpitemrece && cfg.incVisitPttype ? [{
          label: `อัปเดต visit_pttype ปิดสถานะการเงิน (finance_clear_ok = Y)`,
          sql: visitPttypeClearSQL
        }] : []),
        ...(cfg.incOpitemrece ? [{
          label: `อัปเดต ovst_seq ตั้งค่า finance_status_flag = 2`,
          sql: ovstSeqFinFlagSQL
        }] : []),
        {
          label: `อัปเดต vn_stat: debt_id_list + ยอดเงิน + aid 6 หลัก + ล้าง rcp_no`,
          sql: finalVnStatUpdateSQL
        },
        {
          label: `ตรวจ 13 แฟ้มอัตโนมัติในฐาน (อัปเดต Ready ให้รายการเดิมใน fdh_fee_schedule)`,
          sql: fdhCheckUpdateSQL
        },
        {
          label: `ตรวจ 13 แฟ้มอัตโนมัติในฐาน (ขึ้น Ready พร้อมส่งทันทีใน fdh_fee_schedule)`,
          sql: fdhCheckInsertSQL
        },
        {
          label: `อัปเดตเลขรัน fdh_fee_schedule_id ล่าสุดใน serial`,
          sql: fdhSerialSyncSQL
        }
      ];

      parts.full_steps = rawFullSteps.map((s, idx) => ({
        title: `นำเข้า ${idx + 1}/${rawFullSteps.length}: ${s.label}`,
        sql: s.sql
      }));
      const prevEl = document.getElementById('batchStepPreview');
      if (prevEl) {
        const estMin = Math.max(0.5, (rawFullSteps.length * (spCfg.mode === 'turbo' ? 3.0 : (spCfg.mode === 'normal' ? 5.0 : 8.0))) / 60);
        prevEl.textContent = `นำเข้า ${rawFullSteps.length} ขั้น (~${estMin.toFixed(1)} นาที) | ซ่อม ${rawFixSteps.length} ขั้น`;
      }

      const epOnlySteps = buildEpSyncSteps(cfg.incNhsoAgent, cfg.incNhsoConfirm);
      const epWithReadySteps = epOnlySteps.length
        ? [
            ...epOnlySteps,
            { label: `อัปเดตสถานะ Ready ใน fdh_fee_schedule ทันทีหลังเติม EP`, sql: fdhCheckUpdateSQL },
            { label: `สร้างแถว Ready ใน fdh_fee_schedule ให้รายการใหม่`, sql: fdhCheckInsertSQL },
            { label: `อัปเดตเลขรัน fdh_fee_schedule_id ล่าสุดใน serial`, sql: fdhSerialSyncSQL }
          ]
        : [];
      parts.ep_sync_steps = epWithReadySteps.map((s, idx) => ({
        title: `เติม EP ${idx + 1}/${epWithReadySteps.length}: ${s.label}`,
        sql: s.sql
      }));
      parts.ep_sync = epOnlySteps.length
        ? epOnlySteps.map(s => s.sql).join('\n\n')
        : '-- ไม่มีรายการที่มีเลข EP ในช่วงวันที่เลือก';

      renderSQLView();
    }

    function getCombinedSQL() {
      const list = getFullStepsArray().map(s => s.sql);
      return list.length ? list.join('\n\n') : '-- ยังไม่มีรายการที่เลือก';
    }
    function switchTab(tab) {
      currentTab = tab;
      ['split', 'fix_13f', 'ep_sync', 'check'].forEach(t => {
        const el = document.getElementById('tab_' + t);
        if (!el) return;
        el.className = 'px-2.5 py-1 rounded-lg ' + (t === tab ? 'bg-white shadow-sm font-medium text-slate-900' : 'text-slate-600');
      });
      renderSQLView();
    }
    function renderSQLView() {
      const viewSingle = document.getElementById('viewSingle'), viewSplit = document.getElementById('viewSplit');
      if (currentTab === 'split' || currentTab === 'fix_13f') {
        viewSingle.classList.add('hidden'); viewSplit.classList.remove('hidden');
        const list = currentTab === 'fix_13f'
          ? (parts.fix_13f_steps || []).map((s, i) => ({ key: `fix_${i}`, title: s.title, sql: s.sql }))
          : getAllFullStepDefs();
        viewSplit.innerHTML = list.map(s => {
          const hasSQL = Boolean(s.sql);
          const isDone = Boolean(doneStepMap[s.key]);
          return `<div class="border rounded-xl overflow-hidden ${isDone ? 'border-emerald-400' : 'border-slate-200'}">
            <div class="flex items-center justify-between ${isDone ? 'bg-emerald-50' : 'bg-slate-50'} px-3 py-1.5 text-xs font-medium">
              <span class="${isDone ? 'line-through text-emerald-800' : ''}">${escapeHtml(s.title)}</span>
              <button ${hasSQL ? '' : 'disabled'} onclick="copyRawStep('${s.key}', this)" class="px-2.5 py-0.5 ${hasSQL ? 'bg-emerald-600 text-white' : 'bg-slate-300 text-slate-500'} rounded-lg">${hasSQL ? 'คัดลอก SQL' : 'ไม่มีข้อมูล'}</button>
            </div>
            <pre class="p-2.5 text-[11px] bg-slate-900 text-emerald-300 overflow-x-auto max-h-28">${escapeHtml(s.sql || '-- ไม่มีข้อมูลในชุดนี้')}</pre>
          </div>`;
        }).join('');
      } else {
        viewSplit.classList.add('hidden'); viewSingle.classList.remove('hidden');
        document.getElementById('sqlOutput').value = currentTab === 'check' ? (parts.check || '') : (parts.ep_sync || '');
      }
    }
    async function copyRawStep(key, btn) {
      let sql = '';
      if (key.startsWith('fix_')) {
        const idx = parseInt(key.replace('fix_', ''), 10);
        sql = ((parts.fix_13f_steps || [])[idx] || {}).sql || '';
      } else if (key.startsWith('full_')) {
        const idx = parseInt(key.replace('full_', ''), 10);
        sql = ((parts.full_steps || [])[idx] || {}).sql || '';
      } else {
        sql = parts[key] || '';
      }
      if (!sql) return;
      await navigator.clipboard.writeText(sql);
      doneStepMap[key] = true;
      btn.textContent = 'คัดลอกแล้ว ✓';
      setTimeout(() => renderSQLView(), 400);
    }
    async function copyMainSQL() {
      let text = '';
      if (currentTab === 'check') text = parts.check || '';
      else if (currentTab === 'ep_sync') text = parts.ep_sync || '';
      else if (currentTab === 'fix_13f') text = (parts.fix_13f_steps || []).map(s => s.sql).join('\n\n');
      else text = getCombinedSQL();
      if (!text || text.startsWith('-- ยังไม่มี')) return;
      await navigator.clipboard.writeText(text);
      alert('คัดลอกคำสั่ง SQL แล้ว');
    }
    function downloadSQL() {
      const text = currentTab === 'fix_13f'
        ? (parts.fix_13f_steps || []).map(s => s.sql).join('\n\n')
        : (currentTab === 'ep_sync' ? (parts.ep_sync || '') : getCombinedSQL());
      if (!text || text.startsWith('-- ยังไม่มี')) return;
      const blob = new Blob([text], { type: 'text/sql;charset=utf-8' });
      const a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = `ehp_13f_${document.getElementById('start_date').value}.sql`; a.click();
    }


    // ================= Auto-Update & Release Notes Pop-up =================
    let latestUpdateInfo = null, updatePollTimer = null;

    function openUpdateModal(info) {
      if (!info) return;
      latestUpdateInfo = info;
      const modal = document.getElementById('updateModal');
      document.getElementById('updTitle').textContent = info.title || `พบเวอร์ชันใหม่ v${info.version}`;
      document.getElementById('updNewVer').textContent = 'v' + (info.version || '-');
      const sizeTxt = info.resolved_size_mb ? ` • ขนาด ${info.resolved_size_mb} MB` : '';
      document.getElementById('updReleaseDate').textContent = (info.release_date ? `วันที่ออก: ${info.release_date}` : '') + sizeTxt;
      const ghLink = document.getElementById('updGithubLink');
      if (ghLink) {
        if (info.release_page_url) { ghLink.href = info.release_page_url; ghLink.classList.remove('hidden'); }
        else { ghLink.classList.add('hidden'); }
      }
      const badge = document.getElementById('updBadgeType');
      if (info.force_update) {
        badge.className = 'px-2.5 py-0.5 text-[11px] font-semibold rounded-full bg-rose-100 text-rose-700';
        badge.textContent = 'อัปเดตสำคัญ (แนะนำให้อัปเดตทันที)';
      } else {
        badge.className = 'px-2.5 py-0.5 text-[11px] font-semibold rounded-full bg-blue-100 text-blue-700';
        badge.textContent = 'มีเวอร์ชันใหม่พร้อมอัปเดต';
      }

      const items = (info.changelog && info.changelog.length) ? info.changelog : ['ปรับปรุงประสิทธิภาพและความเสถียรของระบบ'];
      document.getElementById('updChangelogList').innerHTML = items.map(line => `<li>${escapeHtml(line)}</li>`).join('');

      const isForced = Boolean(info.force_update);
      document.getElementById('btnCloseUpdateModal').classList.toggle('hidden', isForced);
      document.getElementById('btnLaterUpdate').classList.toggle('hidden', isForced);
      document.getElementById('btnSkipUpdate').classList.toggle('hidden', isForced);

      const btnAuto = document.getElementById('btnStartAutoUpdate');
      const btnManual = document.getElementById('btnManualDownload');
      if (info.can_auto_install) {
        btnAuto.classList.remove('hidden');
        btnAuto.disabled = false;
        btnAuto.textContent = 'อัปเดตอัตโนมัติทันที';
      } else {
        btnAuto.classList.add('hidden');
      }
      const manualUrl = info.resolved_url || info.release_page_url || info.download_url || '';
      if (manualUrl) {
        btnManual.href = manualUrl;
        btnManual.classList.toggle('hidden', Boolean(info.can_auto_install));
      } else {
        btnManual.classList.add('hidden');
      }

      document.getElementById('updProgressWrap').classList.add('hidden');
      document.getElementById('updErrorMsg').classList.add('hidden');
      modal.classList.remove('hidden');
      modal.classList.add('flex');
    }

    function closeUpdateModal() {
      const modal = document.getElementById('updateModal');
      modal.classList.add('hidden');
      modal.classList.remove('flex');
    }

    async function skipCurrentUpdate() {
      if (latestUpdateInfo && latestUpdateInfo.version) {
        try {
          await fetch('/api/update/dismiss', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ version: latestUpdateInfo.version })
          });
        } catch (_) {}
      }
      closeUpdateModal();
    }

    function openPostUpdateModal(notice) {
      if (!notice) return;
      document.getElementById('postUpdTitle').textContent = `อัปเดตเป็น v${notice.version} เรียบร้อยแล้ว`;
      const items = (notice.changelog && notice.changelog.length) ? notice.changelog : ['ปรับปรุงประสิทธิภาพและความเสถียรของระบบ'];
      document.getElementById('postUpdList').innerHTML = items.map(line => `<li>${escapeHtml(line)}</li>`).join('');
      const modal = document.getElementById('postUpdateModal');
      modal.classList.remove('hidden');
      modal.classList.add('flex');
    }

    function closePostUpdateModal() {
      const modal = document.getElementById('postUpdateModal');
      modal.classList.add('hidden');
      modal.classList.remove('flex');
    }

    async function checkPostUpdateNotice() {
      try {
        const res = await fetch('/api/update/post-notice');
        if (!res.ok) return;
        const data = await res.json();
        if (data.show && data.notice) openPostUpdateModal(data.notice);
      } catch (_) {}
    }

    async function checkAppUpdate(manual = false) {
      const btn = document.getElementById('btnCheckUpdate');
      if (manual && btn) { btn.disabled = true; btn.querySelector('span').textContent = 'กำลังเช็ก...'; }
      try {
        const res = await fetch('/api/update/check', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ manual: Boolean(manual) })
        });
        if (!res.ok) return;
        const data = await res.json();
        if (data.ok && data.has_update && data.update) {
          document.getElementById('updateDotBadge').classList.remove('hidden');
          if (manual || data.should_popup) {
            openUpdateModal(data.update);
          }
        } else if (manual) {
          alert(data.message || 'โปรแกรมเป็นเวอร์ชันล่าสุดแล้ว');
        }
      } catch (e) {
        if (manual) alert('ตรวจสอบอัปเดตไม่สำเร็จ: ' + e.message);
      } finally {
        if (manual && btn) { btn.disabled = false; btn.querySelector('span').textContent = 'เช็กอัปเดต'; }
      }
    }

    async function startAutoUpdateNow() {
      const btnAuto = document.getElementById('btnStartAutoUpdate');
      const errEl = document.getElementById('updErrorMsg');
      errEl.classList.add('hidden');
      btnAuto.disabled = true;
      btnAuto.textContent = 'กำลังอัปเดต...';
      document.getElementById('updProgressWrap').classList.remove('hidden');
      document.getElementById('btnLaterUpdate').classList.add('hidden');
      document.getElementById('btnSkipUpdate').classList.add('hidden');
      document.getElementById('btnCloseUpdateModal').classList.add('hidden');

      try {
        await saveSettings(true);
        const res = await fetch('/api/update/start', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({})
        });
        const data = await res.json();
        if (!data.ok) {
          errEl.textContent = data.message || 'ไม่สามารถเริ่มอัปเดตได้';
          errEl.classList.remove('hidden');
          btnAuto.disabled = false;
          btnAuto.textContent = 'ลองอัปเดตอีกครั้ง';
          document.getElementById('btnManualDownload').classList.remove('hidden');
          document.getElementById('btnLaterUpdate').classList.remove('hidden');
          document.getElementById('btnCloseUpdateModal').classList.remove('hidden');
          return;
        }
        if (updatePollTimer) clearInterval(updatePollTimer);
        pollAutoUpdateStatus();
        updatePollTimer = setInterval(pollAutoUpdateStatus, 500);
      } catch (e) {
        errEl.textContent = 'อัปเดตไม่สำเร็จ: ' + e.message;
        errEl.classList.remove('hidden');
        btnAuto.disabled = false;
        btnAuto.textContent = 'ลองอัปเดตอีกครั้ง';
        document.getElementById('btnCloseUpdateModal').classList.remove('hidden');
      }
    }

    async function pollAutoUpdateStatus() {
      try {
        const res = await fetch('/api/update/status');
        if (!res.ok) return;
        const st = await res.json();
        const pct = Math.max(0, Math.min(100, Number(st.progress || 0)));
        document.getElementById('updProgressBar').style.width = `${pct}%`;
        document.getElementById('updProgressPct').textContent = `${pct}%`;
        document.getElementById('updProgressMsg').textContent = st.message || 'กำลังดำเนินการ...';

        if (st.state === 'error') {
          clearInterval(updatePollTimer);
          updatePollTimer = null;
          const errEl = document.getElementById('updErrorMsg');
          errEl.textContent = st.error || st.message || 'เกิดข้อผิดพลาดระหว่างอัปเดต';
          errEl.classList.remove('hidden');
          const btnAuto = document.getElementById('btnStartAutoUpdate');
          btnAuto.disabled = false;
          btnAuto.textContent = 'ลองอัปเดตอีกครั้ง';
          document.getElementById('btnManualDownload').classList.remove('hidden');
          document.getElementById('btnLaterUpdate').classList.remove('hidden');
          document.getElementById('btnCloseUpdateModal').classList.remove('hidden');
        } else if (st.state === 'restarting' || st.restarting) {
          clearInterval(updatePollTimer);
          updatePollTimer = null;
          document.getElementById('updProgressBar').className = 'bg-emerald-500 h-2.5 rounded-full transition-all duration-300';
          document.getElementById('updProgressMsg').textContent = st.message || 'อัปเดตเสร็จแล้ว กำลังรีสตาร์ตโปรแกรมใหม่...';
          const targetNewVer = (latestUpdateInfo && latestUpdateInfo.version) ? String(latestUpdateInfo.version) : '';
          let sawDisconnect = false, waitTicks = 0;
          setTimeout(() => {
            document.getElementById('updProgressMsg').textContent = 'กำลังเชื่อมต่อโปรแกรมเวอร์ชันใหม่...';
            const reloadLoop = setInterval(async () => {
              waitTicks += 1;
              try {
                const ping = await fetch('/api/update/status?t=' + Date.now(), { cache: 'no-store' });
                if (ping.ok) {
                  const pData = await ping.json();
                  const isNewProcess = (
                    (targetNewVer && pData.current_version && String(pData.current_version) === targetNewVer)
                    || (pData.state === 'idle' && !pData.restarting)
                    || sawDisconnect
                  );
                  if (isNewProcess) {
                    clearInterval(reloadLoop);
                    location.reload();
                    return;
                  }
                }
              } catch (_) {
                sawDisconnect = true;
              }
              if (waitTicks >= 15) {
                clearInterval(reloadLoop);
                document.getElementById('updProgressMsg').textContent = 'อัปเดตไฟล์เรียบร้อยแล้ว — กด F5 เพื่อรีโหลดหน้านี้ หรือดับเบิลคลิกเปิดโปรแกรมใหม่ได้เลย';
                const btnAuto = document.getElementById('btnStartAutoUpdate');
                if (btnAuto) {
                  btnAuto.disabled = false;
                  btnAuto.textContent = 'รีเฟรชเข้าเวอร์ชันใหม่';
                  btnAuto.onclick = () => location.reload();
                }
              }
            }, 1500);
          }, 2500);
        }
      } catch (_) {}
    }

    try { loadSettings(); } catch (e) { console.error('loadSettings error:', e); }
    try { refreshLicenseCheck(false); } catch (e) { console.error('refreshLicenseCheck error:', e); }
    try { loadCatalogStatus(); } catch (e) { console.error('loadCatalogStatus error:', e); }
    try { generateSQL(); } catch (e) { console.error('generateSQL error:', e); }
    try { checkEhpStatusNow(true); } catch (e) { console.error('checkEhpStatusNow error:', e); }
    setInterval(() => checkEhpStatusNow(false), 4000);
    try { checkPostUpdateNotice(); } catch (_) {}
    setTimeout(() => checkAppUpdate(false), 2200);
  </script>
</body>
</html>
"""


# ================= Flask Routes =================
@app.before_request
def guard_protected_routes():
    if request.path in (
        "/",
        "/api/shutdown",
        "/api/settings",
        "/api/settings/reset",
        "/api/license/status",
        "/api/license/activate-offline",
        "/api/license/request",
        "/api/catalog/status",
        "/api/update/check",
        "/api/update/status",
        "/api/update/start",
        "/api/update/dismiss",
        "/api/update/post-notice",
    ):
        return None
    hcode = ""
    if request.is_json:
        hcode = ((request.get_json(silent=True) or {}).get("hcode") or "").strip()
    if not hcode:
        cache = load_license_cache()
        if cache.get("machine_id") == get_machine_id():
            hcode = (cache.get("hcode") or "").strip()
    st = check_license_state(hcode, force_online=False)
    if not st.get("allowed"):
        return jsonify({"ok": False, "locked": True, "message": st.get("message", "ยังไม่ได้รับการอนุมัติ")}), 403
    if request.path in ("/api/fdh/open", "/api/fdh/scan-portal", "/api/ehp/scan-errors"):
        if not st.get("step5_enabled"):
            return jsonify({
                "ok": False,
                "step5_locked": True,
                "message": "ฟังก์ชันส่วนที่ 5 สงวนสิทธิ์เฉพาะหน่วยบริการแพ็กเกจรายปี กรุณาติดต่อผู้ดูแลระบบเพื่อเปิดสิทธิ์ผ่านหน้า Admin"
            }), 403
    return None


@app.route("/api/settings", methods=["GET", "POST"])
def api_settings():
    if request.method == "POST":
        save_app_settings(request.get_json(silent=True) or {})
        return jsonify({"ok": True})
    return jsonify({"ok": True, "settings": load_app_settings()})


@app.route("/api/settings/reset", methods=["POST"])
def api_settings_reset():
    try:
        if os.path.exists(SETTINGS_FILE):
            os.remove(SETTINGS_FILE)
    except Exception:
        pass
    return jsonify({"ok": True})


@app.route("/api/license/status", methods=["POST"])
def api_license_status():
    data = request.get_json(silent=True) or {}
    st = check_license_state((data.get("hcode") or "").strip(), force_online=bool(data.get("force_online", False)))
    st["server_enabled"] = bool(LICENSE_SERVER_URL)
    return jsonify(st)


@app.route("/api/license/activate-offline", methods=["POST"])
def api_license_activate_offline():
    data = request.get_json(force=True)
    hcode = (data.get("hcode") or "").strip()
    license_key = (data.get("license_key") or "").strip()
    mid = get_machine_id()
    ok, msg, s5_enabled, s5_exp = verify_offline_key(license_key, mid, hcode)
    if not ok:
        return jsonify({"ok": False, "allowed": False, "step5_enabled": False, "machine_id": mid, "message": msg})
    save_license_cache({
        "mode": "offline",
        "machine_id": mid,
        "hcode": hcode,
        "license_key": license_key.upper(),
        "bind_hash": calc_binding_hash(mid, hcode),
        "step5_enabled": bool(s5_enabled),
        "annual_expires_at": s5_exp,
        "step5_hash": calc_step5_hash(mid, hcode, bool(s5_enabled), s5_exp),
        "activated_at": datetime.utcnow().isoformat()
    })
    return jsonify({
        "ok": True,
        "allowed": True,
        "step5_enabled": bool(s5_enabled),
        "annual_expires_at": s5_exp,
        "machine_id": mid,
        "message": msg
    })


@app.route("/api/license/request", methods=["POST"])
def api_license_request():
    if not LICENSE_SERVER_URL:
        return jsonify({"ok": False, "message": "ยังไม่ได้ตั้งค่าระบบอนุมัติออนไลน์ กรุณาใช้ Offline License Key"})
    data = request.get_json(force=True)
    mid = get_machine_id()
    try:
        res = http_post_json(f"{LICENSE_SERVER_URL}/api/register", {
            "machine_id": mid,
            "hcode": (data.get("hcode") or "").strip(),
            "hosp_name": (data.get("hosp_name") or "").strip(),
            "hostname": platform.node(),
            "os_info": f"{platform.system()} {platform.release()}"
        })
        return jsonify({"ok": True, "machine_id": mid, "message": res.get("message", "ส่งคำขออนุมัติแล้ว")})
    except Exception as e:
        return jsonify({"ok": False, "message": f"ส่งคำขอไม่สำเร็จ: {str(e)}"})



# --- Auto-Update Endpoints ---
@app.route("/api/update/check", methods=["GET", "POST"])
def api_update_check():
    data = request.get_json(silent=True) or {}
    return jsonify(auto_updater.check_update(
        manual=bool(data.get("manual", False)),
        override_url=(data.get("url") or "").strip()
    ))


@app.route("/api/update/status", methods=["GET"])
def api_update_status():
    global _CLIENT_RECONNECTED
    _CLIENT_RECONNECTED = True
    return jsonify(auto_updater.get_status())


@app.route("/api/update/start", methods=["POST"])
def api_update_start():
    return jsonify(auto_updater.start_auto_update())


@app.route("/api/update/dismiss", methods=["POST"])
def api_update_dismiss():
    data = request.get_json(silent=True) or {}
    return jsonify(auto_updater.dismiss_version(data.get("version") or ""))


@app.route("/api/update/post-notice", methods=["GET"])
def api_update_post_notice():
    return jsonify(auto_updater.get_post_update_notice())


# --- NHSO Service Catalog Endpoints ---
@app.route("/api/catalog/status", methods=["GET"])
def api_catalog_status():
    ok = nhso_catalog.ensure_loaded()
    return jsonify({
        "ok": True,
        "loaded": ok,
        "source": nhso_catalog.source_path,
        "counts": nhso_catalog.counts,
        "saved_map_count": len(load_user_item_map())
    })


@app.route("/api/catalog/match", methods=["POST"])
def api_catalog_match():
    data = request.get_json(force=True)
    items = data.get("items") or []
    user_map = load_user_item_map()
    nhso_catalog.ensure_loaded()
    results = {}
    for it in items:
        dcode = (it.get("drugcode") or "").strip()
        if not dcode:
            continue
        results[dcode] = nhso_catalog.match_item(it, user_map)
    return jsonify({"ok": True, "loaded": nhso_catalog.loaded, "results": results})


@app.route("/api/catalog/search", methods=["POST"])
def api_catalog_search():
    data = request.get_json(force=True)
    q = (data.get("query") or "").strip()
    scope = (data.get("scope") or "all").strip()
    limit = min(100, max(10, int(data.get("limit") or 50)))
    rows = nhso_catalog.search(q, scope=scope, limit=limit)
    return jsonify({"ok": True, "rows": rows})


@app.route("/api/catalog/save-map", methods=["POST"])
def api_catalog_save_map():
    data = request.get_json(force=True)
    dcode = (data.get("drugcode") or "").strip()
    match = data.get("match")
    if not dcode or not isinstance(match, dict):
        return jsonify({"ok": False, "message": "ข้อมูลไม่ครบถ้วน"})
    user_map = load_user_item_map()
    user_map[dcode] = match
    save_user_item_map(user_map)
    return jsonify({"ok": True, "saved_map_count": len(user_map)})


# --- EHP Automation Endpoints ---
@app.route("/api/ehp/open", methods=["POST"])
def api_ehp_open():
    data = request.get_json(silent=True) or {}
    return jsonify(ehp_bot.call("open_browser", {"url": (data.get("url") or DEFAULT_EHP_URL).strip()}))


@app.route("/api/ehp/status", methods=["POST"])
def api_ehp_status():
    data = request.get_json(silent=True) or {}
    return jsonify(ehp_bot.call("status", {"try_reconnect": bool(data.get("try_reconnect", False))}, timeout=10))


@app.route("/api/ehp/scan", methods=["POST"])
def api_ehp_scan():
    data = request.get_json(silent=True) or {}
    return jsonify(ehp_bot.call("scan_ehp", {"cid_password": (data.get("cid_password") or "").strip()}, timeout=90))


@app.route("/api/fdh/open", methods=["POST"])
def api_fdh_open():
    data = request.get_json(silent=True) or {}
    return jsonify(ehp_bot.call("open_fdh", {
        "url": (data.get("url") or FDH_PORTAL_URL).strip()
    }, timeout=45))


@app.route("/api/fdh/scan-portal", methods=["POST"])
def api_fdh_scan_portal():
    data = request.get_json(silent=True) or {}
    return jsonify(ehp_bot.call("scan_fdh_portal", {
        "start_date": (data.get("start_date") or "").strip(),
        "end_date": (data.get("end_date") or "").strip(),
        "filter_by_date": bool(data.get("filter_by_date", True)),
        "sent_only": bool(data.get("sent_only", True))
    }, timeout=120))


@app.route("/api/ehp/scan-errors", methods=["POST"])
def api_ehp_scan_errors():
    data = request.get_json(silent=True) or {}
    return jsonify(ehp_bot.call("scan_fdh_errors", {
        "start_date": (data.get("start_date") or "").strip(),
        "end_date": (data.get("end_date") or "").strip(),
        "cid_password": (data.get("cid_password") or "").strip(),
        "sent_only": bool(data.get("sent_only", True))
    }, timeout=90))


@app.route("/api/ehp/existing-visits", methods=["POST"])
def api_ehp_existing_visits():
    data = request.get_json(silent=True) or {}
    return jsonify(ehp_bot.call("scan_existing_visits", {
        "start_date": (data.get("start_date") or "").strip(),
        "end_date": (data.get("end_date") or "").strip(),
        "cid_password": (data.get("cid_password") or "").strip()
    }, timeout=60))


@app.route("/api/ehp/run-batch", methods=["POST"])
def api_ehp_run_batch():
    data = request.get_json(force=True)
    steps = data.get("steps") or []
    cid_password = (data.get("cid_password") or "").strip()
    stop_on_error = bool(data.get("stop_on_error", False))
    speed_mode = (data.get("speed_mode") or "turbo").strip().lower()
    try:
        step_delay = float(data.get("step_delay", 0.2))
    except (TypeError, ValueError):
        step_delay = 0.2
    verify_range = data.get("verify_range") if isinstance(data.get("verify_range"), dict) else None
    return jsonify(ehp_bot.start_batch(steps, cid_password, stop_on_error, step_delay, speed_mode, verify_range))


@app.route("/api/ehp/cancel", methods=["POST"])
def api_ehp_cancel():
    return jsonify(ehp_bot.cancel_batch())


@app.route("/api/ehp/job-status", methods=["POST"])
def api_ehp_job_status():
    return jsonify(ehp_bot.get_job_status())


# --- JHCIS MySQL Helpers & Endpoints ---
def connect_mysql(cfg):
    return pymysql.connect(
        host=cfg.get("host", "127.0.0.1"), port=int(cfg.get("port", 3333)),
        user=cfg.get("user", "root"), password=cfg.get("password", ""),
        database=cfg.get("database", "jhcisdb"), charset="utf8", connect_timeout=5,
        cursorclass=pymysql.cursors.DictCursor
    )


def detect_hcode(cur):
    queries = [
        ("SELECT TRIM(pcucode) AS code FROM visit WHERE pcucode IS NOT NULL AND TRIM(pcucode) != '' ORDER BY visitdate DESC, visitno DESC LIMIT 1", "code"),
        ("SELECT TRIM(pcucode) AS code FROM house WHERE pcucode IS NOT NULL AND TRIM(pcucode) != '' LIMIT 1", "code"),
        ("SELECT TRIM(pcucodeperson) AS code FROM person WHERE pcucodeperson IS NOT NULL AND TRIM(pcucodeperson) != '' LIMIT 1", "code"),
    ]
    for q, col in queries:
        try:
            cur.execute(q)
            row = cur.fetchone()
            val = str((row or {}).get(col) or "").strip()
            if val and val != "00000":
                return val
        except Exception:
            pass
    try:
        cur.execute("SELECT COUNT(*) AS cnt, MIN(TRIM(offid)) AS code FROM office WHERE offid IS NOT NULL AND TRIM(offid) != ''")
        row = cur.fetchone()
        if row and int(row.get("cnt") or 0) == 1 and row.get("code"):
            return str(row["code"]).strip()
    except Exception:
        pass
    return ""


def parse_bp(s):
    if not s:
        return None, None
    m = re.search(r"(\d+(?:\.\d+)?)\s*/\s*(\d+(?:\.\d+)?)", str(s))
    if not m:
        return None, None
    bps, bpd = float(m.group(1)), float(m.group(2))
    if not (40 <= bps <= 300):
        bps = None
    if not (20 <= bpd <= 200):
        bpd = None
    return bps, bpd


def clean_icd10(code):
    return re.sub(r"[^A-Za-z0-9]", "", str(code).upper().replace(".", "")) if code else ""


def infer_inscl_hint(rightcode: str, rightgroup: str = "", mapright: str = "", rightname: str = "") -> str:
    valid_inscl = {"UCS", "WEL", "OFC", "SSS", "LGO", "BKK", "BMT", "STP", "SSI", "PVT", "NRD", "NRH", "NHS", "DIS", "LGI", "S18", "S19"}
    for cand in (mapright, rightcode):
        c = (cand or "").strip().upper()
        if c in valid_inscl:
            return c
    rc = (rightcode or "").strip().upper()
    rg = (rightgroup or "").strip().upper()
    rn = (rightname or "").strip().lower()

    if any(k in rn for k in ("ข้าราชการ", "กรมบัญชีกลาง", "เบิกจ่ายตรง", "รัฐวิสาหกิจ")):
        return "OFC"
    if any(k in rn for k in ("อปท", "ท้องถิ่น")):
        return "LGO"
    if any(k in rn for k in ("กทม", "กรุงเทพมหานคร")):
        return "BKK"
    if "ประกันสังคม" in rn:
        return "SSS"
    if any(k in rn for k in ("ต่างด้าว", "ไร้สถานะ", "บุคคลที่มีปัญหาสถานะ", "ท.99", "บัตรสีชมพู")):
        return "STP"
    if any(k in rn for k in ("พิการ", "ผู้สูงอายุ", "เด็กแรกเกิด", "พระภิกษุ", "สามเณร", "ทหารผ่านศึก", "อสม", "ผู้นำศาสนา")):
        return "WEL"
    if any(k in rn for k in ("บัตรทอง", "หลักประกันสุขภาพ", "uc", "สปสช")):
        return "UCS"

    if rg == "2":
        return "OFC"
    if rg == "5":
        return "LGO"
    if rg == "7":
        return "SSS"
    if rg == "8":
        return "STP"
    if rg in ("3", "4"):
        if rc in ("71", "72", "73", "74", "75", "76", "77", "78", "79", "80", "81", "82", "83", "84", "85", "86", "87", "88"):
            return "WEL"
        return "UCS"
    if rc == "89":
        return "UCS"
    if rc in ("71", "72", "73", "74", "75", "76", "77", "78", "79"):
        return "WEL"
    return ""


def extract_ep_code(*candidates):
    for val in candidates:
        if val:
            m = re.search(r"\b(EP[0-9A-Za-z]{6,})\b", str(val).strip(), re.IGNORECASE)
            if m:
                return m.group(1).upper()
    for val in candidates:
        if val:
            m = re.search(r"\b((?:PP|EX|PG)[0-9A-Za-z]{6,})\b", str(val).strip(), re.IGNORECASE)
            if m:
                return m.group(1).upper()
    return ""


def to_float_or_none(val, min_val=0.0, max_val=None):
    if val is None or str(val).strip() == "":
        return None
    try:
        n = float(val)
        if n <= min_val:
            return None
        if max_val is not None and n > max_val:
            return None
        return n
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
    m = re.match(r"^(\d{1,2}):(\d{2})(?::(\d{2}))?", str(val).strip())
    return f"{int(m.group(1)):02d}:{int(m.group(2)):02d}:{int(m.group(3) or 0):02d}" if m else "08:30:00"


def is_office_hours(visit_date_str, time_str):
    try:
        dt = datetime.strptime(visit_date_str, "%Y-%m-%d")
        if dt.weekday() >= 5:
            return "O"
        h, m, _ = map(int, time_str.split(":"))
        return "I" if (8 * 60 + 30) <= (h * 60 + m) <= (16 * 60 + 30) else "O"
    except Exception:
        return "I"


@app.route("/")
def index():
    global _CLIENT_RECONNECTED
    _CLIENT_RECONNECTED = True
    saved_settings_json = json.dumps(load_app_settings(), ensure_ascii=False).replace("</", "<\\/")
    mid = get_machine_id()
    return render_template_string(
        HTML_TEMPLATE,
        today=date.today().isoformat(),
        line_qr_src=LINE_QR_SRC,
        saved_settings_json=saved_settings_json,
        app_version=APP_VERSION,
        is_test_sandbox=IS_TEST_SANDBOX,
        license_server_url=LICENSE_SERVER_URL,
        machine_id=mid,
        machine_id_json=json.dumps(mid),
    )


@app.route("/api/shutdown", methods=["POST"])
def api_shutdown():
    def _stop():
        try:
            ehp_bot.call("close", timeout=3)
        except Exception:
            pass
        os._exit(0)
    threading.Timer(0.4, _stop).start()
    return jsonify({"ok": True})


@app.route("/api/test", methods=["POST"])
def api_test():
    cfg = request.get_json(force=True)
    try:
        conn = connect_mysql(cfg)
        with conn.cursor() as cur:
            cur.execute("SELECT DATABASE() AS db, VERSION() AS ver")
            info = cur.fetchone()
            hcode = detect_hcode(cur)
        conn.close()
        return jsonify({
            "ok": True,
            "hcode": hcode,
            "message": f"เชื่อมต่อสำเร็จ: {info['db']} (MySQL {info['ver']}){f' | รหัสหน่วยบริการ: {hcode}' if hcode else ''}"
        })
    except Exception as e:
        return jsonify({"ok": False, "message": f"เชื่อมต่อไม่สำเร็จ: {str(e)}"})


def _digits_only(val) -> str:
    return re.sub(r"[^0-9]", "", str(val or "").strip())


def _extract_jhcis_address(r: dict) -> dict:
    chw = _digits_only(r.get("procodemoi"))
    amp = _digits_only(r.get("distcodemoi"))
    tmb = _digits_only(r.get("subdistcodemoi"))
    moo = _digits_only(r.get("mumoi"))
    addr = str(r.get("hnomoi") or "").strip()

    if len(chw) == 1:
        chw = chw.zfill(2)
    if len(amp) == 1:
        amp = amp.zfill(2)
    if len(tmb) == 1:
        tmb = tmb.zfill(2)

    valid_person_addr = (
        len(chw) == 2 and chw != "00"
        and len(amp) == 2 and amp != "00"
        and len(tmb) == 2 and tmb != "00"
    )

    vc = _digits_only(r.get("villcode"))
    if not valid_person_addr and len(vc) >= 6:
        v_chw, v_amp, v_tmb = vc[0:2], vc[2:4], vc[4:6]
        if v_chw != "00" and v_amp != "00" and v_tmb != "00":
            chw, amp, tmb = v_chw, v_amp, v_tmb
            if not moo and len(vc) >= 8:
                moo = vc[6:8]

    if not (len(chw) == 2 and chw != "00" and len(amp) == 2 and amp != "00" and len(tmb) == 2 and tmb != "00"):
        c_chw = _digits_only(r.get("contact_pro")).zfill(2) if _digits_only(r.get("contact_pro")) else ""
        c_amp = _digits_only(r.get("contact_dist")).zfill(2) if _digits_only(r.get("contact_dist")) else ""
        c_tmb = _digits_only(r.get("contact_sub")).zfill(2) if _digits_only(r.get("contact_sub")) else ""
        if len(c_chw) == 2 and c_chw != "00" and len(c_amp) == 2 and c_amp != "00" and len(c_tmb) == 2 and c_tmb != "00":
            chw, amp, tmb = c_chw, c_amp, c_tmb
            if not moo:
                moo = _digits_only(r.get("contact_moo"))
            if not addr:
                addr = str(r.get("contact_hno") or "").strip()

    if not addr:
        addr = str(r.get("house_hno") or "").strip()
    if moo:
        moo = moo.lstrip("0") or "0"

    if not (len(chw) == 2 and chw != "00" and len(amp) == 2 and amp != "00" and len(tmb) == 2 and tmb != "00"):
        chw, amp, tmb = "", "", ""

    return {
        "chwpart": chw,
        "amppart": amp,
        "tmbpart": tmb,
        "moopart": moo,
        "addrpart": addr,
    }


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
            hcode = detect_hcode(cur)
            cur.execute("SHOW COLUMNS FROM visit")
            vcols = {row["Field"].lower() for row in cur.fetchall()}

            cur.execute("SHOW COLUMNS FROM person")
            pcols = {row["Field"].lower() for row in cur.fetchall()}

            hcols = set()
            try:
                cur.execute("SHOW COLUMNS FROM house")
                hcols = {row["Field"].lower() for row in cur.fetchall()}
            except Exception:
                hcols = set()

            claimcode_expr = "IFNULL(v.claimcode_nhso, '')" if "claimcode_nhso" in vcols else "''"
            closed_expr = "IFNULL(v.nhso_authencode_closed, '')" if "nhso_authencode_closed" in vcols else "''"
            hici_expr = "IFNULL(v.hiciauthen_nhso, '')" if "hiciauthen_nhso" in vcols else "''"
            extra_auth_col = next((c for c in ("nhso_authencode", "authencode", "authen_code") if c in vcols), None)
            extra_auth_expr = f"IFNULL(v.`{extra_auth_col}`, '')" if extra_auth_col else "''"
            seq_expr = "IFNULL(v.nhso_seq_closed, '')" if "nhso_seq_closed" in vcols else "''"
            diagnote_expr = "IFNULL(v.diagnote, '')" if "diagnote" in vcols else "''"
            waist_expr = "v.waist" if "waist" in vcols else "NULL"
            money1_expr = "IFNULL(v.money1, 0)" if "money1" in vcols else "0"
            money2_expr = "IFNULL(v.money2, 0)" if "money2" in vcols else "0"
            money3_expr = "IFNULL(v.money3, 0)" if "money3" in vcols else "0"

            pro_expr = "IFNULL(p.procodemoi, '')" if "procodemoi" in pcols else "''"
            dist_expr = "IFNULL(p.distcodemoi, '')" if "distcodemoi" in pcols else "''"
            sub_expr = "IFNULL(p.subdistcodemoi, '')" if "subdistcodemoi" in pcols else "''"
            moo_expr = "IFNULL(p.mumoi, '')" if "mumoi" in pcols else "''"
            hno_expr = "IFNULL(p.hnomoi, '')" if "hnomoi" in pcols else "''"

            can_join_house = ("hcode" in pcols and "hcode" in hcols and "pcucode" in hcols)
            house_join = "LEFT JOIN house h ON h.pcucode = p.pcucodeperson AND h.hcode = p.hcode" if can_join_house else ""
            villcode_expr = "IFNULL(h.villcode, '')" if (can_join_house and "villcode" in hcols) else "''"
            house_hno_expr = "IFNULL(h.hno, '')" if (can_join_house and "hno" in hcols) else "''"

            ucols = set()
            try:
                cur.execute("SHOW COLUMNS FROM `user`")
                ucols = {row["Field"].lower() for row in cur.fetchall()}
            except Exception:
                ucols = set()
            can_join_user = ("username" in vcols and "username" in ucols)
            user_join = "LEFT JOIN `user` u ON u.username = v.username" if can_join_user else ""
            prov_name_expr = "CONCAT(IFNULL(u.fname, ''), ' ', IFNULL(u.lname, ''))" if (can_join_user and "fname" in ucols and "lname" in ucols) else "''"

            crcols = set()
            try:
                cur.execute("SHOW COLUMNS FROM cright")
                crcols = {row["Field"].lower() for row in cur.fetchall()}
            except Exception:
                crcols = set()
            can_join_cright = ("rightcode" in vcols and "rightcode" in crcols)
            cright_join = "LEFT JOIN cright cr ON cr.rightcode = v.rightcode" if can_join_cright else ""
            cr_grp_expr = "IFNULL(cr.rightgroup, '')" if (can_join_cright and "rightgroup" in crcols) else "''"
            cr_map_col = next((c for c in ("mapright", "rightcode_nhso", "nhso_code") if c in crcols), None)
            cr_map_expr = f"IFNULL(cr.`{cr_map_col}`, '')" if (can_join_cright and cr_map_col) else "''"
            cr_name_expr = "IFNULL(cr.rightname, '')" if (can_join_cright and "rightname" in crcols) else "''"

            pacols = set()
            try:
                cur.execute("SHOW COLUMNS FROM personaddresscontact")
                pacols = {row["Field"].lower() for row in cur.fetchall()}
            except Exception:
                pacols = set()
            can_join_pac = ("pcucodeperson" in pacols and "pid" in pacols and "provcode" in pacols and "distcode" in pacols and "subdistcode" in pacols)
            pac_join = "LEFT JOIN personaddresscontact pac ON pac.pcucodeperson = p.pcucodeperson AND pac.pid = p.pid" if can_join_pac else ""
            pac_pro_expr = "IFNULL(pac.provcode, '')" if can_join_pac else "''"
            pac_dist_expr = "IFNULL(pac.distcode, '')" if can_join_pac else "''"
            pac_sub_expr = "IFNULL(pac.subdistcode, '')" if can_join_pac else "''"
            pac_moo_expr = "IFNULL(pac.mu, '')" if (can_join_pac and "mu" in pacols) else "''"
            pac_hno_expr = "IFNULL(pac.hno, '')" if (can_join_pac and "hno" in pacols) else "''"

            cur.execute(f"""
                SELECT v.pcucode, v.visitno, v.visitdate, v.timestart, REPLACE(TRIM(p.idcard), '-', '') AS cid,
                       CONCAT(IFNULL(p.fname, ''), ' ', IFNULL(p.lname, '')) AS fullname,
                       IFNULL(v.rightcode, '') AS rightcode, IFNULL(v.rightno, '') AS rightno,
                       IFNULL(v.hosmain, '') AS hosmain, IFNULL(v.hossub, '') AS hossub,
                       {claimcode_expr} AS claimcode_nhso, {closed_expr} AS nhso_authencode_closed,
                       {hici_expr} AS hiciauthen_nhso, {extra_auth_expr} AS extra_authen, {seq_expr} AS nhso_seq_closed,
                       IFNULL(v.symptoms, '') AS symptoms, {diagnote_expr} AS diagnote,
                       v.pressure, v.temperature, v.weight, v.height, v.pulse, v.respri, {waist_expr} AS waist,
                       {money1_expr} AS money1, {money2_expr} AS money2, {money3_expr} AS money3,
                       IFNULL(v.username, '') AS username, {prov_name_expr} AS provider_name,
                       {pro_expr} AS procodemoi, {dist_expr} AS distcodemoi, {sub_expr} AS subdistcodemoi,
                       {moo_expr} AS mumoi, {hno_expr} AS hnomoi,
                       {villcode_expr} AS villcode, {house_hno_expr} AS house_hno,
                       {cr_grp_expr} AS rightgroup, {cr_map_expr} AS mapright, {cr_name_expr} AS rightname,
                       {pac_pro_expr} AS contact_pro, {pac_dist_expr} AS contact_dist, {pac_sub_expr} AS contact_sub,
                       {pac_moo_expr} AS contact_moo, {pac_hno_expr} AS contact_hno
                FROM visit v
                INNER JOIN person p ON v.pcucodeperson = p.pcucodeperson AND v.pid = p.pid
                {house_join}
                {user_join}
                {cright_join}
                {pac_join}
                WHERE v.visitdate BETWEEN %s AND %s AND p.idcard IS NOT NULL AND LENGTH(REPLACE(TRIM(p.idcard), '-', '')) = 13
                ORDER BY v.visitdate ASC, v.timestart ASC, v.visitno ASC
            """, (start_date, end_date))
            visit_rows = cur.fetchall()
            if not visit_rows:
                conn.close()
                return jsonify({"ok": True, "hcode": hcode, "rows": []})

            cur.execute("""
                SELECT d.pcucode, d.visitno, d.diagcode, d.dxtype
                FROM visitdiag d INNER JOIN visit v ON v.pcucode = d.pcucode AND v.visitno = d.visitno
                WHERE v.visitdate BETWEEN %s AND %s ORDER BY d.dxtype ASC
            """, (start_date, end_date))
            diag_map = {}
            for d in cur.fetchall():
                diag_map.setdefault((d["pcucode"], d["visitno"]), []).append({
                    "icd10": clean_icd10(d["diagcode"]),
                    "dxtype": str(d["dxtype"] or "01").strip()
                })

            drug_map = {}
            item_map = {}
            try:
                cur.execute("SHOW COLUMNS FROM cdrug")
                ccols = {row["Field"].lower() for row in cur.fetchall()}
                code24_expr = "IFNULL(c.drugcode24, '')" if "drugcode24" in ccols else ("IFNULL(c.code24, '')" if "code24" in ccols else "''")
                tmt_col = next((col for col in ("tmtcode", "tmt", "tpu_code", "tmtid", "ttmtcode") if col in ccols), None)
                tmt_expr = f"IFNULL(c.`{tmt_col}`, '')" if tmt_col else "''"
                adp_col = next((col for col in ("nhso_adp_code", "adpcode", "code_nhso", "stdcode", "drugcgd") if col in ccols), None)
                adp_expr = f"IFNULL(c.`{adp_col}`, '')" if adp_col else "''"
                icd9_col = next((col for col in ("mapicd9", "icd9", "icd9cm") if col in ccols), None)
                icd9_expr = f"IFNULL(c.`{icd9_col}`, '')" if icd9_col else "''"
                dtype_expr = "IFNULL(c.drugtype, '')" if "drugtype" in ccols else "''"
                dname_expr = "IFNULL(c.drugname, '')" if "drugname" in ccols else "''"
                cur.execute(f"""
                    SELECT d.pcucode, d.visitno, TRIM(d.drugcode) AS drugcode,
                           {dname_expr} AS drugname, {dtype_expr} AS drugtype,
                           {code24_expr} AS code24, {tmt_expr} AS tmtcode,
                           {adp_expr} AS adpcode, {icd9_expr} AS icd9,
                           IFNULL(d.unit, 1) AS qty, IFNULL(d.realprice, 0) AS unitprice
                    FROM visitdrug d
                    INNER JOIN visit v ON v.pcucode = d.pcucode AND v.visitno = d.visitno
                    LEFT JOIN cdrug c ON c.drugcode = d.drugcode
                    WHERE v.visitdate BETWEEN %s AND %s AND IFNULL(d.unit, 0) > 0
                """, (start_date, end_date))
                for it in cur.fetchall():
                    k = (it["pcucode"], it["visitno"])
                    qty = max(1.0, float(it["qty"] or 1))
                    up = max(0.0, float(it["unitprice"] or 0))
                    drug_map[k] = drug_map.get(k, 0.0) + (qty * up)
                    item_map.setdefault(k, []).append({
                        "drugcode": (it["drugcode"] or "").strip(),
                        "drugname": (it["drugname"] or "").strip(),
                        "drugtype": (it["drugtype"] or "").strip(),
                        "code24": (it["code24"] or "").strip(),
                        "tmtcode": (it["tmtcode"] or "").strip(),
                        "adpcode": (it["adpcode"] or "").strip(),
                        "icd9": (it["icd9"] or "").strip(),
                        "qty": qty,
                        "unitprice": up
                    })
            except Exception:
                cur.execute("""
                    SELECT d.pcucode, d.visitno, SUM(IFNULL(d.unit, 0) * IFNULL(d.realprice, 0)) AS drug_total
                    FROM visitdrug d INNER JOIN visit v ON v.pcucode = d.pcucode AND v.visitno = d.visitno
                    WHERE v.visitdate BETWEEN %s AND %s GROUP BY d.pcucode, d.visitno
                """, (start_date, end_date))
                drug_map = {(d["pcucode"], d["visitno"]): float(d["drug_total"] or 0) for d in cur.fetchall()}
        conn.close()

        used_times_by_date, rows = {}, []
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
            pdx, sec_dx = "", []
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
            ep_code = extract_ep_code(r["nhso_authencode_closed"], r["claimcode_nhso"], r["hiciauthen_nhso"], r.get("extra_authen"))
            addr_info = _extract_jhcis_address(r)

            rows.append({
                "visit_key": f"{r['pcucode']}_{r['visitno']}",
                "visitno": r["visitno"],
                "vstdate": vdate,
                "cid": r["cid"],
                "fullname": (r["fullname"] or "").strip(),
                "vsttime": unique_time,
                "auto_visit_type": is_office_hours(vdate, unique_time),
                "rightcode": (r["rightcode"] or "").strip(),
                "inscl_hint": infer_inscl_hint(r["rightcode"], r.get("rightgroup", ""), r.get("mapright", ""), r.get("rightname", "")),
                "rightno": r["rightno"],
                "hosmain": r["hosmain"],
                "hossub": r["hossub"],
                "auth_code": ep_code,
                "nhso_seq": (r["nhso_seq_closed"] or "").strip(),
                "symptoms": (r["symptoms"] or "").strip(),
                "diagnote": (r["diagnote"] or "").strip(),
                "bps": bps,
                "bpd": bpd,
                "temperature": to_float_or_none(r["temperature"], 30.0, 45.0),
                "bw": to_float_or_none(r["weight"], 0.5, 350.0),
                "height": to_float_or_none(r["height"], 30.0, 250.0),
                "pulse": to_float_or_none(r["pulse"], 20.0, 250.0),
                "rr": to_float_or_none(r["respri"], 5.0, 80.0),
                "waist": to_float_or_none(r["waist"], 20.0, 250.0),
                "pdx": pdx,
                "sec_dx": sec_dx,
                "items": item_map.get(key, []),
                "income": income,
                "paid_money": float(r["money2"] or 0),
                "rcpt_money": float(r["money3"] or 0),
                "username": r["username"],
                "provider_name": (r["provider_name"] or "").strip(),
                **addr_info,
            })
        return jsonify({"ok": True, "hcode": hcode, "rows": rows})
    except Exception as e:
        return jsonify({"ok": False, "message": f"ดึงข้อมูลไม่สำเร็จ: {str(e)}"})


def open_in_chrome(url: str):
    chrome_paths = [
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
        os.path.expandvars(r"%LOCALAPPDATA%\Google\Chrome\Application\chrome.exe"),
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    ]
    for path in chrome_paths:
        if os.path.isfile(path):
            try:
                subprocess.Popen([path, url])
                return
            except Exception:
                pass
    try:
        webbrowser.open(url)
    except Exception:
        pass


if __name__ == "__main__":
    if getattr(sys, "frozen", False):
        try:
            _cur_e = os.path.abspath(sys.executable)
            _cur_d = os.path.dirname(_cur_e)
            _base_e = os.path.basename(_cur_e)
            for _fn in os.listdir(_cur_d):
                if _fn == f"{_base_e}.bak" or _fn.startswith(f"{_base_e}.old_"):
                    try:
                        os.remove(os.path.join(_cur_d, _fn))
                    except Exception:
                        pass
        except Exception:
            pass
    relaunch_port_raw = os.environ.get("EHP_RELAUNCH_PORT", "").strip()
    is_relaunch = os.environ.get("EHP_RELAUNCHED_UPDATE", "").strip() == "1"
    pref_port = int(relaunch_port_raw) if relaunch_port_raw.isdigit() else 5050
    port = find_free_port(pref_port, retry_preferred_sec=(5.0 if is_relaunch else 0.0))
    ACTIVE_SERVER_PORT = port
    url = f"http://127.0.0.1:{port}"
    print(f"======================================================")
    print(f" JHCIS -> EHP Cloud Pro v{APP_VERSION} started: {url}")
    print(f"======================================================", flush=True)

    def _open_browser_smart():
        if is_relaunch and _CLIENT_RECONNECTED:
            return
        open_in_chrome(url)

    threading.Timer(3.5 if is_relaunch else 1.0, _open_browser_smart).start()
    app.run(host="127.0.0.1", port=port, debug=False, use_reloader=False, threaded=True)