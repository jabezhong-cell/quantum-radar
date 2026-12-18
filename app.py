import asyncio
import base64
import hashlib
import hmac
import json
import os
import smtplib
import time
import urllib.parse
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from pathlib import Path
from typing import Optional

import httpx
from bs4 import BeautifulSoup
from fastapi import BackgroundTasks, FastAPI, HTTPException, Header, Depends
from fastapi.responses import HTMLResponse, FileResponse, Response
from pydantic import BaseModel

# 환경변수 우선 적용 (기본값 "0000")
ADMIN_MASTER_PIN = os.environ.get("ADMIN_MASTER_PIN", "0000")

# 한국 표준시 (KST, UTC+9)
KST = timezone(timedelta(hours=9))


def now_kst() -> datetime:
    return datetime.now(KST)


BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = Path(os.environ.get("DATA_DIR", str(BASE_DIR)))
DATA_DIR.mkdir(parents=True, exist_ok=True)

HISTORY_FILE = DATA_DIR / "yesterday_rankings.json"
USERS_FILE = DATA_DIR / "users.json"
WATCHLISTS_FILE = DATA_DIR / "watchlists.json"
HOLDINGS_FILE = DATA_DIR / "holdings.json"
CUSTOM_INDICES_FILE = DATA_DIR / "custom_indices.json"
LOGO_FILE = BASE_DIR / "logo.png"

# Supabase 클라우드 DB (REST API over HTTPS, 추가 pip 패키지 불필요)
SUPABASE_URL = os.environ.get("SUPABASE_URL", "").strip().rstrip("/")
SUPABASE_KEY = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", os.environ.get("SUPABASE_KEY", "")).strip()
SUPABASE_TABLE = "app_store"
SUPABASE_CACHE_TTL = 3.0
SUPABASE_KEY_MAP = {
    USERS_FILE.name: "users",
    WATCHLISTS_FILE.name: "watchlists",
    HOLDINGS_FILE.name: "holdings",
    CUSTOM_INDICES_FILE.name: "custom_indices",
    HISTORY_FILE.name: "yesterday_rankings",
}
_SUPABASE_CACHE: dict[str, tuple[float, object]] = {}

SESSION_SECRET = os.environ.get("SESSION_SECRET", f"quantum-radar-{ADMIN_MASTER_PIN}")

# 신규 회원가입 이메일 알림 설정 (Resend HTTPS API 우선, Gmail SMTP 백업)
RESEND_API_KEY = os.environ.get("RESEND_API_KEY", "").strip()
RESEND_FROM = os.environ.get("RESEND_FROM", "onboarding@resend.dev").strip()
ADMIN_NOTIFY_EMAIL = os.environ.get("ADMIN_NOTIFY_EMAIL", "jabezhong@gmail.com").strip()
SMTP_HOST = os.environ.get("SMTP_HOST", "smtp.gmail.com").strip()
SMTP_PORT = int(os.environ.get("SMTP_PORT", "587"))
SMTP_USER = os.environ.get("SMTP_USER", "jabezhong@gmail.com").strip()
SMTP_PASSWORD = os.environ.get("SMTP_PASSWORD", "").strip()
APP_PUBLIC_URL = os.environ.get("APP_PUBLIC_URL", "").rstrip("/")

app = FastAPI(title="퀀텀결나라(주) 증시·지수 실시간 레이더")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Referer": "https://finance.naver.com/",
}

YAHOO_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json",
}

YAHOO_SYMBOL_MAP = {
    ".INX": "^GSPC",
    ".NDX": "^NDX",
    ".DJI": "^DJI",
    ".SOX": "^SOX",
    ".RUT": "^RUT",
    "CLcv1": "CL=F",
    "GCcv1": "GC=F",
    "SIcv1": "SI=F",
    "NGcv1": "NG=F",
}

CACHE = {
    "rankings": {"ts": 0, "data": None},
    "indices": {"ts": 0, "data": None},
    "econ": {"ts": 0, "data": None},
}
_LAST_VALID_INDEX_QUOTES: dict[str, dict] = {}


def _is_valid_quote_price(price_val) -> bool:
    if price_val is None:
        return False
    s = str(price_val).strip().replace(",", "")
    if not s or s == "-":
        return False
    try:
        v = float(s)
        return v > 0
    except ValueError:
        return False


def _preserve_last_valid_quote(item: dict) -> dict:
    sym = item.get("symbol", "")
    if not sym:
        return item
    if _is_valid_quote_price(item.get("price")):
        _LAST_VALID_INDEX_QUOTES[sym] = dict(item)
        return item
    prev = _LAST_VALID_INDEX_QUOTES.get(sym)
    if prev:
        fallback = dict(prev)
        fallback["stale"] = True
        return fallback
    return item



class LoginRequest(BaseModel):
    username: str
    password: str
    device_id: Optional[str] = ""


class RegisterRequest(BaseModel):
    username: str
    password: str
    name: str
    contact: Optional[str] = ""


class AdminLoginRequest(BaseModel):
    pin: str


class UserCreateRequest(BaseModel):
    username: str
    password: str
    name: str
    expires_at: str


class UserUpdateRequest(BaseModel):
    username: str
    password: Optional[str] = None
    name: str
    expires_at: str
    is_active: bool
    status: Optional[str] = None


class HoldingItem(BaseModel):
    code: str
    name: str
    buy_price: float
    quantity: int


class WatchlistItem(BaseModel):
    category: str
    symbol: str
    name: str
    memo: Optional[str] = ""


class CustomIndexItem(BaseModel):
    group: str      # "global" or "domestic"
    name: str
    symbol: str
    category: str   # "us_index", "kr_index", "commodity_energy", "commodity_metals", "crypto"
    unit: str = "pt"


class QuotesRequest(BaseModel):
    codes: list[str]


class CustomIndicesQuotesRequest(BaseModel):
    items: list[CustomIndexItem]


def is_supabase_configured() -> bool:
    return bool(SUPABASE_URL and SUPABASE_KEY)


def _supabase_key_for_path(path: Path) -> str:
    return SUPABASE_KEY_MAP.get(path.name, path.stem)


def _supabase_headers(prefer: Optional[str] = None) -> dict:
    headers = {
        "apikey": SUPABASE_KEY,
        "Content-Type": "application/json",
    }
    # Only legacy JWT keys (eyJ...) should be sent in Authorization: Bearer.
    # New Supabase API keys (sb_secret_... / sb_publishable_...) are NOT JWTs.
    if SUPABASE_KEY and SUPABASE_KEY.startswith("eyJ"):
        headers["Authorization"] = f"Bearer {SUPABASE_KEY}"
    if prefer:
        headers["Prefer"] = prefer
    return headers


def load_json(path: Path, default):
    if is_supabase_configured():
        key = _supabase_key_for_path(path)
        now_ts = time.time()
        cached = _SUPABASE_CACHE.get(key)
        if cached and (now_ts - cached[0]) < SUPABASE_CACHE_TTL:
            return cached[1]
        try:
            url = f"{SUPABASE_URL}/rest/v1/{SUPABASE_TABLE}?key=eq.{urllib.parse.quote(key, safe='')}&select=value"
            resp = httpx.get(url, headers=_supabase_headers(), timeout=5.0)
            if resp.status_code == 200:
                rows = resp.json()
                if isinstance(rows, list) and len(rows) > 0 and "value" in rows[0]:
                    val = rows[0]["value"]
                    _SUPABASE_CACHE[key] = (now_ts, val)
                    return val
                if isinstance(rows, list) and len(rows) == 0:
                    # 테이블에 아직 키가 없으면 로컬 파일 폴백 또는 기본값 반환
                    if path.exists():
                        try:
                            return json.loads(path.read_text(encoding="utf-8"))
                        except Exception:
                            return default
                    return default
        except Exception as e:
            print(f"[Supabase load_json 오류: {key}] {e}")

    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def load_json_strict(path: Path, default):
    """쓰기(Read-Modify-Write) 전용: Supabase 조회 실패 시 빈 값으로 덮어쓰지 않도록 예외 발생."""
    if is_supabase_configured():
        key = _supabase_key_for_path(path)
        url = f"{SUPABASE_URL}/rest/v1/{SUPABASE_TABLE}?key=eq.{urllib.parse.quote(key, safe='')}&select=value"
        try:
            resp = httpx.get(url, headers=_supabase_headers(), timeout=8.0)
        except Exception as e:
            print(f"[Supabase load_json_strict 네트워크 오류: {key}] {e}")
            raise HTTPException(status_code=503, detail=f"클라우드 DB({key}) 연결이 일시적으로 불안정합니다. 데이터 보호를 위해 저장을 중단했습니다.")
        if resp.status_code != 200:
            snippet = (resp.text or "").replace("\n", " ").replace(SUPABASE_KEY, "[REDACTED]")[:120].strip() if SUPABASE_KEY else (resp.text or "").replace("\n", " ")[:120].strip()
            print(f"[Supabase load_json_strict 실패: {key}] HTTP {resp.status_code} {snippet}")
            detail_msg = f"클라우드 DB({key}) 조회 실패 (HTTP {resp.status_code}). 데이터 보호를 위해 저장을 중단했습니다."
            if snippet:
                detail_msg += f" ({snippet})"
            raise HTTPException(status_code=503, detail=detail_msg)
        rows = resp.json()
        if isinstance(rows, list) and len(rows) > 0 and "value" in rows[0]:
            val = rows[0]["value"]
            if val is None:
                return default
            if isinstance(val, str):
                try:
                    val = json.loads(val)
                except Exception:
                    return default
            _SUPABASE_CACHE[key] = (time.time(), val)
            return val
        if path.exists():
            try:
                return json.loads(path.read_text(encoding="utf-8"))
            except Exception:
                return default
        return default

    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def save_json(path: Path, data):
    try:
        path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as e:
        print(f"[Local save_json 오류: {path.name}] {e}")

    if is_supabase_configured():
        key = _supabase_key_for_path(path)
        payload = {
            "key": key,
            "value": data,
            "updated_at": now_kst().isoformat(),
        }
        try:
            url = f"{SUPABASE_URL}/rest/v1/{SUPABASE_TABLE}"
            resp = httpx.post(
                url,
                headers=_supabase_headers(prefer="resolution=merge-duplicates,return=minimal"),
                json=payload,
                timeout=5.0,
            )
            if resp.status_code in (200, 201, 204):
                _SUPABASE_CACHE[key] = (time.time(), data)
            else:
                _SUPABASE_CACHE.pop(key, None)
                print(f"[Supabase save_json 실패: {key}] HTTP {resp.status_code} {resp.text[:200]}")
        except Exception as e:
            _SUPABASE_CACHE.pop(key, None)
            print(f"[Supabase save_json 오류: {key}] {e}")


_initial_existing_users = load_json(USERS_FILE, {})
if not _initial_existing_users:
    initial_users = {
        "demo_user": {
            "username": "demo_user",
            "password": "user1234",
            "name": "시연 사용자 1",
            "is_active": True,
            "device_id": None,
            "expires_at": "2027-12-31",
            "created_at": now_kst().strftime("%Y-%m-%d %H:%M:%S"),
            "last_login_at": "",
        }
    }
    save_json(USERS_FILE, initial_users)

seed_users_raw = os.environ.get("SEED_USERS_JSON", "").strip()
if seed_users_raw:
    try:
        seed_users = json.loads(seed_users_raw)
        if isinstance(seed_users, dict):
            existing_users = load_json(USERS_FILE, {})
            changed = False
            for uname, udata in seed_users.items():
                if uname not in existing_users and isinstance(udata, dict):
                    existing_users[uname] = udata
                    changed = True
            if changed:
                save_json(USERS_FILE, existing_users)
    except Exception:
        pass


def create_stateless_token(username: str, name: str, is_admin: bool, ttl_seconds: int = 86400) -> str:
    payload = {
        "username": username,
        "name": name,
        "is_admin": is_admin,
        "exp": int(now_kst().timestamp()) + ttl_seconds,
    }
    payload_bytes = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    payload_b64 = base64.urlsafe_b64encode(payload_bytes).decode("ascii").rstrip("=")
    sig = hmac.new(SESSION_SECRET.encode("utf-8"), payload_b64.encode("ascii"), hashlib.sha256).digest()
    sig_b64 = base64.urlsafe_b64encode(sig).decode("ascii").rstrip("=")
    return f"{payload_b64}.{sig_b64}"


def verify_stateless_token(token: str) -> Optional[dict]:
    if "." not in token:
        return None
    try:
        payload_b64, sig_b64 = token.split(".", 1)
        expected_sig = hmac.new(SESSION_SECRET.encode("utf-8"), payload_b64.encode("ascii"), hashlib.sha256).digest()
        expected_b64 = base64.urlsafe_b64encode(expected_sig).decode("ascii").rstrip("=")
        if not hmac.compare_digest(sig_b64, expected_b64):
            return None
        padded = payload_b64 + "=" * (-len(payload_b64) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
        if now_kst().timestamp() > float(payload.get("exp", 0)):
            return None
        return payload
    except Exception:
        return None


def get_current_user(authorization: Optional[str] = Header(None)):
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="인증 토큰이 없습니다.")
    token = authorization.split(" ")[1]
    session = verify_stateless_token(token)
    if not session:
        raise HTTPException(status_code=401, detail="인증 세션이 만료되었거나 유효하지 않습니다.")
    if not session.get("is_admin"):
        users = load_json(USERS_FILE, {})
        user = users.get(session.get("username"))
        if not user:
            raise HTTPException(status_code=401, detail="등록되지 않은 사용자입니다.")
        if not user.get("is_active"):
            raise HTTPException(status_code=403, detail="승인 보류 또는 정지된 계정입니다. 관리자에게 문의하세요.")
        today_str = now_kst().strftime("%Y-%m-%d")
        if user.get("expires_at", "") < today_str:
            raise HTTPException(status_code=403, detail="계정 이용 기간이 만료되었습니다.")
    return session


def require_admin(session=Depends(get_current_user)):
    if not session.get("is_admin"):
        raise HTTPException(status_code=403, detail="관리자 권한이 필요합니다.")
    return session


# ------------------------------------------
# 1. 국내 순위 수집 (네이버 모바일 JSON API 우선 + PC HTML 백업, TOP 20)
# ------------------------------------------
MOBILE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
        "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1"
    ),
    "Referer": "https://m.stock.naver.com/",
    "Accept": "application/json",
}


async def fetch_naver_mobile_ranking(client: httpx.AsyncClient, sort_type: str, market: str, page_size: int = 20) -> list:
    url = f"https://m.stock.naver.com/api/stocks/{sort_type}/{market}?page=1&pageSize={page_size}"
    try:
        resp = await client.get(url, headers=MOBILE_HEADERS, timeout=8.0)
        if resp.status_code != 200:
            return []
        payload = resp.json()
        stocks = payload.get("stocks") if isinstance(payload, dict) else None
        if not stocks:
            return []
        items = []
        for s in stocks[:page_size]:
            code = str(s.get("itemCode", "")).strip()
            name = str(s.get("stockName", "")).strip()
            if not code or not name:
                continue
            price_str = str(s.get("closePrice", "0")).replace(",", "")
            rate_str = str(s.get("fluctuationsRatio", "0")).replace(",", "").replace("%", "").replace("+", "")
            vol_str = str(s.get("accumulatedTradingVolume", "0")).replace(",", "")
            try:
                price = int(float(price_str))
                rate = float(rate_str)
                volume = int(float(vol_str))
            except ValueError:
                continue
            items.append({
                "rank": len(items) + 1,
                "code": code,
                "name": name,
                "price": price,
                "rate": rate,
                "volume": volume,
                "category": "stock",
            })
        return items
    except Exception:
        return []


async def fetch_naver_ranking_table(client: httpx.AsyncClient, url: str) -> list:
    try:
        resp = await client.get(url, headers=HEADERS, timeout=8.0)
        html = resp.content.decode("euc-kr", errors="replace")
        soup = BeautifulSoup(html, "html.parser")
        rows = soup.select("table.type_2 tr")
        items = []
        for tr in rows:
            link = tr.select_one("a.tltle")
            if not link:
                continue
            tds = tr.find_all("td")
            if len(tds) < 6:
                continue
            href = link.get("href", "")
            code = href.split("code=")[-1][:6] if "code=" in href else ""
            name = link.get_text(strip=True)
            price_str = tds[2].get_text(strip=True).replace(",", "")
            rate_str = tds[4].get_text(strip=True).replace("%", "").replace("+", "")
            vol_str = tds[5].get_text(strip=True).replace(",", "")
            try:
                price = int(price_str)
                rate = float(rate_str)
                volume = int(vol_str)
            except ValueError:
                continue
            items.append({
                "rank": len(items) + 1,
                "code": code,
                "name": name,
                "price": price,
                "rate": rate,
                "volume": volume,
                "category": "stock",
            })
            if len(items) >= 20:
                break
        return items
    except Exception:
        return []


async def fetch_ranking_with_fallback(client: httpx.AsyncClient, sort_type: str, market: str, html_url: str) -> list:
    items = await fetch_naver_mobile_ranking(client, sort_type, market, page_size=20)
    if items:
        return items
    return await fetch_naver_ranking_table(client, html_url)


async def get_all_domestic_rankings() -> dict:
    now = time.time()
    if CACHE["rankings"]["data"] and now - CACHE["rankings"]["ts"] < 5:
        return CACHE["rankings"]["data"]

    specs = {
        "kospi_volume": ("quantTop", "KOSPI", "https://finance.naver.com/sise/sise_quant.naver?sosok=0"),
        "kosdaq_volume": ("quantTop", "KOSDAQ", "https://finance.naver.com/sise/sise_quant.naver?sosok=1"),
        "kospi_rise": ("up", "KOSPI", "https://finance.naver.com/sise/sise_rise.naver?sosok=0"),
        "kosdaq_rise": ("up", "KOSDAQ", "https://finance.naver.com/sise/sise_rise.naver?sosok=1"),
        "kospi_fall": ("down", "KOSPI", "https://finance.naver.com/sise/sise_fall.naver?sosok=0"),
        "kosdaq_fall": ("down", "KOSDAQ", "https://finance.naver.com/sise/sise_fall.naver?sosok=1"),
    }

    async with httpx.AsyncClient() as client:
        tasks = {k: fetch_ranking_with_fallback(client, st, mk, u) for k, (st, mk, u) in specs.items()}
        results = await asyncio.gather(*tasks.values())
        data = dict(zip(tasks.keys(), results))

    now_dt = now_kst()
    structured = {
        "updated_at": now_dt.strftime("%H:%M:%S"),
        "kospi": {
            "volume": data["kospi_volume"],
            "rise": data["kospi_rise"],
            "fall": data["kospi_fall"],
        },
        "kosdaq": {
            "volume": data["kosdaq_volume"],
            "rise": data["kosdaq_rise"],
            "fall": data["kosdaq_fall"],
        },
    }
    CACHE["rankings"] = {"ts": now, "data": structured}

    # 평일 KST 15:30 이후 정규장 마감 스냅샷을 거래일당 1회만 기록 (장중 덮어쓰기·히스토리 유실 방지)
    today_str = now_dt.strftime("%Y-%m-%d")
    hm = now_dt.hour * 100 + now_dt.minute
    if now_dt.weekday() < 5 and hm >= 1530 and structured["kospi"]["volume"]:
        try:
            raw_history = load_json_strict(HISTORY_FILE, {})
            history = raw_history if isinstance(raw_history, dict) else {}
            if today_str not in history:
                history[today_str] = structured
                valid_dates = sorted(
                    k for k, v in history.items()
                    if isinstance(k, str) and len(k) == 10 and k[4] == "-" and k[7] == "-" and isinstance(v, dict)
                )
                for old_key in valid_dates[:-10]:
                    history.pop(old_key, None)
                save_json(HISTORY_FILE, history)
        except Exception as e:
            print(f"[WARN] closing snapshot save skipped: {e}")

    return structured


# ------------------------------------------
# 2. 글로벌 + 국내 주요 지수 및 사용자 지정 항목 수집
# ------------------------------------------
async def fetch_json_safe(client: httpx.AsyncClient, url: str, headers: dict = None):
    try:
        r = await client.get(url, headers=headers or HEADERS, timeout=7.0)
        return r.json()
    except Exception:
        return None


def parse_naver_basic(raw: dict, name: str, symbol: str, category: str, unit: str = "", removable: bool = False) -> dict:
    if not raw or not isinstance(raw, dict):
        return {
            "name": name, "symbol": symbol, "category": category,
            "price": "-", "change": "0", "rate": 0.0, "unit": unit, "removable": removable
        }
    price = str(raw.get("closePrice", "-"))
    change = str(raw.get("compareToPreviousClosePrice", "0"))
    try:
        rate = float(str(raw.get("fluctuationsRatio", "0")).replace(",", ""))
    except ValueError:
        rate = 0.0
    return {
        "name": name,
        "symbol": symbol,
        "category": category,
        "price": price,
        "change": change,
        "rate": rate,
        "unit": unit,
        "removable": removable,
    }


async def fetch_yahoo_quote(
    client: httpx.AsyncClient,
    yahoo_sym: str,
    name: str,
    symbol: str,
    category: str,
    unit: str = "pt",
    removable: bool = False,
) -> Optional[dict]:
    encoded = urllib.parse.quote(yahoo_sym, safe="")
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{encoded}?interval=1m&range=1d"
    raw = await fetch_json_safe(client, url, headers=YAHOO_HEADERS)
    try:
        results = (raw or {}).get("chart", {}).get("result") or []
        if not results:
            return None
        meta = results[0].get("meta") or {}
        price = meta.get("regularMarketPrice")
        if price is None:
            return None
        price_f = float(price)
        prev = meta.get("chartPreviousClose")
        if prev is None:
            prev = meta.get("previousClose")
        prev_f = float(prev) if prev is not None else price_f
        diff = price_f - prev_f
        rate = round((diff / prev_f) * 100, 2) if prev_f else 0.0
        return {
            "name": name,
            "symbol": symbol,
            "category": category,
            "price": f"{price_f:,.2f}",
            "change": f"{diff:+,.2f}",
            "rate": rate,
            "unit": unit,
            "removable": removable,
            "source": "yahoo",
            "market_time": meta.get("regularMarketTime"),
        }
    except Exception:
        return None


async def fetch_yahoo_or_naver_quote(
    client: httpx.AsyncClient,
    naver_url: str,
    name: str,
    symbol: str,
    category: str,
    unit: str = "pt",
    removable: bool = False,
) -> dict:
    yahoo_sym = YAHOO_SYMBOL_MAP.get(symbol)
    if not yahoo_sym and (symbol.startswith("^") or symbol.endswith("=F")):
        yahoo_sym = symbol

    if yahoo_sym:
        yq = await fetch_yahoo_quote(client, yahoo_sym, name, symbol, category, unit, removable=removable)
        if yq:
            return yq

    raw = await fetch_json_safe(client, naver_url)
    return parse_naver_basic(raw, name, symbol, category, unit, removable=removable)


async def fetch_custom_index_quote(client: httpx.AsyncClient, item: dict) -> dict:
    cat = item.get("category", "us_index")
    sym = item.get("symbol", "")
    name = item.get("name", sym)
    unit = item.get("unit", "pt")

    if cat == "crypto":
        raw = await fetch_json_safe(client, f"https://api.upbit.com/v1/ticker?markets={sym}")
        if isinstance(raw, list) and len(raw) > 0:
            b = raw[0]
            return {
                "name": name, "symbol": sym, "category": cat,
                "price": f"{int(b.get('trade_price', 0)):,}",
                "change": f"{int(b.get('signed_change_price', 0)):+,}",
                "rate": round(float(b.get("signed_change_rate", 0)) * 100, 2),
                "unit": unit, "removable": True,
            }
        return {"name": name, "symbol": sym, "category": cat, "price": "-", "change": "0", "rate": 0.0, "unit": unit, "removable": True}

    if cat == "kr_index":
        url = f"https://m.stock.naver.com/api/index/{sym}/basic"
        raw = await fetch_json_safe(client, url)
        return parse_naver_basic(raw, name, sym, cat, unit, removable=True)

    if cat == "commodity_energy":
        url = f"https://api.stock.naver.com/marketindex/energy/{sym}"
    elif cat == "commodity_metals":
        url = f"https://api.stock.naver.com/marketindex/metals/{sym}"
    else:
        url = f"https://api.stock.naver.com/index/{sym}/basic"

    return await fetch_yahoo_or_naver_quote(client, url, name, sym, cat, unit, removable=True)


async def get_global_and_domestic_indices() -> dict:
    now = time.time()
    if CACHE["indices"]["data"] and now - CACHE["indices"]["ts"] < 5:
        return CACHE["indices"]["data"]

    custom_items = []

    async with httpx.AsyncClient() as client:
        t_kospi = fetch_json_safe(client, "https://m.stock.naver.com/api/index/KOSPI/basic")
        t_kpi200 = fetch_json_safe(client, "https://m.stock.naver.com/api/index/KPI200/basic")
        t_kosdaq = fetch_json_safe(client, "https://m.stock.naver.com/api/index/KOSDAQ/basic")
        t_ksq150 = fetch_json_safe(client, "https://m.stock.naver.com/api/index/KSQ150/basic")

        t_sp500 = fetch_yahoo_or_naver_quote(client, "https://api.stock.naver.com/index/.INX/basic", "미국 S&P 500", ".INX", "us_index", "pt")
        t_ndx100 = fetch_yahoo_or_naver_quote(client, "https://api.stock.naver.com/index/.NDX/basic", "나스닥 100", ".NDX", "us_index", "pt")
        t_dow = fetch_yahoo_or_naver_quote(client, "https://api.stock.naver.com/index/.DJI/basic", "다우존스 산업", ".DJI", "us_index", "pt")

        t_oil = fetch_yahoo_or_naver_quote(client, "https://api.stock.naver.com/marketindex/energy/CLcv1", "크루드오일 (WTI)", "CLcv1", "commodity_energy", "$/배럴")
        t_gold = fetch_yahoo_or_naver_quote(client, "https://api.stock.naver.com/marketindex/metals/GCcv1", "골드 (국제 금)", "GCcv1", "commodity_metals", "$/온스")
        t_btc = fetch_json_safe(client, "https://api.upbit.com/v1/ticker?markets=KRW-BTC")

        custom_tasks = [fetch_custom_index_quote(client, c) for c in custom_items]

        res = await asyncio.gather(
            t_kospi, t_kpi200, t_kosdaq, t_ksq150,
            t_sp500, t_ndx100, t_dow, t_oil, t_gold, t_btc,
            *custom_tasks
        )

    r_kospi, r_kpi200, r_kosdaq, r_ksq150, q_sp500, q_ndx100, q_dow, q_oil, q_gold, r_btc = res[:10]
    r_customs = res[10:]

    btc_item = {"name": "비트코인 (BTC)", "symbol": "KRW-BTC", "category": "crypto", "price": "-", "change": "0", "rate": 0.0, "unit": "원", "removable": False}
    if isinstance(r_btc, list) and len(r_btc) > 0:
        b = r_btc[0]
        btc_item["price"] = f"{int(b.get('trade_price', 0)):,}"
        btc_item["change"] = f"{int(b.get('signed_change_price', 0)):+,}"
        btc_item["rate"] = round(float(b.get("signed_change_rate", 0)) * 100, 2)

    global_list = [
        _preserve_last_valid_quote(q_sp500),
        _preserve_last_valid_quote(q_ndx100),
        _preserve_last_valid_quote(q_dow),
        _preserve_last_valid_quote(q_oil),
        _preserve_last_valid_quote(q_gold),
        _preserve_last_valid_quote(btc_item),
    ]

    domestic_list = [
        _preserve_last_valid_quote(parse_naver_basic(r_kospi, "코스피 (KOSPI)", "KOSPI", "kr_index", "pt")),
        _preserve_last_valid_quote(parse_naver_basic(r_kpi200, "코스피 200", "KPI200", "kr_index", "pt")),
        _preserve_last_valid_quote(parse_naver_basic(r_kosdaq, "코스닥 (KOSDAQ)", "KOSDAQ", "kr_index", "pt")),
        _preserve_last_valid_quote(parse_naver_basic(r_ksq150, "코스닥 150", "KSQ150", "kr_index", "pt")),
    ]

    for meta, quote in zip(custom_items, r_customs):
        safe_q = _preserve_last_valid_quote(quote)
        if meta.get("group") == "domestic":
            domestic_list.append(safe_q)
        else:
            global_list.append(safe_q)

    payload = {
        "updated_at": now_kst().strftime("%H:%M:%S"),
        "global": global_list,
        "domestic": domestic_list,
    }
    CACHE["indices"] = {"ts": now, "data": payload}
    return payload


def get_market_session_status() -> dict:
    now = now_kst()
    hm = now.hour * 100 + now.minute
    weekday = now.weekday()

    if weekday >= 5:
        return {"phase": "주말 휴장 · 글로벌 크립토 가동", "badge": "주말", "desc": "국내 정규장은 휴장입니다. 글로벌 지수와 비트코인 흐름을 확인하세요."}
    if 800 <= hm < 900:
        return {"phase": "개장 전 프리마켓 (08:00~09:00)", "badge": "개장전", "desc": "넥스트레이드(NXT) 프리마켓 및 KRX 장전 동시호가 시간입니다."}
    if 900 <= hm <= 1530:
        return {"phase": "국내 정규장 실시간 거래중", "badge": "장중", "desc": "코스피·코스닥 정규장 및 KRX/NXT 거래가 활발히 진행 중입니다 (5초 자동 갱신)."}
    if 1530 < hm <= 2000:
        return {"phase": "장 마감 · 애프터마켓 & 야간선물", "badge": "장후/야간", "desc": "정규장 마감. NXT 애프터마켓 및 코스피200 야간선물을 주목하세요."}
    return {"phase": "야간 거래 · 미국 정규장 및 야간선물", "badge": "야간장", "desc": "미국 본장(S&P500·나스닥100) 및 코스피200 야간선물 실시간 가동 시간입니다."}


# ------------------------------------------
# API 라우트
# ------------------------------------------
def send_signup_notification_email(name: str, username: str, contact: str, requested_at: str) -> bool:
    admin_url = f"{APP_PUBLIC_URL}/admin-qg" if APP_PUBLIC_URL else "/admin-qg"
    subject = f"[퀀텀증권] 신규 회원가입 승인 요청 - {name} ({username})"
    body = (
        f"퀀텀결나라(주) 증시·지수 실시간 레이더 신규 회원가입 신청이 접수되었습니다.\n\n"
        f"- 이름: {name}\n"
        f"- 희망 아이디: {username}\n"
        f"- 연락처/이메일: {contact or '(미입력)'}\n"
        f"- 신청 일시(KST): {requested_at}\n\n"
        f"관리자 승인 페이지에서 승인 또는 거절해 주세요:\n{admin_url}\n"
    )

    # Priority 1: Resend HTTPS API (port 443, works on Render free tier)
    if RESEND_API_KEY:
        try:
            resp = httpx.post(
                "https://api.resend.com/emails",
                headers={
                    "Authorization": f"Bearer {RESEND_API_KEY}",
                    "Content-Type": "application/json",
                },
                json={
                    "from": RESEND_FROM,
                    "to": [ADMIN_NOTIFY_EMAIL],
                    "subject": subject,
                    "text": body,
                },
                timeout=10.0,
            )
            if 200 <= resp.status_code < 300:
                print(f"[INFO] Resend 이메일 발송 완료 ({resp.status_code}): {ADMIN_NOTIFY_EMAIL} <- {username}")
                return True
            print(f"[WARN] Resend 이메일 발송 실패 ({resp.status_code}): {resp.text}")
            return False
        except Exception as exc:
            print(f"[WARN] Resend 이메일 발송 예외 ({username}): {exc}")
            return False

    # Priority 2: SMTP fallback
    if SMTP_PASSWORD:
        msg = EmailMessage()
        msg["Subject"] = subject
        msg["From"] = SMTP_USER
        msg["To"] = ADMIN_NOTIFY_EMAIL
        msg.set_content(body)
        try:
            with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=15) as server:
                server.ehlo()
                server.starttls()
                server.login(SMTP_USER, SMTP_PASSWORD)
                server.send_message(msg)
            print(f"[INFO] SMTP 이메일 발송 완료: {ADMIN_NOTIFY_EMAIL} <- {username}")
            return True
        except Exception as exc:
            print(f"[WARN] SMTP 이메일 발송 실패 ({username}): {exc}")
            return False

    print(f"[INFO] RESEND_API_KEY/SMTP_PASSWORD 미설정 - 이메일 발송 생략: {name} ({username})")
    return False


@app.get("/", response_class=HTMLResponse)
async def serve_frontend():
    html_path = BASE_DIR / "index.html"
    return HTMLResponse(content=html_path.read_text(encoding="utf-8"))


@app.get("/admin-qg", response_class=HTMLResponse)
async def serve_admin_frontend():
    html_path = BASE_DIR / "index.html"
    return HTMLResponse(content=html_path.read_text(encoding="utf-8"))


@app.get("/logo.png")
async def serve_logo():
    if LOGO_FILE.exists():
        return FileResponse(LOGO_FILE)
    for png in BASE_DIR.glob("*.png"):
        return FileResponse(png)
    return Response(status_code=404)


@app.get("/manifest.json")
async def serve_manifest():
    manifest_file = BASE_DIR / "manifest.json"
    if manifest_file.exists():
        return FileResponse(manifest_file, media_type="application/manifest+json", headers={"Cache-Control": "no-cache"})
    return Response(status_code=404)


@app.get("/sw.js")
async def serve_sw():
    sw_file = BASE_DIR / "sw.js"
    if sw_file.exists():
        return FileResponse(
            sw_file,
            media_type="application/javascript",
            headers={
                "Service-Worker-Allowed": "/",
                "Cache-Control": "no-cache, no-store, must-revalidate",
            },
        )
    return Response(status_code=404)


@app.get("/icon-192.png")
async def serve_icon_192():
    f = BASE_DIR / "icon-192.png"
    return FileResponse(f, media_type="image/png") if f.exists() else Response(status_code=404)


@app.get("/icon-512.png")
async def serve_icon_512():
    f = BASE_DIR / "icon-512.png"
    return FileResponse(f, media_type="image/png") if f.exists() else Response(status_code=404)


@app.get("/apple-touch-icon.png")
async def serve_apple_touch_icon():
    f = BASE_DIR / "apple-touch-icon.png"
    return FileResponse(f, media_type="image/png") if f.exists() else Response(status_code=404)


@app.post("/api/auth/register")
async def user_register(req: RegisterRequest, background_tasks: BackgroundTasks):
    username = req.username.strip()
    password = req.password.strip()
    name = req.name.strip()
    contact = (req.contact or "").strip()

    if not username or not password or not name:
        raise HTTPException(status_code=400, detail="이름, 희망 아이디, 희망 비밀번호를 모두 입력해 주세요.")

    users = load_json(USERS_FILE, {})
    if username in users:
        raise HTTPException(status_code=400, detail="이미 사용 중이거나 신청된 아이디입니다.")

    now_dt = now_kst()
    requested_at = now_dt.strftime("%Y-%m-%d %H:%M:%S")
    default_expires = (now_dt + timedelta(days=365)).strftime("%Y-%m-%d")

    users[username] = {
        "username": username,
        "password": password,
        "name": name,
        "contact": contact,
        "is_active": False,
        "status": "pending",
        "device_id": None,
        "expires_at": default_expires,
        "requested_at": requested_at,
        "created_at": requested_at,
        "last_login_at": "",
    }
    save_json(USERS_FILE, users)

    email_notified = bool(RESEND_API_KEY or SMTP_PASSWORD)
    if email_notified:
        background_tasks.add_task(send_signup_notification_email, name, username, contact, requested_at)
    else:
        print(f"[INFO] 신규 회원가입 대기 등록됨 (RESEND_API_KEY/SMTP 미설정): {name} ({username}), 연락처: {contact or '-'}")

    return {
        "ok": True,
        "status": "pending",
        "email_notified": email_notified,
        "message": "회원가입 신청이 완료되었습니다. 관리자 승인 후 로그인할 수 있습니다.",
    }


@app.post("/api/auth/login")
async def user_login(req: LoginRequest):
    users = load_json(USERS_FILE, {})
    user = users.get(req.username)

    if not user:
        raise HTTPException(status_code=401, detail="존재하지 않는 아이디입니다.")
    if user["password"] != req.password:
        raise HTTPException(status_code=401, detail="비밀번호가 올바르지 않습니다.")
    if user.get("status") == "pending" or not user.get("is_active"):
        raise HTTPException(status_code=403, detail="관리자 승인 대기 중입니다. 승인 완료 후 로그인할 수 있습니다.")

    today_str = now_kst().strftime("%Y-%m-%d")
    if user["expires_at"] < today_str:
        raise HTTPException(status_code=403, detail="계정 이용 기간이 만료되었습니다.")

    user["device_id"] = req.device_id
    user["last_login_at"] = now_kst().strftime("%Y-%m-%d %H:%M:%S")
    users[req.username] = user
    save_json(USERS_FILE, users)

    token = create_stateless_token(req.username, user["name"], is_admin=False)
    return {"token": token, "username": req.username, "name": user["name"], "is_admin": False}


@app.post("/api/auth/admin")
async def admin_login(req: AdminLoginRequest):
    if req.pin != ADMIN_MASTER_PIN:
        raise HTTPException(status_code=401, detail="관리자 비밀번호가 일치하지 않습니다.")

    token = create_stateless_token("admin", "마스터 관리자", is_admin=True)
    return {"token": token, "username": "admin", "name": "마스터 관리자", "is_admin": True}


@app.get("/api/auth/verify")
async def verify_session(session=Depends(get_current_user)):
    return {"ok": True, "username": session.get("username", ""), "name": session["name"], "is_admin": session["is_admin"]}


# ------------------------------------------
# 관리자 API
# ------------------------------------------
@app.get("/api/admin/notification-status")
async def notification_status(session=Depends(require_admin)):
    resend_ok = bool(RESEND_API_KEY)
    smtp_ok = bool(SMTP_PASSWORD)
    active = "resend" if resend_ok else ("smtp" if smtp_ok else "none")
    sb_ok = is_supabase_configured()
    return {
        "resend_configured": resend_ok,
        "smtp_configured": smtp_ok,
        "active_method": active,
        "notify_email": ADMIN_NOTIFY_EMAIL,
        "resend_from": RESEND_FROM,
        "smtp_host": SMTP_HOST,
        "smtp_port": SMTP_PORT,
        "smtp_user": SMTP_USER,
        "app_public_url": APP_PUBLIC_URL,
        "supabase_configured": sb_ok,
        "db_mode": "supabase" if sb_ok else "local",
    }


@app.get("/api/admin/users")
async def list_users(session=Depends(require_admin)):
    users = load_json(USERS_FILE, {})
    items = [{"username": k, **v} for k, v in users.items()]
    items.sort(key=lambda u: (0 if u.get("status") == "pending" else 1, u.get("requested_at", u.get("created_at", ""))))
    return items


@app.post("/api/admin/users/add")
async def add_user(req: UserCreateRequest, session=Depends(require_admin)):
    users = load_json(USERS_FILE, {})
    if req.username in users:
        raise HTTPException(status_code=400, detail="이미 존재하는 아이디입니다.")

    users[req.username] = {
        "username": req.username,
        "password": req.password,
        "name": req.name,
        "is_active": True,
        "device_id": None,
        "expires_at": req.expires_at,
        "created_at": now_kst().strftime("%Y-%m-%d %H:%M:%S"),
        "last_login_at": "",
    }
    save_json(USERS_FILE, users)
    return {"ok": True}


@app.post("/api/admin/users/update")
async def update_user(req: UserUpdateRequest, session=Depends(require_admin)):
    users = load_json(USERS_FILE, {})
    if req.username not in users:
        raise HTTPException(status_code=404, detail="해당 사용자를 찾을 수 없습니다.")

    user = users[req.username]
    user["name"] = req.name
    user["expires_at"] = req.expires_at
    user["is_active"] = req.is_active
    if req.status is not None:
        user["status"] = req.status
    elif req.is_active:
        user["status"] = "approved"
    else:
        user["status"] = "suspended"
    if req.password:
        user["password"] = req.password

    users[req.username] = user
    save_json(USERS_FILE, users)
    return {"ok": True}


@app.post("/api/admin/users/reset_device/{username}")
async def reset_device(username: str, session=Depends(require_admin)):
    users = load_json(USERS_FILE, {})
    if username not in users:
        raise HTTPException(status_code=404, detail="해당 사용자를 찾을 수 없습니다.")

    users[username]["device_id"] = None
    save_json(USERS_FILE, users)
    return {"ok": True}


@app.delete("/api/admin/users/{username}")
async def delete_user(username: str, session=Depends(require_admin)):
    users = load_json(USERS_FILE, {})
    if username in users:
        del users[username]
        save_json(USERS_FILE, users)
    return {"ok": True}


# ------------------------------------------
# 사용자 지정 지수 실시간 시세 (무상태 · 서버 미저장)
# ------------------------------------------
@app.post("/api/indices/quotes")
async def get_custom_indices_quotes(req: CustomIndicesQuotesRequest, session=Depends(get_current_user)):
    items = req.items[:30]
    if not items:
        return {"global": [], "domestic": []}

    async with httpx.AsyncClient() as client:
        tasks = [fetch_custom_index_quote(client, it.model_dump()) for it in items]
        quotes = await asyncio.gather(*tasks)

    global_list = []
    domestic_list = []
    for meta, quote in zip(items, quotes):
        if meta.group == "domestic":
            domestic_list.append(quote)
        else:
            global_list.append(quote)
    return {"global": global_list, "domestic": domestic_list}


def _current_user_key(session: dict) -> str:
    return session.get("username") or ("admin" if session.get("is_admin") else "default")


def _load_user_list(path: Path, username: str) -> list:
    store = load_json(path, {})
    if isinstance(store, list):
        return store
    if isinstance(store, dict):
        val = store.get(username, [])
        return val if isinstance(val, list) else []
    return []


def _save_user_list(path: Path, username: str, items: list):
    store = load_json_strict(path, {})
    if not isinstance(store, dict):
        store = {}
    store[username] = items
    save_json(path, store)


def _storage_mode() -> str:
    return "supabase" if is_supabase_configured() else "local"


@app.get("/api/indices/custom")
async def list_custom_indices(session=Depends(get_current_user)):
    ukey = _current_user_key(session)
    return {"items": _load_user_list(CUSTOM_INDICES_FILE, ukey), "storage": _storage_mode()}


@app.post("/api/indices/add")
async def add_custom_index(item: CustomIndexItem, session=Depends(get_current_user)):
    ukey = _current_user_key(session)
    items = _load_user_list(CUSTOM_INDICES_FILE, ukey)
    data = item.model_dump()
    updated = False
    for i, existing in enumerate(items):
        if existing.get("symbol") == data["symbol"] and existing.get("group") == data["group"]:
            items[i] = data
            updated = True
            break
    if not updated:
        items.append(data)
    _save_user_list(CUSTOM_INDICES_FILE, ukey, items)
    CACHE["indices"]["ts"] = 0
    return {"ok": True, "items": items, "storage": _storage_mode()}


@app.delete("/api/indices/{symbol}")
async def delete_custom_index(symbol: str, session=Depends(get_current_user)):
    ukey = _current_user_key(session)
    decoded = urllib.parse.unquote(symbol)
    items = [x for x in _load_user_list(CUSTOM_INDICES_FILE, ukey) if x.get("symbol") != decoded]
    _save_user_list(CUSTOM_INDICES_FILE, ukey, items)
    CACHE["indices"]["ts"] = 0
    return {"ok": True, "items": items, "storage": _storage_mode()}


@app.get("/api/watchlist")
async def get_user_watchlist(session=Depends(get_current_user)):
    ukey = _current_user_key(session)
    return {"items": _load_user_list(WATCHLISTS_FILE, ukey), "storage": _storage_mode()}


@app.post("/api/watchlist")
async def add_or_update_watchlist(item: WatchlistItem, session=Depends(get_current_user)):
    ukey = _current_user_key(session)
    raw_store = load_json_strict(WATCHLISTS_FILE, {})
    items = raw_store.get(ukey, []) if isinstance(raw_store, dict) else (raw_store if isinstance(raw_store, list) else [])
    data = item.model_dump()
    updated = False
    for i, existing in enumerate(items):
        if existing.get("category") == data["category"] and existing.get("symbol") == data["symbol"]:
            items[i] = data
            updated = True
            break
    if not updated:
        items.append(data)
    _save_user_list(WATCHLISTS_FILE, ukey, items)
    return {"ok": True, "items": items, "storage": _storage_mode()}


@app.delete("/api/watchlist/{category}/{symbol}")
async def delete_watchlist_item(category: str, symbol: str, session=Depends(get_current_user)):
    ukey = _current_user_key(session)
    cat_dec = urllib.parse.unquote(category)
    sym_dec = urllib.parse.unquote(symbol)
    raw_store = load_json_strict(WATCHLISTS_FILE, {})
    existing = raw_store.get(ukey, []) if isinstance(raw_store, dict) else (raw_store if isinstance(raw_store, list) else [])
    items = [
        x for x in existing
        if not (x.get("category") == cat_dec and x.get("symbol") == sym_dec)
    ]
    _save_user_list(WATCHLISTS_FILE, ukey, items)
    return {"ok": True, "items": items, "storage": _storage_mode()}


@app.get("/api/holdings")
async def get_holdings(session=Depends(get_current_user)):
    ukey = _current_user_key(session)
    raw_items = _load_user_list(HOLDINGS_FILE, ukey)
    if not raw_items:
        return {
            "items": [],
            "summary": {"total_buy": 0, "total_eval": 0, "total_pnl": 0, "total_rate": 0.0},
            "storage": _storage_mode(),
        }

    codes = [h.get("code", "") for h in raw_items if h.get("code")]
    price_map = {}
    if codes:
        async with httpx.AsyncClient() as client:
            tasks = [
                fetch_json_safe(client, f"https://m.stock.naver.com/api/stock/{c}/basic")
                for c in codes
            ]
            basics = await asyncio.gather(*tasks)
        for c, b in zip(codes, basics):
            if b and isinstance(b, dict):
                try:
                    price_map[c] = int(str(b.get("closePrice", "0")).replace(",", ""))
                except ValueError:
                    pass

    items = []
    total_buy = 0
    total_eval = 0
    for h in raw_items:
        code = h.get("code", "")
        name = h.get("name", code)
        buy_price = float(h.get("buy_price", 0))
        qty = int(h.get("quantity", 0))
        current_price = price_map.get(code, int(round(buy_price)))
        buy_amount = int(round(buy_price * qty))
        eval_amount = int(round(current_price * qty))
        pnl = eval_amount - buy_amount
        pnl_rate = round((pnl / buy_amount) * 100, 2) if buy_amount > 0 else 0.0
        total_buy += buy_amount
        total_eval += eval_amount
        items.append({
            "code": code,
            "name": name,
            "buy_price": buy_price,
            "quantity": qty,
            "current_price": current_price,
            "eval_amount": eval_amount,
            "pnl": pnl,
            "pnl_rate": pnl_rate,
        })

    total_pnl = total_eval - total_buy
    total_rate = round((total_pnl / total_buy) * 100, 2) if total_buy > 0 else 0.0
    return {
        "items": items,
        "summary": {
            "total_buy": total_buy,
            "total_eval": total_eval,
            "total_pnl": total_pnl,
            "total_rate": total_rate,
        },
        "storage": _storage_mode(),
    }


@app.post("/api/holdings")
async def add_or_update_holding(item: HoldingItem, session=Depends(get_current_user)):
    ukey = _current_user_key(session)
    raw_store = load_json_strict(HOLDINGS_FILE, {})
    items = raw_store.get(ukey, []) if isinstance(raw_store, dict) else (raw_store if isinstance(raw_store, list) else [])
    data = item.model_dump()
    updated = False
    for i, existing in enumerate(items):
        if existing.get("code") == data["code"]:
            items[i] = data
            updated = True
            break
    if not updated:
        items.append(data)
    _save_user_list(HOLDINGS_FILE, ukey, items)
    return {"ok": True, "storage": _storage_mode()}


@app.delete("/api/holdings/{code}")
async def delete_holding(code: str, session=Depends(get_current_user)):
    ukey = _current_user_key(session)
    decoded = urllib.parse.unquote(code)
    raw_store = load_json_strict(HOLDINGS_FILE, {})
    existing = raw_store.get(ukey, []) if isinstance(raw_store, dict) else (raw_store if isinstance(raw_store, list) else [])
    items = [x for x in existing if x.get("code") != decoded]
    _save_user_list(HOLDINGS_FILE, ukey, items)
    return {"ok": True, "storage": _storage_mode()}

# ------------------------------------------
# 대시보드 및 차트 API
# ------------------------------------------
@app.get("/api/dashboard")
async def get_dashboard_data(session=Depends(get_current_user)):
    rankings, indices = await asyncio.gather(
        get_all_domestic_rankings(),
        get_global_and_domestic_indices(),
    )
    history = load_json(HISTORY_FILE, {})
    if not isinstance(history, dict):
        history = {}
    dates = sorted(
        k for k, v in history.items()
        if isinstance(k, str) and len(k) == 10 and k[4] == "-" and k[7] == "-" and isinstance(v, dict)
    )
    now_dt = now_kst()
    today_str = now_dt.strftime("%Y-%m-%d")

    prev_dates = [d for d in dates if d < today_str]
    if prev_dates:
        y_date = prev_dates[-1]
        yesterday_data = history[y_date]
    else:
        y_date = "저장된 전일 마감 없음"
        yesterday_data = {
            "updated_at": "",
            "kospi": {"volume": [], "rise": [], "fall": []},
            "kosdaq": {"volume": [], "rise": [], "fall": []},
        }

    return {
        "session": get_market_session_status(),
        "today": rankings,
        "yesterday_date": y_date,
        "yesterday": yesterday_data,
        "indices": indices,
    }


_SEARCH_CACHE: dict[str, tuple[float, list]] = {}
SEARCH_CACHE_TTL = 180.0

LOCAL_MAJOR_STOCKS = [
    {"code": "005930", "name": "삼성전자", "market": "KOSPI"},
    {"code": "005935", "name": "삼성전자우", "market": "KOSPI"},
    {"code": "000660", "name": "SK하이닉스", "market": "KOSPI"},
    {"code": "068270", "name": "셀트리온", "market": "KOSPI"},
    {"code": "068760", "name": "셀트리온제약", "market": "KOSDAQ"},
    {"code": "005380", "name": "현대차", "market": "KOSPI"},
    {"code": "000270", "name": "기아", "market": "KOSPI"},
    {"code": "373220", "name": "LG에너지솔루션", "market": "KOSPI"},
    {"code": "035420", "name": "NAVER", "market": "KOSPI"},
    {"code": "035720", "name": "카카오", "market": "KOSPI"},
    {"code": "323410", "name": "카카오뱅크", "market": "KOSPI"},
    {"code": "005490", "name": "POSCO홀딩스", "market": "KOSPI"},
    {"code": "003670", "name": "포스코퓨처엠", "market": "KOSPI"},
    {"code": "105560", "name": "KB금융", "market": "KOSPI"},
    {"code": "055550", "name": "신한지주", "market": "KOSPI"},
    {"code": "086790", "name": "하나금융지주", "market": "KOSPI"},
    {"code": "316140", "name": "우리금융지주", "market": "KOSPI"},
    {"code": "207940", "name": "삼성바이오로직스", "market": "KOSPI"},
    {"code": "086520", "name": "에코프로", "market": "KOSDAQ"},
    {"code": "247540", "name": "에코프로비엠", "market": "KOSDAQ"},
    {"code": "034020", "name": "두산에너빌리티", "market": "KOSPI"},
    {"code": "012450", "name": "한화에어로스페이스", "market": "KOSPI"},
    {"code": "329180", "name": "HD현대중공업", "market": "KOSPI"},
    {"code": "267260", "name": "HD현대일렉트릭", "market": "KOSPI"},
    {"code": "196170", "name": "알테오젠", "market": "KOSDAQ"},
    {"code": "012330", "name": "현대모비스", "market": "KOSPI"},
    {"code": "051910", "name": "LG화학", "market": "KOSPI"},
    {"code": "006400", "name": "삼성SDI", "market": "KOSPI"},
    {"code": "028260", "name": "삼성물산", "market": "KOSPI"},
    {"code": "009150", "name": "삼성전기", "market": "KOSPI"},
    {"code": "066570", "name": "LG전자", "market": "KOSPI"},
    {"code": "017670", "name": "SK텔레콤", "market": "KOSPI"},
    {"code": "030200", "name": "KT", "market": "KOSPI"},
    {"code": "352820", "name": "하이브", "market": "KOSPI"},
    {"code": "259960", "name": "크래프톤", "market": "KOSPI"},
    {"code": "042700", "name": "한미반도체", "market": "KOSPI"},
    {"code": "141080", "name": "리가켐바이오", "market": "KOSDAQ"},
    {"code": "028300", "name": "HLB", "market": "KOSDAQ"},
    {"code": "003230", "name": "삼양식품", "market": "KOSPI"},
    {"code": "010130", "name": "고려아연", "market": "KOSPI"},
    {"code": "015760", "name": "한국전력", "market": "KOSPI"},
    {"code": "034730", "name": "SK", "market": "KOSPI"},
    {"code": "402340", "name": "SK스퀘어", "market": "KOSPI"},
]


def _search_local_stocks(q: str, limit: int = 12) -> list:
    ql = q.lower()
    seen = set()
    pool = []
    # 1) Static major stocks
    for item in LOCAL_MAJOR_STOCKS:
        if item["code"] not in seen:
            seen.add(item["code"])
            pool.append(item)
    # 2) Live TOP 20 rankings cache
    rdata = CACHE.get("rankings", {}).get("data") or {}
    for mkt in ("kospi", "kosdaq"):
        mlabel = "KOSPI" if mkt == "kospi" else "KOSDAQ"
        sec = rdata.get(mkt) or {}
        for tp in ("gainers", "volume", "value"):
            for it in (sec.get(tp) or []):
                code = str(it.get("code", ""))
                if len(code) == 6 and code.isdigit() and code not in seen:
                    seen.add(code)
                    pool.append({"code": code, "name": it.get("name", ""), "market": mlabel})

    prefix_hits = []
    sub_hits = []
    for item in pool:
        name_l = item["name"].lower()
        code_l = item["code"].lower()
        if name_l.startswith(ql) or code_l.startswith(ql):
            prefix_hits.append(item)
        elif ql in name_l or ql in code_l:
            sub_hits.append(item)
    return (prefix_hits + sub_hits)[:limit]


@app.get("/api/search")
async def search_stock(q: str, session=Depends(get_current_user)):
    query = q.strip()
    if not query:
        return {"items": []}

    cache_key = query.lower()
    now_ts = time.time()
    cached = _SEARCH_CACHE.get(cache_key)
    if cached and (now_ts - cached[0]) < SEARCH_CACHE_TTL:
        return {"items": cached[1], "cached": True}

    local_hits = _search_local_stocks(query, limit=12)
    remote_hits = []
    url = f"https://ac.stock.naver.com/ac?q={urllib.parse.quote(query)}&target=stock"
    try:
        async with httpx.AsyncClient() as client:
            resp = await client.get(url, headers=HEADERS, timeout=2.5)
            if resp.status_code == 200:
                data = resp.json()
                if data and "items" in data:
                    for item in data["items"][:12]:
                        code = str(item.get("code", ""))
                        if len(code) == 6 and code.isdigit():
                            remote_hits.append({
                                "code": code,
                                "name": item.get("name", ""),
                                "market": item.get("typeName", ""),
                            })
    except Exception:
        pass

    merged = []
    seen = set()
    for it in (local_hits + remote_hits):
        if it["code"] not in seen:
            seen.add(it["code"])
            merged.append(it)
    results = merged[:15]
    if results:
        _SEARCH_CACHE[cache_key] = (now_ts, results)
    return {"items": results, "cached": False}


@app.post("/api/quotes")
async def get_batch_quotes(req: QuotesRequest, session=Depends(get_current_user)):
    if not req.codes:
        return {"quotes": {}}
    unique_codes = list(set(req.codes))[:30]
    async with httpx.AsyncClient() as client:
        tasks = [
            fetch_json_safe(client, f"https://m.stock.naver.com/api/stock/{code}/basic")
            for code in unique_codes
        ]
        basics = await asyncio.gather(*tasks)

    quotes = {}
    for code, basic in zip(unique_codes, basics):
        if basic and isinstance(basic, dict):
            try:
                price = int(str(basic.get("closePrice", "0")).replace(",", ""))
                rate = float(str(basic.get("fluctuationsRatio", "0")).replace(",", ""))
                change = str(basic.get("compareToPreviousClosePrice", "0"))
                quotes[code] = {"price": price, "rate": rate, "change": change}
            except ValueError:
                pass
    return {"quotes": quotes}


KR_INDEX_YAHOO_MAP = {
    "KOSPI": "^KS11",
    "KOSDAQ": "^KQ11",
    "KPI200": "^KS200",
}

TIMEFRAME_MINUTES = {
    "1m": 1,
    "5m": 5,
    "15m": 15,
    "30m": 30,
    "60m": 60,
}


def aggregate_candles(parsed: list, minutes: int) -> list:
    if minutes <= 1 or not parsed:
        return parsed
    step = minutes * 60
    buckets = {}
    for p in parsed:
        b_key = (p["time"] // step) * step
        if b_key not in buckets:
            buckets[b_key] = {**p, "time": b_key}
        else:
            buckets[b_key]["high"] = max(buckets[b_key]["high"], p["high"])
            buckets[b_key]["low"] = min(buckets[b_key]["low"], p["low"])
            buckets[b_key]["close"] = p["close"]
            buckets[b_key]["volume"] += p["volume"]
    return [buckets[k] for k in sorted(buckets.keys())]


async def fetch_yahoo_candles(client: httpx.AsyncClient, yahoo_sym: str, timeframe: str, count: int = 180) -> list:
    if timeframe == "1m":
        interval, yf_range = "1m", "7d"
    elif timeframe == "5m":
        interval, yf_range = "5m", "60d"
    elif timeframe == "15m":
        interval, yf_range = "15m", "60d"
    elif timeframe == "30m":
        interval, yf_range = "30m", "60d"
    elif timeframe == "60m":
        interval, yf_range = "60m", "730d"
    else:
        interval, yf_range = "1d", ("20y" if count == 0 else "10y")

    encoded = urllib.parse.quote(yahoo_sym, safe="")
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{encoded}?interval={interval}&range={yf_range}"
    data = await fetch_json_safe(client, url, headers=YAHOO_HEADERS)
    if not data or not isinstance(data, dict):
        return []

    results = data.get("chart", {}).get("result") or []
    if not results:
        return []

    res = results[0]
    timestamps = res.get("timestamp") or []
    quote = (res.get("indicators", {}).get("quote") or [{}])[0]
    opens = quote.get("open") or []
    highs = quote.get("high") or []
    lows = quote.get("low") or []
    closes = quote.get("close") or []
    vols = quote.get("volume") or []

    candles = []
    for i, ts in enumerate(timestamps):
        if i >= len(opens) or i >= len(highs) or i >= len(lows) or i >= len(closes):
            continue
        o, h, l, c = opens[i], highs[i], lows[i], closes[i]
        if o is None or h is None or l is None or c is None:
            continue
        v = vols[i] if i < len(vols) and vols[i] is not None else 0
        candles.append({
            "time": int(ts) + 9 * 3600,
            "open": float(o),
            "high": float(h),
            "low": float(l),
            "close": float(c),
            "volume": float(v),
        })
    return candles[-count:] if count > 0 else candles


async def fetch_upbit_candles(client: httpx.AsyncClient, market: str, timeframe: str, count: int = 180) -> list:
    ep_map = {
        "1m": "minutes/1",
        "5m": "minutes/5",
        "15m": "minutes/15",
        "30m": "minutes/30",
        "60m": "minutes/60",
        "day": "days",
    }
    ep = ep_map.get(timeframe, "minutes/15")
    target = 1000 if count == 0 else min(max(count, 1), 1000)

    all_rows = []
    to_cursor = None
    remaining = target
    while remaining > 0 and len(all_rows) < target:
        batch = min(remaining, 200)
        url = f"https://api.upbit.com/v1/candles/{ep}?market={market}&count={batch}"
        if to_cursor:
            url += f"&to={urllib.parse.quote(to_cursor, safe='')}"
        data = await fetch_json_safe(client, url)
        if not isinstance(data, list) or not data:
            break
        all_rows.extend(data)
        if len(data) < batch:
            break
        to_cursor = data[-1].get("candle_date_time_utc")
        remaining = target - len(all_rows)
        if not to_cursor:
            break

    candles = []
    for row in reversed(all_rows[:target]):
        ts = int(row.get("timestamp", 0) // 1000) + 9 * 3600
        candles.append({
            "time": ts,
            "open": float(row["opening_price"]),
            "high": float(row["high_price"]),
            "low": float(row["low_price"]),
            "close": float(row["trade_price"]),
            "volume": float(row.get("candle_acc_trade_volume", 0)),
        })
    return candles


@app.get("/api/chart")
async def get_chart_data(
    category: str,
    symbol: str,
    timeframe: str = "15m",
    count: int = 180,
    session=Depends(get_current_user),
):
    if timeframe not in ("1m", "5m", "15m", "30m", "60m", "day"):
        timeframe = "15m"
    count = 0 if count <= 0 else min(count, 3000)
    slice_limit = count if count > 0 else 0

    candles = []
    async with httpx.AsyncClient() as client:
        if category == "stock":
            # 1) For 15m with small default count, try fast Naver Mobile JSON API first
            if timeframe == "15m" and (0 < count <= 180):
                nv_url = f"https://api.stock.naver.com/chart/domestic/item/{symbol}/minute15"
                data = await fetch_json_safe(client, nv_url, headers=MOBILE_HEADERS)
                if isinstance(data, list) and data:
                    for row in data[-count:]:
                        dt_raw = str(row.get("localDateTime") or row.get("localDate", ""))
                        if len(dt_raw) == 14:
                            fmt = "%Y%m%d%H%M%S"
                        elif len(dt_raw) == 12:
                            fmt = "%Y%m%d%H%M"
                        elif len(dt_raw) == 8:
                            fmt = "%Y%m%d"
                        else:
                            continue
                        try:
                            c_val = row.get("currentPrice") if row.get("currentPrice") is not None else row.get("closePrice")
                            if c_val is None:
                                continue
                            ts = int(datetime.strptime(dt_raw, fmt).replace(tzinfo=KST).timestamp()) + 9 * 3600
                            vol = float(row.get("accumulatedTradingVolume") or row.get("tradingVolume") or 0)
                            candles.append({
                                "time": ts,
                                "open": float(row.get("openPrice") or c_val),
                                "high": float(row.get("highPrice") or c_val),
                                "low": float(row.get("lowPrice") or c_val),
                                "close": float(c_val),
                                "volume": vol,
                            })
                        except Exception:
                            continue

            # 2) For larger minute ranges (5m/15m/30m/60m) or day, try Naver fchart XML
            if not candles:
                is_minute = timeframe in TIMEFRAME_MINUTES
                tf = "minute" if is_minute else "day"
                if is_minute:
                    mins = TIMEFRAME_MINUTES[timeframe]
                    req_count = 3000 if count == 0 else min(max(count * mins, 300), 3000)
                else:
                    req_count = 2000 if count == 0 else min(max(count, 180), 2000)

                url = f"https://fchart.stock.naver.com/sise.nhn?symbol={symbol}&timeframe={tf}&count={req_count}&requestType=0"
                try:
                    resp = await client.get(url, headers=HEADERS, timeout=10.0)
                    soup = BeautifulSoup(resp.content.decode("euc-kr", errors="replace"), "html.parser")
                    parsed = []
                    for it in soup.find_all("item"):
                        parts = it.get("data", "").split("|")
                        if len(parts) < 5 or parts[1] == "null" or parts[4] == "null":
                            continue
                        dt_str, o, h, l, c = parts[:5]
                        v = float(parts[5]) if len(parts) > 5 and parts[5] not in ("", "null") else 0.0
                        if is_minute and len(dt_str) == 14:
                            fmt = "%Y%m%d%H%M%S"
                        elif is_minute and len(dt_str) == 12:
                            fmt = "%Y%m%d%H%M"
                        elif len(dt_str) == 8:
                            fmt = "%Y%m%d"
                        else:
                            continue
                        ts = int(datetime.strptime(dt_str, fmt).replace(tzinfo=KST).timestamp()) + 9 * 3600
                        parsed.append({
                            "time": ts, "open": float(o), "high": float(h), "low": float(l), "close": float(c), "volume": v,
                        })
                    if is_minute:
                        agg = aggregate_candles(parsed, TIMEFRAME_MINUTES[timeframe])
                        candles = agg[-slice_limit:] if slice_limit > 0 else agg
                    else:
                        candles = parsed[-slice_limit:] if slice_limit > 0 else parsed
                except Exception:
                    candles = []

            # 3) Yahoo Finance v8 fallback (.KS for KOSPI/ETF, .KQ for KOSDAQ)
            if not candles:
                for suffix in (".KS", ".KQ"):
                    candles = await fetch_yahoo_candles(client, f"{symbol}{suffix}", timeframe, count=count)
                    if candles:
                        break

        elif category == "crypto":
            candles = await fetch_upbit_candles(client, symbol, timeframe, count=count)

        elif category == "kr_index":
            # Use Yahoo Finance v8 for all 6 timeframes on major KR indices, with Naver API backup
            yahoo_sym = KR_INDEX_YAHOO_MAP.get(symbol)
            if yahoo_sym:
                candles = await fetch_yahoo_candles(client, yahoo_sym, timeframe, count=count)

            if not candles:
                nv_tf = "minute1" if timeframe == "1m" else ("minute15" if timeframe == "15m" else "day")
                if timeframe in ("1m", "15m", "day"):
                    url = f"https://api.stock.naver.com/chart/domestic/index/{symbol}/{nv_tf}"
                    data = await fetch_json_safe(client, url, headers=MOBILE_HEADERS)
                    if isinstance(data, list):
                        src_rows = data[-slice_limit:] if slice_limit > 0 else data
                        for row in src_rows:
                            dt_raw = str(row.get("localDateTime") or row.get("localDate", ""))
                            fmt = "%Y%m%d%H%M%S" if len(dt_raw) == 14 else "%Y%m%d"
                            try:
                                ts = int(datetime.strptime(dt_raw, fmt).replace(tzinfo=KST).timestamp()) + 9 * 3600
                                vol = float(row.get("accumulatedTradingVolume") or row.get("tradingVolume") or 0)
                                candles.append({
                                    "time": ts,
                                    "open": float(row["openPrice"]),
                                    "high": float(row["highPrice"]),
                                    "low": float(row["lowPrice"]),
                                    "close": float(row["closePrice"]),
                                    "volume": vol,
                                })
                            except Exception:
                                continue

        else:
            yahoo_sym = YAHOO_SYMBOL_MAP.get(symbol, symbol)
            candles = await fetch_yahoo_candles(client, yahoo_sym, timeframe, count=count)

    unique_map = {c["time"]: c for c in candles}
    ordered = [unique_map[k] for k in sorted(unique_map.keys())]
    if slice_limit > 0:
        ordered = ordered[-slice_limit:]
    return {"candles": ordered, "timeframe": timeframe, "count": len(ordered)}

# ------------------------------------------
# 4. 한·미 주요 경제지표 일정 API
# ------------------------------------------
US_TITLE_KO_MAP = {
    "CPI": "미국 소비자물가지수 (CPI)",
    "Core CPI": "미국 근원 소비자물가지수 (Core CPI)",
    "PPI": "미국 생산자물가지수 (PPI)",
    "Core PPI": "미국 근원 생산자물가지수 (Core PPI)",
    "Core PCE": "미국 근원 개인소비지출 (Core PCE)",
    "PCE": "미국 개인소비지출 (PCE)",
    "Non-Farm Employment Change": "미국 비농업부문 고용지수 (NFP)",
    "Unemployment Rate": "미국 실업률",
    "Unemployment Claims": "미국 신규 실업수당 청구건수",
    "Federal Funds Rate": "미국 FOMC 기준금리 결정",
    "FOMC Statement": "미국 FOMC 성명서 발표",
    "FOMC Press Conference": "파월 연준 의장 기자회견",
    "GDP": "미국 GDP 성장률",
    "Retail Sales": "미국 소매판매",
    "Core Retail Sales": "미국 근원 소매판매",
    "ISM Manufacturing PMI": "미국 ISM 제조업 PMI",
    "ISM Services PMI": "미국 ISM 서비스업 PMI",
}


def localize_us_title(title: str) -> str:
    for key, ko in US_TITLE_KO_MAP.items():
        if key.lower() in title.lower():
            return f"{ko} ({title})"
    return title


def build_base_kr_us_schedule(ref_dt: datetime) -> list:
    """한국 및 미국 핵심 거시경제 지표 기본/보조 일정 (KST 기준)."""
    def next_day_of_month(day: int, hour: int, minute: int) -> datetime:
        cand = ref_dt.replace(day=min(day, 28), hour=hour, minute=minute, second=0, microsecond=0)
        if cand < ref_dt - timedelta(days=3):
            next_month = (ref_dt.replace(day=1) + timedelta(days=32)).replace(day=min(day, 28), hour=hour, minute=minute, second=0, microsecond=0)
            return next_month
        return cand

    entries = [
        {
            "country": "KR",
            "dt": next_day_of_month(1, 9, 0),
            "title": "한국 수출입동향 (산업통상자원부)",
            "importance": "high",
            "previous": "-",
            "forecast": "-",
            "actual": "-",
            "is_live": False,
        },
        {
            "country": "KR",
            "dt": next_day_of_month(2, 8, 0),
            "title": "한국 소비자물가지수 (CPI)",
            "importance": "high",
            "previous": "-",
            "forecast": "-",
            "actual": "-",
            "is_live": False,
        },
        {
            "country": "KR",
            "dt": next_day_of_month(15, 10, 0),
            "title": "한국은행 금융통화위원회 기준금리 결정",
            "importance": "high",
            "previous": "-",
            "forecast": "-",
            "actual": "-",
            "is_live": False,
        },
        {
            "country": "KR",
            "dt": next_day_of_month(23, 8, 0),
            "title": "한국 GDP 성장률 속보치 (한국은행)",
            "importance": "high",
            "previous": "-",
            "forecast": "-",
            "actual": "-",
            "is_live": False,
        },
        {
            "country": "KR",
            "dt": next_day_of_month(28, 8, 0),
            "title": "한국 산업생산·소매판매 동향 (통계청)",
            "importance": "medium",
            "previous": "-",
            "forecast": "-",
            "actual": "-",
            "is_live": False,
        },
    ]

    fallback_us = [
        {
            "country": "US",
            "dt": next_day_of_month(18, 4, 0),
            "title": "미국 FOMC 기준금리 결정 및 점도표",
            "importance": "high",
            "previous": "-",
            "forecast": "-",
            "actual": "-",
            "is_live": False,
        },
        {
            "country": "US",
            "dt": next_day_of_month(12, 22, 30),
            "title": "미국 소비자물가지수 (CPI)",
            "importance": "high",
            "previous": "-",
            "forecast": "-",
            "actual": "-",
            "is_live": False,
        },
        {
            "country": "US",
            "dt": next_day_of_month(5, 22, 30),
            "title": "미국 비농업부문 고용지수 (NFP) · 실업률",
            "importance": "high",
            "previous": "-",
            "forecast": "-",
            "actual": "-",
            "is_live": False,
        },
        {
            "country": "US",
            "dt": next_day_of_month(20, 22, 30),
            "title": "미국 근원 개인소비지출 물가지수 (Core PCE)",
            "importance": "high",
            "previous": "-",
            "forecast": "-",
            "actual": "-",
            "is_live": False,
        },
        {
            "country": "US",
            "dt": next_day_of_month(26, 22, 30),
            "title": "미국 GDP 성장률",
            "importance": "high",
            "previous": "-",
            "forecast": "-",
            "actual": "-",
            "is_live": False,
        },
    ]

    return entries, fallback_us


@app.get("/api/economic-calendar")
async def get_economic_calendar(session=Depends(get_current_user)):
    now = time.time()
    if CACHE["econ"]["data"] and now - CACHE["econ"]["ts"] < 300:
        return CACHE["econ"]["data"]

    ref_dt = now_kst()
    kr_entries, fallback_us = build_base_kr_us_schedule(ref_dt)
    live_us_entries = []

    async with httpx.AsyncClient() as client:
        raw = await fetch_json_safe(
            client,
            "https://nfs.faireconomy.media/ff_calendar_thisweek.json",
            headers=YAHOO_HEADERS,
        )

    if isinstance(raw, list):
        impact_map = {"High": "high", "Medium": "medium", "Low": "low"}
        for ev in raw:
            if ev.get("country") != "USD":
                continue
            imp = impact_map.get(ev.get("impact", ""), "low")
            if imp == "low":
                continue
            date_str = ev.get("date", "")
            try:
                dt_kst = datetime.fromisoformat(date_str).astimezone(KST)
            except Exception:
                continue
            live_us_entries.append({
                "country": "US",
                "dt": dt_kst,
                "title": localize_us_title(ev.get("title", "")),
                "importance": imp,
                "previous": ev.get("previous") or "-",
                "forecast": ev.get("forecast") or "-",
                "actual": ev.get("actual") or "-",
                "is_live": True,
            })

    combined = kr_entries + (live_us_entries if live_us_entries else fallback_us)
    combined.sort(key=lambda x: x["dt"])

    items = [
        {
            "country": x["country"],
            "date_kst": x["dt"].strftime("%Y-%m-%d"),
            "time_kst": x["dt"].strftime("%H:%M"),
            "datetime_kst": x["dt"].strftime("%Y-%m-%d %H:%M"),
            "title": x["title"],
            "importance": x["importance"],
            "previous": x["previous"],
            "forecast": x["forecast"],
            "actual": x["actual"],
            "is_live": x["is_live"],
        }
        for x in combined
    ]

    payload = {
        "updated_at": ref_dt.strftime("%Y-%m-%d %H:%M KST"),
        "source": "live+schedule" if live_us_entries else "schedule",
        "items": items,
    }
    CACHE["econ"] = {"ts": now, "data": payload}
    return payload


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("app:app", host="0.0.0.0", port=port, reload=False)