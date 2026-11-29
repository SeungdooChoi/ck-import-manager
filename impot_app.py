import streamlit as st
import pandas as pd
import numpy as np
from sqlalchemy import text
from datetime import datetime, timedelta
import time
import pytz
import re
import io
import json
import uuid
import html as _html
import itertools
import streamlit.components.v1 as components

# ==========================================
# 0. 기본 설정 및 스타일
# ==========================================
st.set_page_config(page_title="수입진행관리 (CK Global)", layout="wide", page_icon="🚢")
KST = pytz.timezone('Asia/Seoul')

def get_kst_today():
    return datetime.now(KST).date()

def get_kst_now():
    return datetime.now(KST)

st.markdown("""
<style>
    .block-container { max-width: 98% !important; padding-top: 1rem; }
    
    /* 상태 배지 스타일 */
    .status-badge { padding: 4px 8px; border-radius: 6px; font-weight: bold; font-size: 0.85em; display: inline-block; }
    .status-pending { background-color: #fff3bf; color: #d05d00; border: 1px solid #ffec99; }
    .status-arrived { background-color: #d3f9d8; color: #2b8a3e; border: 1px solid #b2f2bb; }
    .status-canceled { background-color: #ffe3e3; color: #c92a2a; border: 1px solid #ffc9c9; }

    /* 폼 헤더 스타일 */
    .form-header {
        font-weight: 700;
        font-size: 1.0em;
        margin-top: 15px;
        margin-bottom: 8px;
        color: #343a40;
        border-left: 4px solid #339af0;
        padding-left: 8px;
    }
    
    /* 삼각무역 그룹 헤더 */
    .tri-header {
        background-color: #f1f3f5;
        padding: 8px;
        border-radius: 5px;
        font-weight: bold;
        text-align: center;
        margin-bottom: 10px;
        border: 1px solid #dee2e6;
    }
    .tri-header-lc { background-color: #fff9db; color: #f08c00; border-color: #ffec99; } /* L/C - Yellowish */
    .tri-header-pay { background-color: #ffe3e3; color: #e03131; border-color: #ffc9c9; } /* Payment - Reddish */
    
    /* 데이터프레임 스타일 */
    .stDataFrame { font-size: 13px; }
    
    /* 진행현황 표: 좁은 화면에서는 표 안에서만 가로 스크롤 */
    .progress-wrap { overflow-x: auto; -webkit-overflow-scrolling: touch; }

    /* 모바일 카드 (진행현황 / 장부 공용) */
    .m-card { border: 1px solid #dee2e6; border-radius: 10px; margin-bottom: 10px; overflow: hidden; background: #fff; }
    .m-card-head { display: flex; justify-content: space-between; align-items: baseline; gap: 8px;
                   padding: 8px 12px; background: #f1f3f5; font-size: 14px; }
    .m-card-head .sub { color: #868e96; font-size: 12px; white-space: nowrap; }
    .m-ship { display: grid; grid-template-columns: 74px 1fr auto; align-items: center; gap: 8px;
              padding: 7px 12px; border-top: 1px solid #f1f3f5; font-size: 13px; }
    .m-ship .d { font-weight: 700; }
    .m-ship .s { color: #495057; font-size: 12px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    .m-ship .q { font-weight: 700; text-align: right; }
    .m-ship.cell-pending { background: #fff9db; }
    .m-ship.cell-arrived { background: #e3fafc; }
    .m-dest { font-weight: 700; font-size: 14px; margin: 14px 0 6px; color: #343a40; }
    .m-kv { display: grid; grid-template-columns: 1fr 1fr; gap: 2px 12px; padding: 8px 12px; font-size: 13px; }
    .m-kv .k { color: #868e96; font-size: 11px; }

    @media (max-width: 640px) {
        .block-container { max-width: 100% !important; padding: 0.6rem 0.7rem 3rem !important; }
        h1 { font-size: 1.35rem !important; }
        h3 { font-size: 1.1rem !important; }
        .stDataFrame { font-size: 12px; }

        /* 터치 영역 확대 */
        .stButton button, .stFormSubmitButton button { min-height: 46px; }
        input, textarea, [data-baseweb="select"] { font-size: 16px !important; } /* iOS 입력 시 자동 확대 방지 */

        /* 입력 폼: 3열이 1열로 길어지지 않도록 2열씩 유지 */
        [data-testid="stForm"] [data-testid="stHorizontalBlock"] { flex-wrap: wrap !important; gap: 0.5rem !important; }
        [data-testid="stForm"] [data-testid="stColumn"] {
            min-width: calc(50% - 0.5rem) !important; flex: 1 1 calc(50% - 0.5rem) !important;
        }
        [data-testid="stTabs"] [role="tablist"] { overflow-x: auto; }
    }
</style>
""", unsafe_allow_html=True)

def is_mobile_device():
    """User-Agent로 모바일 여부 판단 (재고장 앱과 동일한 방식)"""
    try:
        ua = st.context.headers.get("User-Agent", "").lower()
        return any(m in ua for m in ['mobile', 'android', 'iphone', 'ipod'])
    except Exception:
        return False

IS_MOBILE = is_mobile_device()

# DB 연결 및 스키마 업데이트
try:
    conn = st.connection("supabase", type="sql")

    @st.cache_resource
    def run_db_migrations():
        # 앱 프로세스 시작 후 최초 1회만 실행 (st.cache_resource) — 매 rerun(탭 전환/버튼 클릭)마다
        # ALTER TABLE 100여 개를 매번 재실행하던 것이 초기 로딩/탭 전환이 느렸던 주된 원인이었음
        with conn.session as s:
            # 공통 컬럼 정의 (수입/수출)
            common_cols = [
                ("ck_code", "TEXT"), ("size", "TEXT"), ("unit_price", "NUMERIC"), ("supplier", "TEXT"),
                ("global_code", "TEXT"), ("doojin_code", "TEXT"), ("agency", "TEXT"), ("agency_contract", "TEXT"),
                ("origin", "TEXT"), ("packing", "TEXT"), ("open_qty", "NUMERIC"), ("doc_qty", "NUMERIC"),
                ("box_qty", "NUMERIC"), ("unit2", "TEXT"), ("open_amount", "NUMERIC"), ("doc_amount", "NUMERIC"),
                ("tt_check", "TEXT"), ("bank", "TEXT"), ("usance", "TEXT"), ("at_sight", "TEXT"),
                ("open_date", "DATE"), ("lc_no", "TEXT"), ("invoice_no", "TEXT"), ("bl_no", "TEXT"),
                ("lg_no", "TEXT"), ("insurance", "TEXT"), ("customs_broker_date", "DATE"), ("etd", "DATE"),
                ("arrival_date", "DATE"), ("warehouse", "TEXT"), ("actual_in_qty", "NUMERIC"), ("destination", "TEXT"),
                ("doc_acceptance", "DATE"), ("acceptance_rate", "NUMERIC"), ("maturity_date", "DATE"),
                ("ext_maturity_date", "DATE"), ("acceptance_fee", "NUMERIC"), ("discount_fee", "NUMERIC"),
                ("payment_date", "DATE"), ("payment_amount", "NUMERIC"), ("exchange_rate", "NUMERIC"),
                ("balance", "NUMERIC"), ("avg_exchange_rate", "NUMERIC"),
                ("arrival_exchange_rate", "NUMERIC"), # 도착일 환율 (이미지 반영)
                ("clearance_info", "JSONB"), ("declaration_info", "JSONB"),
                ("remaining_qty", "NUMERIC"), ("transport_status", "TEXT"),
                ("status", "TEXT"), ("product_id", "INTEGER"), ("note", "TEXT"), ("quantity", "NUMERIC"), ("expected_date", "DATE"),
                ("trade_terms", "TEXT"), ("freight", "NUMERIC"), ("unit", "TEXT")  # 거래조건(FOB 등) / 운임(참고용, 결제총액 미포함)
            ]

            # 1. Import Schedules 테이블 업데이트
            for col_name, col_type in common_cols:
                s.execute(text(f"ALTER TABLE import_schedules ADD COLUMN IF NOT EXISTS {col_name} {col_type};"))

            # 과거 장부 일괄 이관분처럼 재고(stock_by_lot)를 자동 생성하면 안 되는 건 표시용
            s.execute(text("ALTER TABLE import_schedules ADD COLUMN IF NOT EXISTS no_stock_sync BOOLEAN DEFAULT FALSE;"))
            # expected_date는 필수값이라 ETA가 비어 있는 건은 임의 날짜가 들어간다. 진행현황에서 '미정'으로 구분하기 위한 표시
            s.execute(text("ALTER TABLE import_schedules ADD COLUMN IF NOT EXISTS eta_tbd BOOLEAN DEFAULT FALSE;"))
            # 단가 통화 (기존 건은 USD로 간주)
            s.execute(text("ALTER TABLE import_schedules ADD COLUMN IF NOT EXISTS currency TEXT DEFAULT 'USD';"))

            # 품목코드 조합표: 수출자+품명+원산지+사이즈+Packing -> 품목코드 (같은 품명/원산지/사이즈라도 코드가 갈리는 경우 대응)
            s.execute(text("""
                CREATE TABLE IF NOT EXISTS product_code_map (
                    id SERIAL PRIMARY KEY,
                    supplier TEXT, product_name TEXT, origin TEXT, size TEXT, packing TEXT,
                    product_code TEXT NOT NULL
                );
            """))

            # 2. Export Schedules 테이블 생성 (수입과 동일 구조)
            s.execute(text("""
                CREATE TABLE IF NOT EXISTS export_schedules (
                    id SERIAL PRIMARY KEY,
                    created_at TIMESTAMPTZ DEFAULT NOW()
                );
            """))
            for col_name, col_type in common_cols:
                s.execute(text(f"ALTER TABLE export_schedules ADD COLUMN IF NOT EXISTS {col_name} {col_type};"))

            # 3. Triangular Trades 테이블 생성 (부가 정보 태그용)
            # ck_code, origin, product_name 등은 import_id로 찾을 수도 있지만, 스냅샷 성격으로 저장
            s.execute(text("""
                CREATE TABLE IF NOT EXISTS triangular_trades (
                    id SERIAL PRIMARY KEY,
                    import_id INTEGER,
                    ck_code TEXT,
                    importer TEXT,
                    origin TEXT,
                    product_name TEXT,
                    size TEXT,
                    packing TEXT,
                    open_qty NUMERIC,
                    unit TEXT,
                    open_amount NUMERIC,
                    invoice_no TEXT,
                    eta DATE,
                    payment_date DATE,
                    payment_amount NUMERIC,
                    exchange_rate NUMERIC,
                    created_at TIMESTAMPTZ DEFAULT NOW()
                );
            """))

            # 삼각무역: 결제 정보 여러 건(결제일/결제금액/환율)과 비고
            s.execute(text("ALTER TABLE triangular_trades ADD COLUMN IF NOT EXISTS payments JSONB;"))
            s.execute(text("ALTER TABLE triangular_trades ADD COLUMN IF NOT EXISTS note TEXT;"))

            # 4. 로그인/접근권한 (재고장 앱과 users 테이블을 공유) — 재고장의 session_token과
            # 충돌하지 않도록 이 앱 전용 세션 컬럼(import_session_token 등)을 별도로 둔다.
            try:
                s.execute(text("ALTER TABLE users ADD COLUMN IF NOT EXISTS import_access BOOLEAN DEFAULT FALSE;"))
                s.execute(text("ALTER TABLE users ADD COLUMN IF NOT EXISTS import_session_token TEXT;"))
                s.execute(text("ALTER TABLE users ADD COLUMN IF NOT EXISTS import_session_expiry TIMESTAMP;"))
            except Exception:
                pass

            # 5. 품목코드 체계: 품목은 '품명' 단위가 아니라 '품명+원산지+사이즈' 조합 단위로 코드가 부여됨
            # (예: 열빙어-캐나다-46/50과 열빙어-노르웨이-46/50은 서로 다른 코드). products에 원산지 컬럼 추가.
            try:
                s.execute(text("ALTER TABLE products ADD COLUMN IF NOT EXISTS origin TEXT;"))
            except Exception:
                pass

            s.commit()
        return True

    run_db_migrations()
except Exception as e:
    st.error(f"🚨 DB 연결 오류: .streamlit/secrets.toml을 확인하세요.\n{e}")
    st.stop()

# ==========================================
# 1. 데이터 조회 및 액션 함수
# ==========================================

@st.cache_data(ttl=600)
def get_products_df():
    """DB에 등록된 품목 리스트 조회 (재고관리 앱과 공유하는 products 테이블)"""
    try:
        with conn.session as s:
            df = pd.DataFrame(s.execute(text("SELECT product_id, product_name, product_code, category, unit, origin, size FROM products WHERE is_active = TRUE ORDER BY category, product_name")).fetchall())
            if not df.empty:
                df.columns = ['ID', '품목명', '품목코드', '카테고리', '단위', '원산지', '사이즈']
            return df
    except Exception:
        return pd.DataFrame()

def rollback_session():
    """DB 오류 발생 시 오염된 트랜잭션을 정리 (실패해도 무시)"""
    try:
        with conn.session as s: s.rollback()
    except Exception: pass

# --- 로그인 (재고장 앱과 users 테이블 공유, import_access 컬럼으로 접근 허용 여부만 구분) ---
def check_import_login(input_id, input_name):
    """사번+이름이 일치하고 import_access가 TRUE인 계정만 로그인 허용"""
    try:
        with conn.session as s:
            row = s.execute(text(
                "SELECT user_id, username, name, import_access FROM users WHERE username = :uid AND name = :uname"
            ), {"uid": str(input_id).strip(), "uname": str(input_name).strip()}).fetchone()
        if not row:
            return None, "사번 또는 이름이 일치하지 않습니다."
        if not row[3]:
            return None, "이 계정은 수입장부 접근 권한이 없습니다. 관리자에게 문의하세요."
        return {"user_id": row[0], "username": row[1], "name": row[2]}, None
    except Exception as e:
        return None, f"로그인 처리 중 오류: {e}"

def start_import_session(user_id):
    """로그인 성공 시 이 앱 전용 세션 토큰 발급 (재고장의 session_token과는 별개 컬럼)"""
    token = str(uuid.uuid4())
    expiry = get_kst_now() + timedelta(hours=8)
    try:
        with conn.session as s:
            s.execute(text("UPDATE users SET import_session_token = :t, import_session_expiry = :e WHERE user_id = :uid"),
                      {"t": token, "e": expiry, "uid": user_id})
            s.commit()
    except Exception:
        rollback_session()
    return token

def clear_import_session(user_id):
    try:
        with conn.session as s:
            s.execute(text("UPDATE users SET import_session_token = NULL, import_session_expiry = NULL WHERE user_id = :uid"), {"uid": user_id})
            s.commit()
    except Exception:
        rollback_session()

def try_restore_import_session(token):
    try:
        with conn.session as s:
            row = s.execute(text(
                "SELECT user_id, username, name, import_session_expiry FROM users WHERE import_session_token = :t AND import_access = TRUE"
            ), {"t": token}).fetchone()
        if not row: return None
        exp = row[3]
        if exp:
            if exp.tzinfo is None: exp = KST.localize(exp)
            if get_kst_now() > exp: return None
        return {"user_id": row[0], "username": row[1], "name": row[2]}
    except Exception:
        return None

def register_new_product(code, name, cat, unit):
    """신규 품목 DB 등록"""
    try:
        with conn.session as s:
            chk = s.execute(text("SELECT 1 FROM products WHERE product_code = :code"), {"code": code}).fetchone()
            if chk: return False, "이미 존재하는 품목코드입니다."
            s.execute(text("""
                INSERT INTO products (product_code, product_name, category, unit, is_active)
                VALUES (:code, :name, :cat, :unit, TRUE)
            """), {"code": code, "name": name, "cat": cat, "unit": unit})
            s.commit()
        get_products_df.clear()
        return True, "품목 등록 완료"
    except Exception as e:
        rollback_session()
        return False, str(e)

# --- 품목코드 매칭 (품명+원산지+사이즈 조합 단위로 코드가 부여됨) ---
def _norm_key(v):
    return str(v or '').replace(' ', '').strip().upper()

def resolve_product_match(p_df, name, origin, size):
    """품명+원산지+사이즈로 기존 품목(코드)을 정확히 매칭. 매칭되면 해당 row(Series), 없으면 None"""
    if p_df is None or p_df.empty or not str(name or '').strip():
        return None
    cand = p_df[p_df['품목명'].astype(str).str.strip() == str(name).strip()]
    if cand.empty:
        return None
    n_origin, n_size = _norm_key(origin), _norm_key(size)
    exact = cand[cand['원산지'].apply(_norm_key).eq(n_origin) & cand['사이즈'].apply(_norm_key).eq(n_size)]
    if not exact.empty:
        return exact.iloc[0]
    return None

def _cell(v):
    """엑셀 셀 값을 문자열로 (NaN/None -> '')"""
    return '' if v is None or (not isinstance(v, str) and pd.isna(v)) else str(v).strip()

CODE_MAP_COLS = ['supplier', 'product_name', 'origin', 'size', 'packing', 'product_code']

def _key5(supplier, name, origin, size, packing):
    return tuple(_norm_key(_cell(x)) for x in (supplier, name, origin, size, packing))

@st.cache_data(ttl=300)
def get_code_map_df():
    """품목코드 조합표 (수출자+품명+원산지+사이즈+Packing -> 코드)"""
    try:
        with conn.session as s:
            rows = s.execute(text("SELECT supplier, product_name, origin, size, packing, product_code FROM product_code_map")).fetchall()
        df = pd.DataFrame([tuple(r) for r in rows], columns=CODE_MAP_COLS)
    except Exception:
        df = pd.DataFrame(columns=CODE_MAP_COLS)
    df['_k'] = [_key5(r.supplier, r.product_name, r.origin, r.size, r.packing) for r in df.itertuples()]
    return df

def resolve_product_full(p_df, supplier, name, origin, size, packing):
    """수출자+품명+원산지+사이즈+Packing 조합표를 우선 적용하고, 조합표에 없으면 품명+원산지+사이즈로 찾는다.
    반환: (품목 row 또는 None, 방식, 후보 DataFrame/코드목록)
      방식: 'map'(조합표 일치) / 'single'(품명+원산지+사이즈 후보 1개) /
            'ambiguous'(후보 여러 개 - 자동 선택하지 않음) / 'map_missing'(조합표 코드가 DB에 없음) / 'none'(신규)"""
    empty = p_df.iloc[0:0] if p_df is not None else pd.DataFrame()
    if p_df is None or p_df.empty or not str(name or '').strip():
        return None, 'none', empty
    codes_in_db = p_df['품목코드'].astype(str).str.strip()

    cm = get_code_map_df()
    if not cm.empty:
        k = _key5(supplier, name, origin, size, packing)
        codes = sorted(set(cm.loc[cm['_k'].map(lambda x: x == k), 'product_code'].astype(str).str.strip()))
        if len(codes) == 1:
            hit = p_df[codes_in_db == codes[0]]
            if not hit.empty:
                return hit.iloc[0], 'map', hit
            return None, 'map_missing', codes
        if len(codes) > 1:
            return None, 'ambiguous', p_df[codes_in_db.isin(codes)]

    cand = p_df[p_df['품목명'].astype(str).str.strip() == str(name).strip()]
    n_origin, n_size = _norm_key(origin), _norm_key(size)
    cand = cand[cand['원산지'].apply(_norm_key).eq(n_origin) & cand['사이즈'].apply(_norm_key).eq(n_size)]
    if len(cand) == 1:
        return cand.iloc[0], 'single', cand
    if len(cand) > 1:
        return None, 'ambiguous', cand
    return None, 'none', cand

def parse_code_map_sheet(df):
    """조합표 엑셀(수출자/품명/원산지/사이즈/Packing/품목코드) 파싱. 병합셀처럼 비어 있는 칸은 위 값을 이어받는다.
    숫자 코드만 반영하고 '신규/삼각/기타' 같은 표기는 건너뛴다. 반환: (rows, skipped 건수)"""
    def find(kws):
        for c in df.columns:
            cc = re.sub(r'\s+', '', str(c)).upper()
            if any(re.sub(r'\s+', '', k).upper() in cc for k in kws): return c
        return None
    cs, cn, co, cz, cp, cc_ = find(['수출자', '수입자']), find(['품명']), find(['원산지']), find(['사이즈']), find(['Packing']), find(['품목코드'])
    if not all([cs, cn, co, cz, cp, cc_]):
        raise ValueError("수출자/품명/원산지/사이즈/Packing/품목코드 컬럼을 모두 찾을 수 없습니다.")
    d = df[[cs, cn, co, cz, cp, cc_]].copy()
    d.columns = ['supplier', 'name', 'origin', 'size', 'packing', 'code']
    d['supplier'] = d['supplier'].ffill()       # 공급처 표시만 있는 줄(품명 0)도 먼저 이어받은 뒤 제거
    d = d[d['name'].astype(str).str.strip() != '0'].copy()
    d[['name', 'origin', 'size']] = d[['name', 'origin', 'size']].ffill()
    rows, seen, skipped = [], set(), 0
    for r in d.itertuples():
        code = re.sub(r'\.0$', '', _cell(r.code))
        if not re.fullmatch(r'\d+', code):
            skipped += 1
            continue
        key = _key5(r.supplier, r.name, r.origin, r.size, r.packing) + (code,)
        if key in seen: continue
        seen.add(key)
        rows.append({'supplier': _cell(r.supplier), 'name': _cell(r.name), 'origin': _cell(r.origin),
                     'size': _cell(r.size), 'packing': _cell(r.packing), 'code': code})
    return rows, skipped

def replace_code_map(rows):
    """조합표 전체 교체"""
    try:
        with conn.session as s:
            s.execute(text("DELETE FROM product_code_map"))
            for r in rows:
                s.execute(text("""INSERT INTO product_code_map (supplier, product_name, origin, size, packing, product_code)
                                  VALUES (:supplier, :name, :origin, :size, :packing, :code)"""), r)
            s.commit()
        get_code_map_df.clear()
        return True, None
    except Exception as e:
        rollback_session()
        return False, str(e)

def register_product_with_code(code, name, origin, size, category=None, unit=None):
    """지정한 임시코드('신규-n')로 품목 생성. 같은 코드가 이미 있으면 생성하지 않고 실패로 돌려준다."""
    try:
        with conn.session as s:
            if s.execute(text("SELECT 1 FROM products WHERE product_code = :code"), {"code": code}).fetchone():
                return False, "이미 존재하는 품목코드"
            s.execute(text("""
                INSERT INTO products (product_code, product_name, origin, size, category, unit, is_active)
                VALUES (:code, :name, :origin, :size, :cat, :unit, TRUE)
            """), {"code": code, "name": name, "origin": origin or None, "size": size or None,
                   "cat": category or '미분류', "unit": unit or 'EA'})
            s.commit()
        get_products_df.clear()
        return True, None
    except Exception as e:
        rollback_session()
        return False, str(e)

def schedule_dup_key(ck, pid, qty, size, packing):
    try: q = round(float(qty or 0), 3)
    except (TypeError, ValueError): q = 0.0
    return (str(ck or '').strip(), str(pid), q, _norm_key(size), _norm_key(packing))

def get_existing_schedule_keys():
    """일괄 등록 중복 방지용: 이미 등록된 (CK, 품목, 수량, 사이즈, Packing) 키 집합"""
    with conn.session as s:
        rows = s.execute(text("SELECT ck_code, product_id, quantity, size, packing FROM import_schedules")).fetchall()
    return {schedule_dup_key(r[0], r[1], r[2], r[3], r[4]) for r in rows}

def get_product_variants(p_df, name):
    """같은 품명의 기존 원산지/사이즈 조합(변형) 목록 - 신규건 여부 판단 및 참고용"""
    if p_df is None or p_df.empty or not str(name or '').strip():
        return p_df.iloc[0:0] if p_df is not None else pd.DataFrame()
    return p_df[p_df['품목명'].astype(str).str.strip() == str(name).strip()]

def generate_new_temp_code():
    """완전 신규 품명+원산지+사이즈 조합에 부여할 임시 코드 (신규-1 형식). ERP 쪽 실제 코드 체계와
    섞이지 않도록 '신규-' 접두사로 명확히 구분해두고, 나중에 실제 코드로 정정하도록 유도한다."""
    try:
        with conn.session as s:
            rows = s.execute(text("SELECT product_code FROM products WHERE product_code LIKE '신규-%'")).fetchall()
        nums = []
        for r in rows:
            m = re.match(r'^신규-(\d+)$', str(r[0] or ''))
            if m: nums.append(int(m.group(1)))
        nxt = max(nums) + 1 if nums else 1
        return f"신규-{nxt}"
    except Exception:
        return f"신규-T{int(time.time()) % 10000}"

def register_product_variant(name, origin, size, category=None, unit=None):
    """완전 신규 품명+원산지+사이즈 조합을 위한 품목 자동 생성 (임시 코드 부여)"""
    code = generate_new_temp_code()
    try:
        with conn.session as s:
            s.execute(text("""
                INSERT INTO products (product_code, product_name, origin, size, category, unit, is_active)
                VALUES (:code, :name, :origin, :size, :cat, :unit, TRUE)
            """), {"code": code, "name": name, "origin": origin or None, "size": size or None,
                   "cat": category or '미분류', "unit": unit or 'EA'})
            s.commit()
        get_products_df.clear()
        return True, code, None
    except Exception as e:
        rollback_session()
        return False, None, str(e)

def upsert_product_code_master(rows):
    """품목코드자료(품목코드/제품명/원산지/사이즈) 엑셀을 products에 일괄 반영.
    코드가 이미 있으면 품명/원산지/사이즈를 갱신, 없으면 신규 등록."""
    ok_cnt, fail = 0, []
    try:
        with conn.session as s:
            for r in rows:
                code = str(r.get('code') or '').strip()
                name = str(r.get('name') or '').strip()
                if not code or not name:
                    continue
                try:
                    exist = s.execute(text("SELECT product_id FROM products WHERE product_code = :code"), {"code": code}).fetchone()
                    if exist:
                        s.execute(text("""
                            UPDATE products SET product_name=:name, origin=:origin, size=:size WHERE product_code=:code
                        """), {"name": name, "origin": r.get('origin'), "size": r.get('size'), "code": code})
                    else:
                        s.execute(text("""
                            INSERT INTO products (product_code, product_name, origin, size, category, unit, is_active)
                            VALUES (:code, :name, :origin, :size, :cat, :unit, TRUE)
                        """), {"code": code, "name": name, "origin": r.get('origin'), "size": r.get('size'),
                               "cat": r.get('category') or '미분류', "unit": r.get('unit') or 'EA'})
                    ok_cnt += 1
                except Exception as e:
                    fail.append(f"{code} {name}: {e}")
            s.commit()
        get_products_df.clear()
        return ok_cnt, fail
    except Exception as e:
        rollback_session()
        return ok_cnt, fail + [str(e)]

@st.cache_data(ttl=120)
def get_schedule_data(table_name='import_schedules', status_filter='ALL'):
    """데이터 조회 (수입/수출 공용). 저장/삭제 시 get_schedule_data.clear()로 무효화됨.
    삼각무역 건수는 행마다 서브쿼리를 돌리지 않고 한 번에 집계해서 JOIN한다."""
    with conn.session as s:
        extra_col = extra_join = ""
        if table_name == 'import_schedules':
            extra_col = ", COALESCE(t.tri_cnt, 0) AS tri_cnt"
            extra_join = "LEFT JOIN (SELECT import_id, COUNT(*) AS tri_cnt FROM triangular_trades GROUP BY import_id) t ON t.import_id = s.id"

        base_sql = f"""
            SELECT s.*, p.product_name, p.product_code as db_prod_code, p.unit as p_unit{extra_col}
            FROM {table_name} s
            LEFT JOIN products p ON s.product_id = p.product_id
            {extra_join}
        """
        params = {}
        if status_filter != 'ALL':
            base_sql += " WHERE s.status = :status_filter"
            params['status_filter'] = status_filter

        base_sql += " ORDER BY s.expected_date ASC, s.id DESC"

        df = pd.DataFrame(s.execute(text(base_sql), params).fetchall())
        return df

# 재고장(stock_by_lot) 연동은 잠시 중단. 다시 켤 때 True로 바꾸면 ARRIVED 저장 시 재고 동기화가 실행된다.
INVENTORY_SYNC_ENABLED = False

def sync_import_to_inventory(sid):
    """수입 일정 -> 재고 동기화 (수입 전용)"""
    try:
        with conn.session as s:
            sch = s.execute(text("SELECT * FROM import_schedules WHERE id = :sid"), {"sid": sid}).mappings().fetchone()
            if not sch: return False, "일정 정보를 찾을 수 없습니다."
            
            def to_date(d):
                if isinstance(d, str):
                    try: return datetime.strptime(d, '%Y-%m-%d').date()
                    except: return None
                return d
            
            def to_float(v):
                try: return float(v) if v else 0.0
                except: return 0.0

            if sch['status'] == 'ARRIVED':
                missing_fields = []
                qty = 0.0
                if to_float(sch.get('actual_in_qty')) > 0: qty = to_float(sch.get('actual_in_qty'))
                elif to_float(sch.get('open_qty')) > 0: qty = to_float(sch.get('open_qty'))
                elif to_float(sch.get('quantity')) > 0: qty = to_float(sch.get('quantity'))
                
                if qty <= 0: missing_fields.append("수량(실입고, 오픈, 또는 기본수량)")
                entry_date = to_date(sch.get('arrival_date')) or to_date(sch.get('expected_date'))
                if not entry_date: missing_fields.append("입고일(실입고일 또는 ETA)")

                if missing_fields: return False, f"필수 정보 누락: {', '.join(missing_fields)}"
                
                prod = s.execute(text("SELECT category, unit FROM products WHERE product_id = :pid"), {"pid": sch['product_id']}).fetchone()
                cat = prod[0] if prod else '기타'
                unit = prod[1] if prod else 'Box'
                lot_no = entry_date.strftime("%Y-%m-%d")
                wh = sch.get('warehouse') if sch.get('warehouse') else '미정'
                ck_code_val = sch.get('ck_code') or '-'
                note_text = f"수입도착({ck_code_val}) {sch.get('note', '')}"
                price = to_float(sch.get('unit_price'))

                check = s.execute(text("""
                    SELECT stock_id FROM stock_by_lot 
                    WHERE product_id = :pid AND lot_number = :lot AND quantity = :qty AND is_cleared = FALSE
                """), {"pid": sch['product_id'], "lot": lot_no, "qty": qty}).fetchone()
                
                if not check:
                    s.execute(text("""
                        INSERT INTO stock_by_lot 
                        (product_id, lot_number, quantity, entry_date, warehouse_loc, manufacturer, unit_price, size, note, category, unit, is_cleared)
                        VALUES (:pid, :lot, :qty, :ed, :wh, :man, :price, :size, :note, :cat, :unit, FALSE)
                    """), {
                        "pid": sch['product_id'], "lot": lot_no, "qty": qty, "ed": entry_date, "wh": wh,
                        "man": sch.get('supplier', ''), "price": price, "size": sch.get('size', ''),
                        "note": note_text, "cat": cat, "unit": unit
                    })
                    
                    s.execute(text("""
                        INSERT INTO transactions 
                        (trans_type, product_id, lot_number, quantity, manager_id, remarks, status, trans_date) 
                        VALUES ('IN', :pid, :lot, :qty, (SELECT user_id FROM users LIMIT 1), '수입도착(미통관)', 'VALID', NOW())
                    """), {"pid": sch['product_id'], "lot": lot_no, "qty": qty})
                    s.commit()
                    return True, "재고(미통관) 등록 완료"
                else: return True, "이미 등록된 재고입니다."

            else:
                e_date = to_date(sch.get('arrival_date')) or to_date(sch.get('expected_date'))
                if not e_date: return True, "삭제할 대상 날짜 없음"
                l_no = e_date.strftime("%Y-%m-%d")
                ck_code_val = sch.get('ck_code') or '-'
                note_pattern = f"수입도착({ck_code_val})%"
                s.execute(text("DELETE FROM stock_by_lot WHERE product_id = :pid AND lot_number = :lot AND note LIKE :note AND is_cleared = FALSE"), {"pid": sch['product_id'], "lot": l_no, "note": note_pattern})
                s.commit()
                return True, "관련 재고 삭제 완료 (롤백)"
    except Exception as e:
        rollback_session()
        return False, f"동기화 오류: {str(e)}"

def save_schedule(data, sid=None, table_name='import_schedules'):
    """상세 정보 저장 (수입/수출 공용)"""
    try:
        with conn.session as s:
            cols = [
                'product_id', 'expected_date', 'quantity', 'note', 'status', 'size', 'supplier', 'unit_price', 'ck_code',
                'global_code', 'doojin_code', 'agency', 'agency_contract', 'origin', 'packing', 
                'open_qty', 'doc_qty', 'box_qty', 'unit2', 'open_amount', 'doc_amount',
                'tt_check', 'bank', 'usance', 'at_sight', 'open_date', 'lc_no', 'invoice_no', 'bl_no', 'lg_no', 'insurance',
                'customs_broker_date', 'etd', 'arrival_date', 'warehouse', 'actual_in_qty', 'destination',
                'doc_acceptance', 'acceptance_rate', 'maturity_date', 'ext_maturity_date', 'acceptance_fee', 'discount_fee',
                'payment_date', 'payment_amount', 'exchange_rate', 'balance', 'avg_exchange_rate', 'arrival_exchange_rate',
                'clearance_info', 'declaration_info', 'remaining_qty', 'transport_status',
                'trade_terms', 'freight', 'no_stock_sync', 'unit', 'eta_tbd', 'currency'
            ]
            numeric_cols = ['quantity', 'unit_price', 'open_qty', 'doc_qty', 'box_qty', 'open_amount', 'doc_amount',
                            'actual_in_qty', 'acceptance_rate', 'acceptance_fee', 'discount_fee', 'payment_amount',
                            'exchange_rate', 'balance', 'avg_exchange_rate', 'arrival_exchange_rate', 'remaining_qty', 'freight']
            json_cols = ['clearance_info', 'declaration_info']

            # [중요] data에 실제로 들어있는 컬럼만 갱신한다. 전체 cols를 기준으로 SET하면
            # (예: 수출 탭에서 셀 하나만 바꿔 보낸 diff) 안 보낸 나머지 컬럼이 전부 0/NULL로 덮어써진다.
            sid_int = None
            try: sid_int = int(sid) if sid is not None and str(sid).strip() != '' else None
            except (TypeError, ValueError): sid_int = None

            use_cols = [c for c in cols if c in data]
            if sid_int is None and 'status' not in use_cols:
                data = {**data, 'status': 'PENDING'}
                use_cols.append('status')
            if not use_cols:
                return False, "저장할 변경 내용이 없습니다."

            params = {}
            for k in use_cols:
                val = data.get(k)
                if isinstance(val, np.generic): val = val.item()   # numpy.int64 등 -> 파이썬 기본 타입
                if k in numeric_cols:
                    if val is None or str(val).strip() == '': params[k] = 0
                    else:
                        try: params[k] = float(str(val).replace(',', '').strip())
                        except: params[k] = 0
                elif k in json_cols:
                    if isinstance(val, (list, dict)): params[k] = json.dumps(val, ensure_ascii=False)
                    elif isinstance(val, str) and (val.startswith('[') or val.startswith('{')): params[k] = val
                    else: params[k] = '[]'
                else:
                    if val is None or str(val).strip() == '' or str(val).lower() == 'nan': params[k] = None
                    else: params[k] = val

            target_id = None
            if sid_int is not None:
                set_clause = ", ".join([f"{c} = CAST(:{c} AS JSONB)" if c in json_cols else f"{c} = :{c}" for c in use_cols])
                s.execute(text(f"UPDATE {table_name} SET {set_clause} WHERE id = :id"), {**params, "id": sid_int})
                target_id = sid_int
            else:
                col_str = ", ".join(use_cols)
                val_str = ", ".join([f"CAST(:{c} AS JSONB)" if c in json_cols else f":{c}" for c in use_cols])
                res = s.execute(text(f"INSERT INTO {table_name} ({col_str}) VALUES ({val_str}) RETURNING id"), params)
                target_id = res.fetchone()[0]
            s.commit()

        get_schedule_data.clear()

        skip_sync = False
        if INVENTORY_SYNC_ENABLED and table_name == 'import_schedules' and params.get('status') == 'ARRIVED' and target_id:
            with conn.session as s:
                skip_sync = bool(s.execute(text("SELECT COALESCE(no_stock_sync, FALSE) FROM import_schedules WHERE id = :id"), {"id": target_id}).scalar())

        if INVENTORY_SYNC_ENABLED and table_name == 'import_schedules' and params.get('status') == 'ARRIVED' and target_id and not skip_sync:
            ok, msg = sync_import_to_inventory(target_id)
            if not ok:
                with conn.session as s:
                    s.execute(text(f"UPDATE {table_name} SET status = 'PENDING' WHERE id = :id"), {"id": target_id})
                    s.commit()
                get_schedule_data.clear()
                return False, f"저장되었으나 재고생성 실패: {msg}"

        return True, "저장 완료"
    except Exception as e:
        rollback_session()
        return False, str(e)

def delete_schedule(sid, table_name='import_schedules'):
    try:
        with conn.session as s:
            s.execute(text(f"DELETE FROM {table_name} WHERE id = :sid"), {"sid": sid})
            s.commit()
        get_schedule_data.clear()
        return True, "삭제 완료"
    except Exception as e:
        rollback_session()
        return False, str(e)

def save_editor_changes(edited_rows, original_df, table_name='export_schedules'):
    """st.data_editor 변경사항 DB 저장"""
    try:
        success_cnt = 0
        for idx, changes in edited_rows.items():
            row_data = original_df.iloc[idx].to_dict()
            row_data.update(changes)
            ok, msg = save_schedule(row_data, row_data['id'], table_name)
            if ok: success_cnt += 1
        return True, f"{success_cnt}건 수정 완료"
    except Exception as e: return False, str(e)

# --- 삼각무역 전용 함수 ---
@st.cache_data(ttl=30)
def get_triangular_trades(import_id):
    """특정 수입 건에 연결된 삼각무역 태그 조회 (건당 여러 개 가능)"""
    try:
        with conn.session as s:
            df = pd.DataFrame(s.execute(text("SELECT * FROM triangular_trades WHERE import_id = :id ORDER BY id"), {"id": import_id}).fetchall())
            return df
    except Exception: return pd.DataFrame()

@st.cache_data(ttl=60)
def get_all_triangular_trades():
    """전체 삼각무역 태그 조회 (조회/검색용)"""
    try:
        with conn.session as s:
            df = pd.DataFrame(s.execute(text("""
                SELECT t.id, t.import_id, t.ck_code, t.origin, t.product_name, t.importer, t.size, t.packing,
                       t.open_qty, t.unit, t.open_amount, t.invoice_no, t.eta, t.payment_date, t.payment_amount, t.exchange_rate, t.note
                FROM triangular_trades t ORDER BY t.id DESC
            """)).fetchall())
            if not df.empty:
                df.columns = ['ID', '수입ID', 'CK관리번호', '원산지', '품명', '수입자', '사이즈', 'Packing',
                              '오픈수량', '단위', '오픈금액', 'InvoiceNo', 'ETA', '결제일(최근)', '결제금액(합계)', '환율(평균)', '비고']
            return df
    except Exception: return pd.DataFrame()

def save_triangular_trade(data, target_id=None):
    """삼각무역 태그 저장 (INSERT or UPDATE). 하나의 수입 건에 여러 개의 태그를 연결할 수 있다."""
    try:
        with conn.session as s:
            cols = ['import_id', 'ck_code', 'importer', 'origin', 'product_name', 'size', 'packing', 
                    'open_qty', 'unit', 'open_amount', 'invoice_no', 'eta', 'payment_date', 'payment_amount', 'exchange_rate',
                    'note', 'payments']

            # 결제는 여러 건(payments)으로 저장하고, 기존 단일 컬럼은 요약값(최근 결제일/합계/가중평균 환율)으로 맞춘다
            pays = [p for p in (data.get('payments') or []) if isinstance(p, dict)]
            data = dict(data)
            if pays:
                tot = sum(float(p.get('amount') or 0) for p in pays)
                dates = [p['date'] for p in pays if p.get('date')]
                rates = [(float(p.get('amount') or 0), float(p.get('rate') or 0)) for p in pays if float(p.get('rate') or 0) > 0]
                w = sum(a for a, _ in rates)
                data['payment_date'] = max(dates) if dates else None
                data['payment_amount'] = tot
                data['exchange_rate'] = (sum(a * r for a, r in rates) / w) if w > 0 else (rates[-1][1] if rates else 0)
            else:
                data['payment_date'], data['payment_amount'], data['exchange_rate'] = None, 0, 0
            data['payments'] = pays

            params = {}
            for k in cols:
                val = data.get(k)
                if k in ['open_qty', 'open_amount', 'payment_amount', 'exchange_rate']:
                    try: params[k] = float(str(val).replace(',', '').strip()) if val else 0.0
                    except: params[k] = 0.0
                elif k in ['eta', 'payment_date']:
                    params[k] = val if val else None
                elif k == 'payments':
                    params[k] = json.dumps(val or [], ensure_ascii=False)
                else:
                    params[k] = val if val else None

            if target_id:
                # Update
                set_clause = ", ".join([f"{c} = CAST(:{c} AS JSONB)" if c == 'payments' else f"{c} = :{c}" for c in cols])
                sql = f"UPDATE triangular_trades SET {set_clause} WHERE id = :id"
                params['id'] = target_id
                s.execute(text(sql), params)
                msg = "수정 완료"
            else:
                # Insert
                col_str = ", ".join(cols)
                val_str = ", ".join([f"CAST(:{c} AS JSONB)" if c == 'payments' else f":{c}" for c in cols])
                s.execute(text(f"INSERT INTO triangular_trades ({col_str}) VALUES ({val_str})"), params)
                msg = "등록 완료"
                
            s.commit()
        get_all_triangular_trades.clear()
        get_triangular_trades.clear()
        get_schedule_data.clear()   # 장부의 '삼각' 표시(tri_cnt) 갱신
        return True, msg
    except Exception as e:
        rollback_session()
        return False, str(e)

def delete_triangular_trade(tid):
    try:
        with conn.session as s:
            s.execute(text("DELETE FROM triangular_trades WHERE id = :id"), {"id": tid})
            s.commit()
        get_all_triangular_trades.clear()
        get_triangular_trades.clear()
        get_schedule_data.clear()
        return True, "삭제 완료"
    except Exception as e:
        rollback_session()
        return False, str(e)

# --- 유틸리티 ---
def safe_date_parse(val):
    if pd.isna(val) or str(val).strip() == '': return None
    try:
        if isinstance(val, datetime): return val.strftime('%Y-%m-%d')
        s_val = str(val).strip()
        if re.match(r'^\d{2}/\d{1,2}/\d{1,2}$', s_val): # 25/01/01, 25/5/19
            dt = datetime.strptime(s_val, "%y/%m/%d")
            if dt.year < 2000: dt = dt.replace(year=dt.year+2000)
            return dt.strftime('%Y-%m-%d')
        if re.match(r'^\d{4}-\d{2}-\d{2}$', s_val): return datetime.strptime(s_val, "%Y-%m-%d").strftime('%Y-%m-%d')
        return pd.to_datetime(val).strftime('%Y-%m-%d')
    except: return None

def parse_md_date(val, base, mode):
    """장부의 개설일/결제일/통관일/신고일은 '1/2', '7/15'처럼 연도 없이 월/일만 적혀 있다.
    기준일(ETA) 근처로 연도를 추정한다.
      mode='before': 기준일 이전(L/C 개설일 등) 중 가장 가까운 날짜
      mode='after' : 기준일 60일 전 이후(통관/신고/결제 등) 중 가장 이른 날짜
    연도가 있는 값은 safe_date_parse 그대로 처리한다."""
    if isinstance(val, str):
        m = re.match(r'^\s*(\d{1,2})/(\d{1,2})\s*(\(.*\))?\s*$', val)
        if m:
            mo, dd = int(m.group(1)), int(m.group(2))
            def mk(y):
                try: return datetime(y, mo, dd).date()
                except ValueError: return None
            if mode == 'before':
                for y in (base.year + 1, base.year, base.year - 1):
                    d = mk(y)
                    if d and d <= base: return d.strftime('%Y-%m-%d')
            else:
                lo = base - timedelta(days=60)
                for y in (base.year - 1, base.year, base.year + 1, base.year + 2):
                    d = mk(y)
                    if d and d >= lo: return d.strftime('%Y-%m-%d')
            return None
    return safe_date_parse(val)

def parse_json_field(val):
    """JSONB 컬럼은 psycopg2가 이미 list/dict로 파싱해서 돌려주므로, 문자열일 때만 json.loads 적용"""
    if isinstance(val, (list, dict)): return val
    if isinstance(val, str) and val.strip():
        try: return json.loads(val)
        except Exception: return []
    return []

def safe_float_parse(val):
    if pd.isna(val) or str(val).strip() == '': return 0.0
    try: return float(str(val).replace(',', '').replace(' ', '').strip())
    except: return 0.0

def find_col_loose(columns, keywords):
    """엑셀 업로드 시 헤더명이 정확히 일치하지 않아도 키워드 포함으로 컬럼을 찾는다"""
    for c in columns:
        c_clean = str(c).replace(' ', '').upper()
        for k in keywords:
            if k.replace(' ', '').upper() in c_clean:
                return c
    return None

def _remaining_qty(quantity, clearance_info):
    cleared = 0.0
    for c in parse_json_field(clearance_info):
        try: cleared += float(c.get('qty') or 0)
        except (TypeError, ValueError, AttributeError): pass
    try: base = float(quantity or 0)
    except (TypeError, ValueError): base = 0.0
    return base - cleared

def calc_remaining_qty(row):
    """통관하고 남은 잔여 수량 = 오픈수량 - 통관수량 합계 (장부의 '잔량'과 같은 계산)"""
    return _remaining_qty(row.get('quantity'), row.get('clearance_info'))

def calc_remaining_series(df):
    """DataFrame 전체의 통관잔량 (행마다 Series를 만들지 않는 빠른 버전)"""
    if df.empty: return pd.Series([], dtype=float, index=df.index)
    ci = df['clearance_info'] if 'clearance_info' in df.columns else [None] * len(df)
    return pd.Series([_remaining_qty(q, c) for q, c in zip(df['quantity'], ci)], index=df.index)

def keyword_mask(df, kw, skip_cols=('clearance_info', 'declaration_info')):
    """모든 컬럼(JSON 제외)에서 키워드 포함 여부. 컬럼 단위로 벡터 처리하며 특수문자도 그대로 검색한다."""
    kw = str(kw or '').strip()
    mask = pd.Series(False, index=df.index)
    if not kw: return ~mask
    for c in df.columns:
        if c in skip_cols: continue
        mask |= df[c].astype(str).str.contains(kw, case=False, regex=False, na=False)
    return mask

CURRENCY_OPTS = ['USD', 'EUR', 'JPY', 'CNY', 'KRW', 'GBP', '기타']

def auto_transport_series(df, today):
    """운송현황 자동 판정 (입력 항목 아님). 취소/도착 > ETA 경과('ETA n일 경과') > ETD 경과(운송중) > 선적예정.
    ETA 미정 건은 ETD 기준으로 운송중/선적예정."""
    if df.empty: return pd.Series([], dtype=object, index=df.index)
    t = pd.Timestamp(today)
    col = lambda c: pd.to_datetime(df[c], errors='coerce') if c in df.columns else pd.Series(pd.NaT, index=df.index)
    arr, eta, etd = col('arrival_date'), col('expected_date'), col('etd')
    tbd = df['eta_tbd'].fillna(False).astype(bool) if 'eta_tbd' in df.columns else pd.Series(False, index=df.index)
    stt = df['status']
    conds = [stt == 'CANCELED', (stt == 'ARRIVED') | arr.notna(), (~tbd) & eta.notna() & (eta < t), etd.notna() & (etd <= t)]
    out = pd.Series(np.select(conds, ['취소', '도착', '__late__', '운송중'], default='선적예정'), index=df.index)
    days = (t - eta).dt.days.fillna(0).astype(int)
    return out.mask(out == '__late__', 'ETA ' + days.astype(str) + '일 경과')

def progress_candidate_mask(df, today):
    """progress_kind의 '대상 여부' 판정을 DataFrame 단위로 벡터 처리 (행마다 날짜 변환하던 것을 대체)"""
    if df.empty: return pd.Series([], dtype=bool, index=df.index)
    no_arrival = pd.to_datetime(df['arrival_date'], errors='coerce').isna() if 'arrival_date' in df.columns else pd.Series(True, index=df.index)
    eta = pd.to_datetime(df['expected_date'], errors='coerce')
    tbd = df['eta_tbd'].fillna(False).astype(bool) if 'eta_tbd' in df.columns else pd.Series(False, index=df.index)
    return (df['status'] == 'PENDING') & no_arrival & (tbd | eta.notna())

def _esc(v, default='-'):
    return _html.escape(str(v)) if pd.notna(v) and str(v).strip() else default

STATUS_LABEL = {'PENDING': ('진행중', 'status-pending'), 'ARRIVED': ('도착', 'status-arrived'), 'CANCELED': ('취소', 'status-canceled')}

def request_scroll_top():
    """다음 렌더에서 화면을 맨 위로 올리도록 요청 (탭/상세 화면으로 이동한 뒤에도 이전 스크롤 위치가 남는 문제 방지)"""
    st.session_state['_scroll_top'] = True

def apply_scroll_top():
    if not st.session_state.pop('_scroll_top', False): return
    # 같은 출처의 iframe에서 부모 페이지의 스크롤 영역을 맨 위로 올린다. 화면이 다 그려진 뒤에도 한 번 더 시도.
    components.html("""<script>/* %s */
    const go = () => {
        const d = window.parent.document;
        ['[data-testid="stMain"]', 'section.main', '.main', '[data-testid="stAppViewContainer"]'].forEach(sel => {
            const el = d.querySelector(sel);
            if (el && el.scrollTo) el.scrollTo({top: 0, behavior: 'instant'});
        });
        window.parent.scrollTo(0, 0);
    };
    go(); setTimeout(go, 80); setTimeout(go, 300); setTimeout(go, 800);
    </script>""" % time.time(), height=0)

def _to_date(v):
    d = pd.to_datetime(v, errors='coerce')
    return None if pd.isna(d) else d.date()

def progress_kind(r, today):
    """수입진행상황 대상 판정. 대상이 아니면 None, 대상이면 '입고대기' / '운송중' / '선적예정'.
    대상: 아직 도착 처리되지 않은 건(PENDING, 입고일 없음). ETA가 지났는데 입고가 입력되지 않은 건은 '입고대기'(경과일 표시).
    그 외에는 ETD(출항)가 오늘 이전이면 운송중, ETD가 앞으로이거나 없으면 선적예정. ETA 미정 건도 포함."""
    if r.get('status') != 'PENDING' or _to_date(r.get('arrival_date')): return None
    tbd = r.get('eta_tbd')
    tbd = bool(tbd) if pd.notna(tbd) else False
    eta = _to_date(r.get('expected_date'))
    if not tbd and eta is None: return None
    if not tbd and eta < today: return '입고대기'
    etd = _to_date(r.get('etd'))
    return '운송중' if etd and etd <= today else '선적예정'

def build_progress_rows(df, today):
    rows = []
    for _, r in df.iterrows():
        kind = progress_kind(r, today)
        if not kind: continue
        tbd = r.get('eta_tbd')
        tbd = bool(tbd) if pd.notna(tbd) else False
        qty = r.get('quantity')
        pv = r.get('unit_price')
        rows.append(dict(
            kind=kind, tbd=tbd, eta=None if tbd else _to_date(r.get('expected_date')), etd=_to_date(r.get('etd')),
            ck=r.get('ck_code'), product=r.get('product_name'), size=r.get('size'), packing=r.get('packing'),
            supplier=r.get('supplier'), qty=float(qty) if pd.notna(qty) else 0.0, unit=r.get('unit'),
            price=float(pv) if pd.notna(pv) and float(pv) > 0 else None, dest=r.get('destination'), note=r.get('note')))
    rows.sort(key=lambda x: (x['tbd'], x['eta'] or datetime.max.date(), str(x['product'] or '')))
    return rows

PROGRESS_CSS = """
<style>
.pb-sum { display:flex; flex-wrap:wrap; gap:8px; margin:4px 0 14px; }
.pb-chip { padding:10px 16px; border-radius:8px; font-size:19px; background:rgba(135,142,149,.15); border:1px solid rgba(135,142,149,.25); }
.pb-chip b { font-size:23px; margin-left:3px; }
.pb-ship { background:rgba(250,176,5,.16) !important; border-color:rgba(250,176,5,.45) !important; }
.pb-move { background:rgba(51,154,240,.16) !important; border-color:rgba(51,154,240,.45) !important; }
.pb-wait { background:rgba(240,62,62,.14) !important; border-color:rgba(240,62,62,.45) !important; }
.pb-dest { font-weight:700; font-size:23px; margin:22px 0 10px; }
.pb-wrap { --pb-bg:#fff; overflow:auto; max-height:78vh; -webkit-overflow-scrolling:touch; margin-bottom:14px;
           border-left:1px solid rgba(135,142,149,.35); border-top:1px solid rgba(135,142,149,.35); }
table.pb { width:100%; border-collapse:separate; border-spacing:0; font-size:20px; line-height:1.5; }
table.pb th { position:sticky; top:0; z-index:3; background-color:var(--pb-bg);
              background-image:linear-gradient(rgba(135,142,149,.18),rgba(135,142,149,.18));
              border-width:0 1px 1px 0 !important; text-align:center; padding:14px 14px; font-weight:700; white-space:nowrap; font-size:19px;
              border:1px solid rgba(135,142,149,.35); }
table.pb th.pb-h { min-width:130px; line-height:1.6; }
table.pb th.pb-h .pb-hd { font-size:21px; }
table.pb th.pb-h .pb-dd { display:block; width:fit-content; margin:8px auto 2px; font-size:17px; padding:3px 14px; }
table.pb td { padding:14px 14px; border:1px solid rgba(135,142,149,.3); border-width:0 1px 1px 0; vertical-align:middle; text-align:center; }
table.pb td.prod { font-weight:700; text-align:left; font-size:22px; }
table.pb th.c1, table.pb td.prod { position:sticky; left:0; z-index:2; min-width:190px; max-width:190px; white-space:normal; }
table.pb th.c2, table.pb td.sz { position:sticky; left:190px; z-index:2; min-width:110px; }
table.pb th.c1, table.pb th.c2 { z-index:4; }
table.pb td.prod, table.pb td.sz { background-color:var(--pb-bg); background-image:linear-gradient(rgba(135,142,149,.08),rgba(135,142,149,.08)); }
table.pb td.sz { white-space:nowrap; }
table.pb td.pb-q { font-weight:700; font-size:22px; font-variant-numeric:tabular-nums; white-space:nowrap; }
td.pb-ship { background:rgba(250,176,5,.16); } td.pb-move { background:rgba(51,154,240,.16); } td.pb-wait { background:rgba(240,62,62,.14); }
.pb-dd { display:inline-block; margin-left:6px; padding:2px 10px; border-radius:999px; font-size:15px; font-weight:700; background:rgba(135,142,149,.2); }
.pb-dd.soon { background:rgba(250,176,5,.3); color:#e67700; }
.pb-dd.urgent { background:rgba(240,62,62,.2); color:#e03131; }
.pb-dd.late { background:rgba(240,62,62,.28); color:#e03131; }
.pb-card { border:1px solid rgba(135,142,149,.3); border-radius:10px; margin:0 0 10px; padding:12px 14px; }
.pb-card .t { display:flex; justify-content:space-between; align-items:baseline; flex-wrap:wrap; gap:2px 8px; font-size:20px; margin-bottom:10px; }
.pb-chips { display:flex; flex-wrap:wrap; gap:8px; }
.pb-ch { padding:8px 12px; border-radius:8px; border:1px solid rgba(135,142,149,.25); font-size:18px; min-width:116px; }
.pb-ch.pb-ship { background:rgba(250,176,5,.16); } .pb-ch.pb-move { background:rgba(51,154,240,.16); } .pb-ch.pb-wait { background:rgba(240,62,62,.14); }
.pb-ch .q { font-weight:700; margin-top:4px; font-size:20px; }
</style>
"""

PB_KIND_CLS = {'선적예정': 'pb-ship', '운송중': 'pb-move', '입고대기': 'pb-wait'}

def _pb_dday(r, today):
    if r['tbd'] or r['eta'] is None: return ''
    d = (r['eta'] - today).days
    if d < 0: return f"<span class='pb-dd late'>+{-d}일 경과</span>"
    cls = 'urgent' if d <= 7 else ('soon' if d <= 14 else '')
    return f"<span class='pb-dd {cls}'>{'오늘' if d == 0 else f'D-{d}'}</span>"

def _pb_qty(r):
    return f"{r['qty']:,.0f}" + (f" {_html.escape(str(r['unit']).strip())}" if pd.notna(r['unit']) and str(r['unit']).strip() else "")

def _pb_groups(rows):
    """품명+사이즈가 같은 입항 건끼리 묶는다. rows는 ETA 순(ETA 미정은 마지막)으로 정렬되어 있어야 한다.
    묶음 순서는 가장 이른 입항일 순."""
    groups = {}
    for r in rows:
        groups.setdefault((str(r['product'] or '').strip(), str(r['size'] or '').strip()), []).append(r)
    return list(groups.items())

def _pb_date_label(r):
    return 'ETA 미정' if r['tbd'] else r['eta'].strftime('%y/%m/%d')

def progress_table_html(rows, today):
    """입항일을 맨 위 헤더 행에 한 번만 쓰고, 품목별로는 해당 입항일 칸에 수량만 채운다(입항일 겹침 통합)."""
    dates = sorted({r['eta'] for r in rows if not r['tbd'] and r['eta']})
    has_tbd = any(r['tbd'] for r in rows)
    head = "".join(f"<th class='pb-h'><div class='pb-hd'>{d.strftime('%y/%m/%d')}</div>{_pb_dday({'tbd': False, 'eta': d}, today)}</th>" for d in dates)
    if has_tbd: head += "<th class='pb-h'>ETA 미정</th>"
    out = f"<div class='pb-wrap'><table class='pb'><thead><tr><th class='c1'>품명</th><th class='c2'>사이즈</th>{head}</tr></thead><tbody>"
    for (name, size), grp in _pb_groups(rows):
        cells = ""
        for key in dates + ([None] if has_tbd else []):
            hit = [r for r in grp if (r['tbd'] if key is None else (not r['tbd'] and r['eta'] == key))]
            if not hit:
                cells += "<td class='pb-q'></td>"
                continue
            kinds = {r['kind'] for r in hit}
            cls = PB_KIND_CLS[next(iter(kinds))] if len(kinds) == 1 else ''
            unit = next((str(r['unit']).strip() for r in hit if pd.notna(r['unit']) and str(r['unit']).strip()), '')
            cells += f"<td class='pb-q {cls}'>{sum(r['qty'] for r in hit):,.0f}{(' ' + _html.escape(unit)) if unit else ''}</td>"
        out += f"<tr><td class='prod'>{_esc(name)}</td><td class='sz'>{_esc(size)}</td>{cells}</tr>"
    return out + "</tbody></table></div>"

def progress_cards_html(rows, today):
    out = ""
    for (name, size), grp in _pb_groups(rows):
        chips = "".join(f"<div class='pb-ch {PB_KIND_CLS[r['kind']]}'>"
                        f"<div><b>{_pb_date_label(r)}</b>{_pb_dday(r, today)}</div><div class='q'>{_pb_qty(r)}</div></div>" for r in grp)
        out += (f"<div class='pb-card'><div class='t'><b>{_esc(name)} <span style='font-weight:400'>{_esc(size, '')}</span></b></div>"
                f"<div class='pb-chips'>{chips}</div></div>")
    return out

def render_progress_board(rows, today, mobile):
    """수입진행상황: 요약 칩 + (PC) HTML 표 / (모바일) 카드. 착지가 여러 개면 착지별로 나눠서 보여준다."""
    n_ship = sum(1 for r in rows if r['kind'] == '선적예정')
    n_move = sum(1 for r in rows if r['kind'] == '운송중')
    n_wait = len(rows) - n_ship - n_move
    wait_chip = f"<span class='pb-chip pb-wait'>입고대기(ETA 경과) <b>{n_wait}</b></span>" if n_wait else ""
    units = {str(r['unit']).strip() for r in rows if pd.notna(r['unit']) and str(r['unit']).strip()}
    total = f"<span class='pb-chip'>총 수량 <b>{sum(r['qty'] for r in rows):,.0f}</b>{' ' + _html.escape(next(iter(units))) if len(units) == 1 else ''}</span>"
    try: dark = st.context.theme.type == 'dark'
    except Exception: dark = False
    st.markdown(PROGRESS_CSS + ("<style>.pb-wrap{--pb-bg:#0e1117}</style>" if dark else "") + f"<div class='pb-sum'><span class='pb-chip'>전체 <b>{len(rows)}</b>건</span>"
                f"<span class='pb-chip pb-ship'>선적예정 <b>{n_ship}</b></span><span class='pb-chip pb-move'>운송중 <b>{n_move}</b></span>{wait_chip}{total}</div>",
                unsafe_allow_html=True)
    dests = {str(r['dest']).strip() for r in rows if pd.notna(r['dest']) and str(r['dest']).strip()}
    render = progress_cards_html if mobile else progress_table_html
    if len(dests) > 1:
        for dest in sorted(dests) + ['']:
            part = [r for r in rows if (str(r['dest']).strip() if pd.notna(r['dest']) else '') == dest]
            if part:
                st.markdown(f"<div class='pb-dest'>📍 착지 : {_html.escape(dest) if dest else '미지정'} ({len(part)}건)</div>" + render(part, today),
                            unsafe_allow_html=True)
    else:
        st.markdown(render(rows, today), unsafe_allow_html=True)

def render_ledger_cards(df, page_key, on_select, page_size=20):
    """수입장부 모바일 카드뷰: 핵심 항목만 요약 + 상세/수정 버튼, '더 보기'로 페이지 확장"""
    shown = st.session_state.get(page_key, page_size)
    st.caption(f"총 {len(df)}건 중 {min(shown, len(df))}건 표시")
    page_df = df.head(shown)
    tmap = auto_transport_series(page_df, get_kst_today())
    for ridx, row in page_df.iterrows():
        label, cls = STATUS_LABEL.get(row.get('status'), ('-', ''))
        eta = pd.to_datetime(row.get('expected_date'), errors='coerce')
        eta_s = eta.strftime('%y/%m/%d') if pd.notna(eta) else '-'
        qty = f"{float(row['quantity']):,.0f}" if pd.notna(row.get('quantity')) else '-'
        pv = row.get('unit_price')
        cur = row.get('currency') if pd.notna(row.get('currency')) and str(row.get('currency')).strip() else 'USD'
        price = f"{cur} {float(pv):,.2f}" if pd.notna(pv) and float(pv) > 0 else '-'
        fr = row.get('freight')
        freight_html = f"<div><div class='k'>운임 (참고 · {_esc(row.get('trade_terms'))})</div>${float(fr):,.2f}</div>" if pd.notna(fr) and float(fr) > 0 else ""
        remain_s = f"{calc_remaining_qty(row):,.0f}"
        tri = " 🔺삼각" if pd.notna(row.get('tri_cnt')) and row.get('tri_cnt') > 0 else ""
        st.markdown(f"""
        <div class='m-card' style='margin-bottom:4px'>
          <div class='m-card-head'><b>{_esc(row.get('product_name'))} <span style='font-weight:400'>{_esc(row.get('size'), '')}</span>{tri}</b>
            <span class='status-badge {cls}' style='padding:2px 8px'>{label}</span></div>
          <div class='m-kv'>
            <div><div class='k'>CK번호</div>{_esc(row.get('ck_code'))}</div><div><div class='k'>수출자</div>{_esc(row.get('supplier'))}</div>
            <div><div class='k'>ETA</div>{eta_s}</div><div><div class='k'>수량 / 단가</div>{qty} / {price}</div>
            <div><div class='k'>통관잔량</div>{remain_s}</div><div><div class='k'>운송현황</div>{tmap.loc[ridx]}</div>
            <div><div class='k'>Invoice</div>{_esc(row.get('invoice_no'))}</div><div><div class='k'>착지</div>{_esc(row.get('destination'))}</div>{freight_html}
          </div>
        </div>""", unsafe_allow_html=True)
        if st.button("상세/수정", key=f"{page_key}_open_{row['id']}", use_container_width=True):
            on_select(row)
    if shown < len(df):
        if st.button(f"더 보기 (+{page_size})", key=f"{page_key}_more", use_container_width=True):
            st.session_state[page_key] = shown + page_size
            st.rerun()

def filter_by_keywords(df, kw, cols):
    """Invoice/관리번호 등 키워드 검색. 쉼표로 여러 개를 넣으면 하나라도 포함된 건을 보여준다(공백/대소문자 무시)."""
    # 공백/하이픈/슬래시/점 등 구분 기호는 무시하고 비교 (예: '2410001'로 'INV-24/10-001' 검색 가능)
    terms = [t for t in (re.sub(r'[\W_]+', '', t).lower() for t in str(kw or '').split(',')) if t]
    cols = [c for c in cols if c in df.columns]
    if not terms or not cols or df.empty: return df
    mask = pd.Series(False, index=df.index)
    for c in cols:
        norm = df[c].fillna('').astype(str).str.replace(r'[\W_]+', '', regex=True).str.lower()
        for t in terms:
            mask |= norm.str.contains(t, regex=False)
    return df[mask]

def render_search_filters(df, key_prefix):
    """업체(공급/수출자) / 품목 / 도착일(ETA) 기준 조회 필터 위젯을 그리고, 필터링된 df를 반환"""
    if df.empty: return df

    if IS_MOBILE:
        c1, c2 = st.columns(2)
        c3, c4 = st.columns(2)
    else:
        c1, c2, c3, c4 = st.columns(4)
    supplier_opts = ['전체']
    if 'supplier' in df.columns:
        supplier_opts += sorted([str(x) for x in df['supplier'].dropna().unique() if str(x).strip()])
    product_opts = ['전체']
    if 'product_name' in df.columns:
        product_opts += sorted([str(x) for x in df['product_name'].dropna().unique() if str(x).strip()])

    sel_supplier = c1.selectbox("업체", supplier_opts, key=f"{key_prefix}_supplier")
    sel_product = c2.selectbox("품목", product_opts, key=f"{key_prefix}_product")
    date_from = c3.date_input("도착일(부터)", value=None, key=f"{key_prefix}_date_from")
    date_to = c4.date_input("도착일(까지)", value=None, key=f"{key_prefix}_date_to")

    out = df
    if sel_supplier != '전체' and 'supplier' in out.columns:
        out = out[out['supplier'].astype(str) == sel_supplier]
    if sel_product != '전체' and 'product_name' in out.columns:
        out = out[out['product_name'].astype(str) == sel_product]
    if 'expected_date' in out.columns and (date_from or date_to):
        dcol = pd.to_datetime(out['expected_date'], errors='coerce').dt.date
        if date_from: out = out[dcol.notna() & (dcol >= date_from)]
        if date_to: out = out[dcol.notna() & (dcol <= date_to)]
    return out

# --- 엑셀 파싱 함수 (복원) ---
def parse_import_full_excel(df):
    """'수입' 탭(상세 장부) 구조의 엑셀/CSV 파일 파싱"""
    valid_data = []
    errors = []
    notices = []  # 신규 품목코드 자동 생성 등 참고용 안내 (에러 아님)

    p_df = get_products_df()

    keywords = ['CK', '관리번호', '품명', '수량', '단가', '글로벌', '두진', '입고일', 'ETA']
    
    def clean_str(s):
        return str(s).replace('\n', '').replace('\r', '').replace(' ', '').upper().strip()

    data_df = pd.DataFrame()
    header_row_idx = -1
    
    # 헤더 찾기 로직
    col_str = "".join([clean_str(c) for c in df.columns])
    score_cols = sum(1 for k in keywords if k in col_str)
    
    if score_cols >= 2 and (('CK' in col_str or '관리번호' in col_str) and '품명' in col_str):
        data_df = df
    else:
        if df.empty: return [], ["파일 내용이 없습니다."], []
        max_score = 0
        for i in range(min(20, len(df))):
            row_vals = [clean_str(x) for x in df.iloc[i].values if pd.notna(x)]
            row_str = "".join(row_vals)
            score = sum(1 for k in keywords if k in row_str)
            if score > max_score and score >= 2:
                max_score = score
                header_row_idx = i
                
        if header_row_idx != -1:
            df.columns = df.iloc[header_row_idx]
            data_df = df.iloc[header_row_idx+1:].reset_index(drop=True)
        else:
            return [], ["헤더를 찾을 수 없습니다."], []

    data_df.columns = [clean_str(c) for c in data_df.columns]
    cols = list(data_df.columns)
    
    def find_col(keywords):
        for c in cols:
            for k in keywords:
                if k.replace(" ", "").upper() in c: return c
        return None

    col_map = {
        'ck': find_col(['CK', '관리번호']), 'global': find_col(['글로벌']), 'doojin': find_col(['두진']),
        'agency': find_col(['대행']), 'agency_contract': find_col(['대행계약서']),
        'supplier': find_col(['수출자', '수입자']), 'origin': find_col(['원산지']), 'name': find_col(['품명']),
        'size': find_col(['사이즈']), 'packing': find_col(['Packing']), 'open_qty': find_col(['오픈수량']),
        'unit': find_col(['단위']), 'doc_qty': find_col(['서류수량']), 'box_qty': find_col(['박스수량']),
        'price': find_col(['단가']), 'open_amt': find_col(['오픈금액']), 'doc_amt': find_col(['서류금액']),
        'tt': find_col(['T/T']), 'bank': find_col(['은행']), 'usance': find_col(['Usance']), 'at_sight': find_col(['AtSight']),
        'open_date': find_col(['개설일']), 'lc_no': find_col(['LCNo', 'L/C']), 'inv_no': find_col(['Invoice']),
        'bl_no': find_col(['BLNo', 'B/L']), 'lg_no': find_col(['LG', 'L/G']), 'insurance': find_col(['보험']),
        'broker_date': find_col(['관세사']), 'etd': find_col(['ETD']), 'eta': find_col(['ETA']),
        'arrival_date': find_col(['입고일']), 'wh': find_col(['창고']), 'real_in_qty': find_col(['실입고']),
        'dest': find_col(['착지']), 'note': find_col(['비고']), 'doc_acc': find_col(['서류인수']),
        'acc_rate': find_col(['인수수수료율']), 'mat_date': find_col(['만기일']), 'ext_date': find_col(['연장만기일']),
        'acc_fee': find_col(['인수수수료']), 'dis_fee': find_col(['인수할인료']), 'pay_date': find_col(['결제일']),
        'pay_amt': find_col(['결제금액']), 'ex_rate': find_col(['환율']), 'balance': find_col(['잔액']), 'avg_ex': find_col(['평균환율']),
        'code': find_col(['품목코드']), 'trade_terms': find_col(['거래조건']), 'freight': find_col(['운임'])
    }
    
    if col_map['agency'] and '계약서' in str(col_map['agency']):
        col_map['agency'] = None
        for c in cols:
            if '대행' in c and '계약서' not in c: col_map['agency'] = c; break

    try:
        if col_map['price']:
            idx = cols.index(col_map['price'])
            col_map['unit2'] = cols[idx+1] if idx + 1 < len(cols) else None
        else: col_map['unit2'] = None
    except: col_map['unit2'] = None

    # 통관(최대 6건)/수입신고(최대 5건) 반복 컬럼은 매번 번호 표기가 달라(통관일자, 통관일자2, ...
    # 심지어 신고번호처럼 숫자가 어긋나는 경우도 있음) 키워드 매칭 대신 '통관일자' 앵커 위치 기준
    # 고정 폭(3칸씩 6세트 + 잔량)으로 잘라내고, 그 뒤를 신고정보(2칸씩)로 처리한다.
    def get_col_by_pos(i):
        return cols[i] if 0 <= i < len(cols) else None

    clearance_col_groups = []
    remaining_col = None
    declaration_col_groups = []
    try:
        clr_start = cols.index('통관일자')
        for i in range(6):
            base = clr_start + i * 3
            d_col, q_col, r_col = get_col_by_pos(base), get_col_by_pos(base + 1), get_col_by_pos(base + 2)
            if d_col is None: break
            clearance_col_groups.append((d_col, q_col, r_col))
        remaining_col = get_col_by_pos(clr_start + 18)
        decl_start = clr_start + 19
    except ValueError:
        remaining_col = find_col(['잔량'])
        decl_start = None

    transport_col = find_col(['운송현황'])
    if decl_start is not None:
        transport_idx = cols.index(transport_col) if transport_col in cols else len(cols)
        i = decl_start
        while i + 1 < transport_idx and len(declaration_col_groups) < 5:
            declaration_col_groups.append((cols[i], cols[i + 1]))
            i += 2

    for idx, row in data_df.iterrows():
        if not col_map['name']: continue
        name_val = str(row.get(col_map['name'], '')).strip()
        if not name_val or name_val.lower() == 'nan': continue

        origin_col, size_col = col_map.get('origin'), col_map.get('size')
        origin_val = _cell(row.get(origin_col)) if origin_col else ''
        size_val = _cell(row.get(size_col)) if size_col else ''

        sup_col, pack_col, code_col = col_map.get('supplier'), col_map.get('packing'), col_map.get('code')
        supplier_val = _cell(row.get(sup_col)) if sup_col else ''
        packing_val = _cell(row.get(pack_col)) if pack_col else ''

        if code_col:
            # '품목코드' 열이 있으면(수출자+품명+원산지+사이즈+Packing 조합으로 미리 매핑된 파일) 그 코드로만 품목을 찾는다.
            # 코드가 비었거나 DB에 없는 건은 자동 보정하지 않고 에러로 남긴다. 단, '신규-n' 임시코드는 품목을 생성한다.
            code_val = re.sub(r'\.0$', '', _cell(row.get(code_col)))
            if not code_val:
                errors.append(f"[행 {idx+2}] 품목코드 없음 → 반영 제외: '{name_val}' / {origin_val} / {size_val} / {packing_val}")
                continue
            hit = p_df[p_df['품목코드'].astype(str).str.strip() == code_val] if not p_df.empty else p_df
            if not hit.empty:
                pid = hit.iloc[0]['ID']
                if _norm_key(hit.iloc[0]['품목명']) != _norm_key(name_val):
                    notices.append(f"[행 {idx+2}] ⚠️ 품명 상이(참고): 장부 '{name_val}' ↔ DB '{hit.iloc[0]['품목명']}' (코드 {code_val})")
            elif code_val.startswith('신규-'):
                ok_np, err_np = register_product_with_code(code_val, name_val, origin_val, size_val)
                if not ok_np:
                    errors.append(f"[행 {idx+2}] 임시코드 {code_val} 품목 생성 실패: {err_np}")
                    continue
                p_df = get_products_df()
                hit = p_df[p_df['품목코드'].astype(str).str.strip() == code_val]
                pid = hit.iloc[0]['ID'] if not hit.empty else None
                notices.append(f"[행 {idx+2}] 🆕 임시 품목 생성: {code_val} = '{name_val}' / {origin_val} / {size_val} / {packing_val}")
            else:
                errors.append(f"[행 {idx+2}] DB에 없는 품목코드 {code_val} → 반영 제외: '{name_val}' / {origin_val} / {size_val} / {packing_val}")
                continue
        else:
            # 품목코드 열이 없으면 조합표(수출자+품명+원산지+사이즈+Packing) → 품명+원산지+사이즈 순으로 매칭.
            # 후보가 여러 개면 임의로 고르지 않고 에러로 남긴다. 일치하는 것이 전혀 없으면 임시 코드를 자동 생성한다.
            p_row, how, cands = resolve_product_full(p_df, supplier_val, name_val, origin_val, size_val, packing_val)
            if p_row is not None:
                pid = p_row['ID']
            elif how == 'ambiguous':
                errors.append(f"[행 {idx+2}] 코드 후보 {len(cands)}개 → 반영 제외(조합표에 없는 수출자/Packing 조합): '{name_val}' / {origin_val} / {size_val} / {packing_val}")
                continue
            elif how == 'map_missing':
                errors.append(f"[행 {idx+2}] 조합표의 품목코드가 DB에 없음 → 반영 제외: '{name_val}' / {packing_val}")
                continue
            else:
                variants = get_product_variants(p_df, name_val)
                inherit_cat = str(variants.iloc[0]['카테고리']) if not variants.empty and pd.notna(variants.iloc[0]['카테고리']) else None
                inherit_unit = str(variants.iloc[0]['단위']) if not variants.empty and pd.notna(variants.iloc[0]['단위']) else None
                ok_np, new_code, err_np = register_product_variant(name_val, origin_val, size_val, inherit_cat, inherit_unit)
                if not ok_np:
                    errors.append(f"[행 {idx+2}] 신규 품목코드 생성 실패: '{name_val}' - {err_np}")
                    continue
                p_df = get_products_df()
                new_row = p_df[p_df['품목코드'] == new_code]
                pid = new_row.iloc[0]['ID'] if not new_row.empty else None
                notices.append(f"[행 {idx+2}] 🆕 신규 품목코드 자동 생성: '{name_val}' / 원산지='{origin_val}' / 사이즈='{size_val}' → {new_code}")

        try:
            def get_val(key, parser=str):
                col = col_map.get(key)
                return parser(row.get(col)) if col else (0.0 if parser == safe_float_parse else None)

            # 연도 없는 'M/D' 날짜의 연도 추정 기준일: ETA -> 실입고일 -> 오늘
            base_str = get_val('eta', safe_date_parse) or get_val('arrival_date', safe_date_parse)
            base_dt = datetime.strptime(base_str, '%Y-%m-%d').date() if base_str else get_kst_today()
            d_before = lambda v: parse_md_date(v, base_dt, 'before')
            d_after = lambda v: parse_md_date(v, base_dt, 'after')

            clearance_list = []
            for d_col, q_col, r_col in clearance_col_groups:
                d_val = d_after(row.get(d_col)) if d_col else None
                q_val = safe_float_parse(row.get(q_col)) if q_col else 0.0
                r_val = safe_float_parse(row.get(r_col)) if r_col else 0.0
                if d_val or q_val: clearance_list.append({"date": d_val, "qty": q_val, "rate": r_val})

            declaration_list = []
            for d_col, n_col in declaration_col_groups:
                d_val = d_after(row.get(d_col)) if d_col else None
                n_raw = row.get(n_col) if n_col else None
                n_val = str(n_raw).strip() if pd.notna(n_raw) else ''
                if d_val or n_val: declaration_list.append({"date": d_val, "no": n_val})

            data = {
                'product_id': pid, 'ck_code': get_val('ck'),
                'global_code': get_val('global'), 'doojin_code': get_val('doojin'),
                'agency': get_val('agency'), 'agency_contract': get_val('agency_contract'),
                'supplier': get_val('supplier'), 'origin': get_val('origin'),
                'size': get_val('size'), 'packing': get_val('packing'),
                'open_qty': get_val('open_qty', safe_float_parse),
                'quantity': get_val('open_qty', safe_float_parse),
                'doc_qty': get_val('doc_qty', safe_float_parse),
                'box_qty': get_val('box_qty', safe_float_parse),
                'unit2': get_val('unit2'),
                'unit': str(get_val('unit')).strip(),
                'unit_price': get_val('price', safe_float_parse),
                'open_amount': get_val('open_amt', safe_float_parse),
                'doc_amount': get_val('doc_amt', safe_float_parse),
                'tt_check': get_val('tt'), 'bank': get_val('bank'),
                'usance': get_val('usance'), 'at_sight': get_val('at_sight'),
                'open_date': get_val('open_date', d_before),
                'lc_no': get_val('lc_no'), 'invoice_no': get_val('inv_no'),
                'bl_no': get_val('bl_no'), 'lg_no': get_val('lg_no'), 'insurance': get_val('insurance'),
                'customs_broker_date': get_val('broker_date', safe_date_parse),
                'etd': get_val('etd', safe_date_parse),
                'expected_date': get_val('eta', safe_date_parse) or get_val('arrival_date', safe_date_parse) or get_kst_today(),
                'arrival_date': get_val('arrival_date', safe_date_parse),
                'warehouse': get_val('wh'), 
                'actual_in_qty': get_val('real_in_qty', safe_float_parse),
                'destination': get_val('dest'), 'note': get_val('note'),
                'doc_acceptance': get_val('doc_acc', safe_date_parse),
                'acceptance_rate': get_val('acc_rate', safe_float_parse),
                'maturity_date': get_val('mat_date', safe_date_parse),
                'ext_maturity_date': get_val('ext_date', safe_date_parse),
                'acceptance_fee': get_val('acc_fee', safe_float_parse),
                'discount_fee': get_val('dis_fee', safe_float_parse),
                'payment_date': get_val('pay_date', d_after),
                'payment_amount': get_val('pay_amt', safe_float_parse),
                'exchange_rate': get_val('ex_rate', safe_float_parse),
                'balance': get_val('balance', safe_float_parse),
                'avg_exchange_rate': get_val('avg_ex', safe_float_parse),
                'remaining_qty': safe_float_parse(row.get(remaining_col)) if remaining_col else 0.0,
                'transport_status': str(row.get(transport_col)).strip() if transport_col and pd.notna(row.get(transport_col)) else None,
                'clearance_info': clearance_list,
                'declaration_info': declaration_list,
                'trade_terms': get_val('trade_terms'),
                'freight': get_val('freight', safe_float_parse),
                # 입고일이 있는 건은 입고완료로 이관하되 재고는 만들지 않는다(과거 장부 이관 시 재고 중복/입고예정 오표시 방지).
                # 입고일이 없는 건만 PENDING(→ 재고장 '입고예정'에 표시)
                'status': 'ARRIVED' if get_val('arrival_date', safe_date_parse) else 'PENDING',
                'no_stock_sync': True,
                'eta_tbd': not get_val('eta', safe_date_parse)
            }
            valid_data.append(data)
        except Exception as e:
            errors.append(f"[행 {idx+2}] 파싱 오류: {str(e)}")
            
    return valid_data, errors, notices

# ==========================================
# 1-1. 로그인 게이트
# ==========================================
if 'logged_in' not in st.session_state:
    st.session_state['logged_in'] = False

# 새로고침해도 로그인 유지 (URL의 세션 토큰으로 복원)
if not st.session_state['logged_in']:
    _token = st.query_params.get("isession")
    if _token:
        _restored = try_restore_import_session(_token)
        if _restored:
            st.session_state['logged_in'] = True
            st.session_state['import_user'] = _restored

if not st.session_state['logged_in']:
    st.title("🚢 수입/수출 통합 관리 시스템")
    st.markdown("### 🔐 로그인")
    st.caption("재고장과 동일한 사번/이름을 사용합니다. 접근 권한이 없는 계정은 관리자에게 문의하세요.")
    with st.form("import_login_form"):
        c1, c2 = st.columns(2)
        in_id = c1.text_input("사번")
        in_name = c2.text_input("이름")
        if st.form_submit_button("로그인", type="primary", use_container_width=True):
            user, err = check_import_login(in_id, in_name)
            if user:
                token = start_import_session(user['user_id'])
                st.session_state['logged_in'] = True
                st.session_state['import_user'] = user
                st.query_params['isession'] = token
                st.rerun()
            else:
                st.error(err)
    st.stop()

with st.sidebar:
    st.success(f"👤 {st.session_state['import_user']['name']}님")
    if st.button("🚪 로그아웃", use_container_width=True):
        clear_import_session(st.session_state['import_user']['user_id'])
        st.session_state['logged_in'] = False
        st.session_state['import_user'] = None
        st.query_params.clear()
        st.rerun()

# ==========================================
# 2. 메인 UI 구성 (st.radio로 탭 대체 - Key 기반)
# ==========================================

st.title("🚢 수입/수출 통합 관리 시스템")

# 탭 메뉴 정의
MENU_OPTIONS = [
    "수입진행상황",
    "수입장부 (상세)",
    "수출",
    "삼각무역",
    "수입 등록/관리",
    "품목 관리"
]

# [핵심] 네비게이션 상태 분리 (active_tab: 논리적 탭 / nav_pills: 위젯 키)
if 'active_tab' not in st.session_state:
    st.session_state['active_tab'] = MENU_OPTIONS[0]

# 탭 변경 콜백 (위젯 -> 상태 동기화). 선택된 알약을 다시 눌러 해제(None)해도 현재 탭을 유지한다.
def on_tab_change():
    v = st.session_state.get('nav_pills')
    if v in MENU_OPTIONS:
        st.session_state['active_tab'] = v

# 다른 탭에서 프로그램으로 이동 요청이 온 경우(예: 장부에서 행 선택): 위젯 생성 전에 선택값까지 함께 바꾼다.
if 'nav_goto' in st.session_state:
    _goto = st.session_state.pop('nav_goto')
    if _goto in MENU_OPTIONS:
        st.session_state['active_tab'] = _goto
        st.session_state['nav_pills'] = _goto
        request_scroll_top()
if st.session_state['active_tab'] not in MENU_OPTIONS:
    st.session_state['active_tab'] = MENU_OPTIONS[0]
if st.session_state.get('nav_pills') not in MENU_OPTIONS:   # 최초 진입 또는 선택 해제(None) 시 현재 탭으로 복원
    st.session_state['nav_pills'] = st.session_state['active_tab']

# [중요] 데이터프레임 선택 초기화용 키
if 'df_key_tracker' not in st.session_state:
    st.session_state['df_key_tracker'] = 0

# 네비게이션 (알약 버튼)
st.pills(
    "메뉴 이동",
    MENU_OPTIONS,
    selection_mode="single",
    label_visibility="collapsed",
    key="nav_pills",
    on_change=on_tab_change,
)

apply_scroll_top()

# 실제 뷰는 논리적 상태(active_tab)를 따름
selected_tab = st.session_state['active_tab']

# --- TAB 1: 수입진행상황 ---
if selected_tab == MENU_OPTIONS[0]:
    st.markdown("### 수입 진행 현황판")
    st.caption("아직 도착 처리되지 않은 건을 표시합니다. ETA가 지났는데 입고가 입력되지 않은 건은 '입고대기'로 경과일과 함께 남고, "
               "입고(실 입고일/수량)를 입력하면 도착으로 바뀌어 빠집니다. 도착 / 취소 건은 제외됩니다. "
               "(ETD가 오늘 이전이면 운송중, 이후면 선적예정)")

    df = get_schedule_data('import_schedules', 'ALL')
    today = get_kst_today()
    cand = df[progress_candidate_mask(df, today)] if not df.empty else df

    if cand.empty:
        st.info("선적예정 또는 운송중인 수입 건이 없습니다.")
    else:
        with st.expander("🔍 조회 필터 (업체 / 품목 / 도착일)"):
            cand = render_search_filters(cand, "dash")

        if cand.empty:
            st.warning("조회 조건에 맞는 데이터가 없습니다.")
        else:
            render_progress_board(build_progress_rows(cand, today), today, IS_MOBILE)

# --- TAB 2: 수입장부 (상세) ---
elif selected_tab == MENU_OPTIONS[1]:
    st.markdown("### 📒 수입장부 상세 내역")
    st.info("💡 " + ("'상세/수정'을 누르면" if IS_MOBILE else "행을 클릭하면") + " 해당 건의 수정(등록/관리) 페이지로 이동합니다.")
    
    df_ledger = get_schedule_data('import_schedules', 'ALL')

    if not df_ledger.empty:
        kc1, kc2 = st.columns(2)
        inv_kw = kc1.text_input("🔍 Invoice 검색", key="ledger_inv_kw",
                                placeholder="Invoice No. (일부만 입력 · -, / 등 기호 무시 · 여러 개는 쉼표로 구분)")
        ck_kw = kc2.text_input("🔍 관리번호 검색", key="ledger_ck_kw",
                               placeholder="CK·글로벌·두진 번호 (일부만 입력 · 여러 개는 쉼표로 구분)")
        with st.expander("🔍 조회 필터 (업체 / 품목 / 도착일)", expanded=not IS_MOBILE):
            df_ledger = render_search_filters(df_ledger, "ledger")
        df_ledger = filter_by_keywords(df_ledger, inv_kw, ['invoice_no'])
        df_ledger = filter_by_keywords(df_ledger, ck_kw, ['ck_code', 'global_code', 'doojin_code'])
        if str(inv_kw or '').strip() or str(ck_kw or '').strip():
            st.caption(f"검색 결과 {len(df_ledger)}건")

        # ETD 최신순 정렬 (ETD 없는 건은 맨 뒤, 같은 ETD는 최근 등록 순)
        df_ledger = (df_ledger.assign(_etd_sort=pd.to_datetime(df_ledger['etd'], errors='coerce'))
                     .sort_values(['_etd_sort', 'id'], ascending=[False, False], na_position='last')
                     .drop(columns='_etd_sort'))

        if df_ledger.empty:
            st.warning("조회 조건에 맞는 데이터가 없습니다.")
            st.stop()

        if 'tri_cnt' in df_ledger.columns:
            df_ledger.insert(0, '구분', df_ledger['tri_cnt'].apply(lambda x: '삼각' if x > 0 else ''))

        # [수정] 동적 키 사용 (선택 상태 초기화용)
        dynamic_key = f"ledger_df_{st.session_state['df_key_tracker']}"

        if IS_MOBILE:
            def _open_from_ledger(row):
                r = row.to_dict()
                st.session_state['edit_mode'] = 'edit'
                st.session_state['selected_data'] = r
                st.session_state['clearance_list'] = parse_json_field(r.get('clearance_info'))
                st.session_state['declaration_list'] = parse_json_field(r.get('declaration_info'))
                st.session_state['m_show_form'] = True
                request_scroll_top()
                st.session_state['nav_goto'] = MENU_OPTIONS[4]
                st.rerun()
            render_ledger_cards(df_ledger, "ledger_m_shown", _open_from_ledger)
            st.stop()

        # 표시 순서/이름만 정하고, 행 선택 시 수정 화면에는 전체 컬럼 값을 그대로 넘긴다
        LEDGER_VIEW = [
            ('ck_code', 'CK 관리번호', 'text'), ('global_code', '글로벌', 'text'), ('doojin_code', '두진', 'text'),
            ('agency', '대행', 'text'), ('agency_contract', '대행계약서', 'text'), ('invoice_no', 'Invoice', 'text'), ('supplier', '수출자(수입자)', 'text'),
            ('origin', '원산지', 'text'), ('product_name', '품명', 'text'), ('size', '사이즈', 'text'), ('packing', 'Packing', 'text'),
            ('quantity', '오픈수량', '%.0f'), ('remain_qty', '통관잔량', '%.0f'), ('unit', '단위', 'text'), ('doc_qty', '서류수량', '%.0f'), ('box_qty', '박스수량', '%.0f'),
            ('unit_price', '단가', '%.2f'), ('currency', '통화', 'text'), ('unit2', '단가단위', 'text'), ('open_amount', '오픈금액', '%.2f'), ('doc_amount', '서류금액', '%.2f'),
            ('status_kr', '상태', 'text'), ('transport_auto', '운송현황', 'text'), ('구분', '삼각', 'text'),
            ('etd', 'ETD', 'date'), ('expected_date', 'ETA', 'date'), ('arrival_date', '입고일', 'date'),
        ]
        df_ledger = df_ledger.assign(status_kr=df_ledger['status'].map({k: v[0] for k, v in STATUS_LABEL.items()}).fillna(df_ledger['status']),
                                     transport_auto=auto_transport_series(df_ledger, get_kst_today()))
        if 'currency' in df_ledger.columns:
            df_ledger = df_ledger.assign(currency=df_ledger['currency'].fillna('USD'))
        df_ledger = df_ledger.assign(remain_qty=calc_remaining_series(df_ledger))
        ledger_view = [v for v in LEDGER_VIEW if v[0] in df_ledger.columns]
        ledger_cfg = {c: (st.column_config.TextColumn(lbl) if fmt == 'text'
                          else st.column_config.DateColumn(lbl, format="YYYY-MM-DD") if fmt == 'date'
                          else st.column_config.NumberColumn(lbl, format=fmt))
                      for c, lbl, fmt in ledger_view}

        # 화면에 보이는 컬럼만 브라우저로 전송 (JSON 등 무거운 컬럼 제외). 행 순서는 df_ledger와 동일해 선택 인덱스가 그대로 맞는다.
        event = st.dataframe(
            df_ledger[[c for c, _, _ in ledger_view]],
            column_order=[c for c, _, _ in ledger_view],
            column_config=ledger_cfg,
            use_container_width=True,
            height=600,
            hide_index=True,
            on_select="rerun",
            selection_mode="single-row",
            key=dynamic_key
        )

        if len(event.selection.rows) > 0:
            selected_idx = event.selection.rows[0]
            selected_row = df_ledger.iloc[selected_idx].to_dict()
            
            st.session_state['edit_mode'] = 'edit'
            st.session_state['selected_data'] = selected_row
            st.session_state['clearance_list'] = parse_json_field(selected_row.get('clearance_info'))
            st.session_state['declaration_list'] = parse_json_field(selected_row.get('declaration_info'))

            # [핵심 수정] 상태 변수를 변경하고 리런하여 라디오 버튼 인덱스 재계산 유도
            st.session_state['nav_goto'] = MENU_OPTIONS[4]  # 수입 등록/관리 (메뉴 라디오 선택값도 함께 이동)
            st.session_state['df_key_tracker'] += 1
            st.rerun()
            
    else: st.info("데이터가 없습니다.")

# --- TAB 3: 수출 (Export) ---
elif selected_tab == MENU_OPTIONS[2]:
    st.markdown("### 📤 수출 장부")
    st.info("💡 " + ("'상세/수정'을 누르면" if IS_MOBILE else "행을 클릭하면") + " 해당 건을 항목별 입력창에서 수정할 수 있습니다. 신규 건은 [신규 수출 등록] 버튼으로 등록하세요. "
            "'바이어(수입자)' 칸에는 바이어 정보를 입력하면 됩니다.")

    df_export = get_schedule_data('export_schedules', 'ALL')

    def _xt(v): return '' if v is None or (not isinstance(v, str) and pd.isna(v)) else str(v)
    def _xn(v):
        try: return 0.0 if v is None or pd.isna(v) else float(v)
        except (TypeError, ValueError): return 0.0
    def _export_close():
        st.session_state['export_mode'] = None
        st.session_state['export_ver'] = st.session_state.get('export_ver', 0) + 1

    export_mode = st.session_state.get('export_mode')      # None / 'new' / 수정 중인 id
    export_ver = st.session_state.get('export_ver', 0)

    if export_mode is None:
        if st.button("➕ 신규 수출 등록", type="primary"):
            st.session_state['export_mode'] = 'new'
            st.rerun()
    else:
        xd = {}
        if export_mode != 'new':
            hit = df_export[df_export['id'] == export_mode] if not df_export.empty else df_export
            if hit.empty:
                _export_close()
                st.rerun()
            xd = hit.iloc[0].to_dict()
        kx = f"{export_ver}_{export_mode}"
        with st.container(border=True):
            st.subheader("📝 수출 건 수정" if xd else "📝 신규 수출 등록")
            # 품목 선택은 폼 밖에 둬서 선택 즉시 원산지/사이즈 기본값이 바뀌게 한다
            ex_p_df = get_products_df()
            ex_labels = {None: '(미지정)'}
            if not ex_p_df.empty:
                for _, pr in ex_p_df.iterrows():
                    ex_labels[pr['ID']] = " · ".join(str(x) for x in (pr['품목코드'], pr['품목명'], pr['원산지'] if pd.notna(pr['원산지']) else '-', pr['사이즈'] if pd.notna(pr['사이즈']) else '-'))
            cur_pid = xd.get('product_id')
            cur_pid = None if cur_pid is None or pd.isna(cur_pid) else int(cur_pid)
            if cur_pid is not None and cur_pid not in ex_labels: ex_labels[cur_pid] = f"(비활성/삭제된 품목 #{cur_pid})"
            ex_keys = list(ex_labels)
            ex_pid = st.selectbox("품목 (코드 · 품명 · 원산지 · 사이즈, 입력하여 검색)", ex_keys, index=ex_keys.index(cur_pid) if cur_pid in ex_keys else 0,
                                  format_func=ex_labels.get, key=f"ex_pid_{kx}")
            ex_row = ex_p_df[ex_p_df['ID'] == ex_pid].iloc[0] if ex_pid is not None and not ex_p_df.empty and (ex_p_df['ID'] == ex_pid).any() else None
            same_prod = xd and ex_pid == cur_pid          # 저장된 품목 그대로면 저장된 값을, 품목을 바꾸면 그 품목의 기본값을 보여준다
            ex_origin_def = _xt(xd.get('origin')) if same_prod else (_xt(ex_row['원산지']) if ex_row is not None else '')
            ex_size_def = _xt(xd.get('size')) if same_prod else (_xt(ex_row['사이즈']) if ex_row is not None else '')
            ex_unit_def = _xt(xd.get('unit')) if same_prod else (_xt(ex_row['단위']) if ex_row is not None else '')

            with st.form(f"export_form_{kx}", clear_on_submit=False):
                st.markdown("<div class='form-header'>기본 정보</div>", unsafe_allow_html=True)
                c1, c2, c3 = st.columns(3)
                x_ck = c1.text_input("CK 관리번호", value=_xt(xd.get('ck_code')))
                x_global = c2.text_input("글로벌 번호", value=_xt(xd.get('global_code')))
                x_doojin = c3.text_input("두진 번호", value=_xt(xd.get('doojin_code')))
                c1, c2, c3 = st.columns(3)
                x_supplier = c1.text_input("바이어(수입자)", value=_xt(xd.get('supplier')))
                x_origin = c2.text_input("원산지", value=ex_origin_def, key=f"ex_origin_{kx}_{ex_pid}")
                x_size = c3.text_input("사이즈", value=ex_size_def, key=f"ex_size_{kx}_{ex_pid}")

                st.markdown("<div class='form-header'>수량 및 금액</div>", unsafe_allow_html=True)
                c1, c2, c3, c4 = st.columns(4)
                x_packing = c1.text_input("Packing", value=_xt(xd.get('packing')))
                x_qty = c2.number_input("수량", value=_xn(xd.get('quantity')))
                x_unit = c3.text_input("수량 단위", value=ex_unit_def, key=f"ex_unit_{kx}_{ex_pid}", placeholder="CTN")
                x_price = c4.number_input("단가 (USD)", value=_xn(xd.get('unit_price')), step=0.01, format="%.2f")
                c1, c2 = st.columns(2)
                x_unit2 = c1.text_input("단가 단위", value=_xt(xd.get('unit2')) or "kg")
                x_amount = c2.number_input("오픈 금액", value=_xn(xd.get('open_amount')))

                st.markdown("<div class='form-header'>결제 / 서류</div>", unsafe_allow_html=True)
                c1, c2, c3 = st.columns(3)
                x_tt = c1.text_input("T/T 여부", value=_xt(xd.get('tt_check')))
                x_bank = c2.text_input("은행", value=_xt(xd.get('bank')))
                x_lc = c3.text_input("L/C No.", value=_xt(xd.get('lc_no')))
                c1, c2 = st.columns(2)
                x_inv = c1.text_input("Invoice No.", value=_xt(xd.get('invoice_no')))
                x_bl = c2.text_input("B/L No.", value=_xt(xd.get('bl_no')))

                st.markdown("<div class='form-header'>일정 및 상태</div>", unsafe_allow_html=True)
                c1, c2, c3 = st.columns(3)
                x_etd = c1.date_input("ETD (출항)", value=_to_date(xd.get('etd')))
                x_eta = c2.date_input("ETA (도착 예정일)", value=_to_date(xd.get('expected_date')))
                status_opts = ["PENDING", "ARRIVED", "CANCELED"]
                cur_status = xd.get('status') if xd.get('status') in status_opts else "PENDING"
                x_status = c3.selectbox("상태", status_opts, index=status_opts.index(cur_status))
                x_note = st.text_area("비고 / 메모", value=_xt(xd.get('note')), height=80)

                sc1, sc2, sc3 = st.columns([4, 1, 1]) if xd else (*st.columns([4, 1]), None)
                submitted = sc1.form_submit_button("💾 수출 건 저장", type="primary", use_container_width=True)
                cancelled = sc2.form_submit_button("취소", use_container_width=True)
                deleted = sc3.form_submit_button("🗑️ 삭제", use_container_width=True) if sc3 is not None else False

            if cancelled:
                _export_close()
                st.rerun()
            if deleted:
                ok, msg = delete_schedule(xd['id'], 'export_schedules')
                if ok:
                    _export_close()
                    st.toast("수출 건이 삭제되었습니다.")
                    st.rerun()
                else:
                    st.error(f"삭제 실패: {msg}")
            if submitted:
                ok, msg = save_schedule({
                    'product_id': ex_pid, 'ck_code': x_ck, 'global_code': x_global, 'doojin_code': x_doojin,
                    'supplier': x_supplier, 'origin': x_origin, 'size': x_size, 'packing': x_packing,
                    'quantity': x_qty, 'open_qty': x_qty, 'unit': x_unit, 'unit_price': x_price, 'unit2': x_unit2,
                    'open_amount': x_amount, 'tt_check': x_tt, 'bank': x_bank, 'lc_no': x_lc,
                    'invoice_no': x_inv, 'bl_no': x_bl, 'etd': x_etd, 'expected_date': x_eta,
                    'status': x_status, 'note': x_note,
                }, xd.get('id') if xd else None, 'export_schedules')
                if ok:
                    _export_close()
                    st.toast("수출 건이 수정되었습니다." if xd else "수출 건이 등록되었습니다.")
                    st.rerun()
                else:
                    st.error(f"저장 실패: {msg}")

    if not df_export.empty:
        kw_ex = st.text_input("🔍 검색 (CK, 품명, 바이어, Invoice 등)", key="export_search")
        view_ex = df_export[keyword_mask(df_export, kw_ex)] if str(kw_ex or '').strip() else df_export

        EXPORT_VIEW = [
            ('ck_code', 'CK 관리번호', 'text'), ('global_code', '글로벌', 'text'), ('doojin_code', '두진', 'text'),
            ('supplier', '바이어(수입자)', 'text'), ('origin', '원산지', 'text'), ('product_name', '품명', 'text'),
            ('size', '사이즈', 'text'), ('packing', 'Packing', 'text'), ('quantity', '수량', '%.0f'), ('unit', '단위', 'text'),
            ('unit_price', '단가(USD)', '%.2f'), ('open_amount', '오픈금액', '%.2f'), ('invoice_no', 'Invoice', 'text'),
            ('bl_no', 'B/L', 'text'), ('etd', 'ETD', 'date'), ('expected_date', 'ETA', 'date'), ('status_kr', '상태', 'text'),
            ('note', '비고', 'text'),
        ]
        view_ex = view_ex.assign(status_kr=view_ex['status'].map({k: v[0] for k, v in STATUS_LABEL.items()}).fillna(view_ex['status']))
        ex_view = [v for v in EXPORT_VIEW if v[0] in view_ex.columns]
        if IS_MOBILE:
            ex_view = [v for v in ex_view if v[0] in ('supplier', 'product_name', 'size', 'quantity', 'expected_date', 'status_kr')]
        ex_cfg = {c: (st.column_config.TextColumn(lbl) if fmt == 'text'
                      else st.column_config.DateColumn(lbl, format="YYYY-MM-DD") if fmt == 'date'
                      else st.column_config.NumberColumn(lbl, format=fmt)) for c, lbl, fmt in ex_view}
        st.caption(f"총 {len(view_ex)}건")
        ex_event = st.dataframe(
            view_ex[[c for c, _, _ in ex_view]], column_config=ex_cfg, hide_index=True, use_container_width=True,
            height=500, on_select="rerun", selection_mode="single-row", key=f"export_df_{export_ver}",
        )
        if ex_event.selection.rows:
            st.session_state['export_mode'] = int(view_ex.iloc[ex_event.selection.rows[0]]['id'])
            st.session_state['export_ver'] = export_ver + 1
            request_scroll_top()
            st.rerun()
    else: st.warning("등록된 수출 건이 없습니다.")

# --- TAB 4: 삼각무역 (Triangular) - Tag Management ---
elif selected_tab == MENU_OPTIONS[3]:
    st.markdown("### 📐 삼각무역 (부가 정보 관리)")
    st.markdown("기존 수입 건에 **삼각무역 관련 부가 정보(Tag)**를 연결하여 관리합니다. (건당 여러 개의 부가 정보 등록 가능)")

    with st.expander("📋 전체 삼각무역 등록 현황 (조회)", expanded=False):
        all_tri_df = get_all_triangular_trades()
        if all_tri_df.empty:
            st.info("등록된 삼각무역 정보가 없습니다.")
        else:
            search_tri = st.text_input("🔍 검색 (CK, 품명, 수입자 등)", key="tri_overview_search")
            view_df = all_tri_df
            if search_tri:
                view_df = view_df[keyword_mask(view_df, search_tri)]
            st.caption("💡 행을 클릭하면 아래 수정 화면으로 이동합니다.")
            tri_ev = st.dataframe(view_df, use_container_width=True, hide_index=True, on_select="rerun",
                                  selection_mode="single-row", key=f"tri_overview_df_{st.session_state.get('tri_ov_ver', 0)}")
            if tri_ev.selection.rows:
                pick = view_df.iloc[tri_ev.selection.rows[0]]
                st.session_state['tri_selected_imp_id'] = int(pick['수입ID'])
                st.session_state['tri_edit_id'] = int(pick['ID'])
                st.session_state['tri_form_ver'] = st.session_state.get('tri_form_ver', 0) + 1
                st.session_state['tri_ov_ver'] = st.session_state.get('tri_ov_ver', 0) + 1
                st.rerun()

    col_sel, col_detail = st.columns([1, 2])

    with col_sel:
        st.markdown("#### 1. 대상 수입 건 선택")
        imp_df = get_schedule_data('import_schedules', 'ALL')
        if imp_df.empty:
            st.warning("등록된 수입 건이 없습니다.")
            selected_imp_id = None
        else:
            imp_labels = {i: f"[{ck or 'NO-CK'}] {pn}" for i, ck, pn in zip(imp_df['id'], imp_df['ck_code'], imp_df['product_name'])}
            selected_imp_id = st.selectbox(
                "수입 건 목록", list(imp_labels), format_func=imp_labels.get,
                key="tri_selected_imp_id", on_change=lambda: st.session_state.update({'tri_edit_id': 'NEW'})
            )

    with col_detail:
        if selected_imp_id:
            target_row = imp_df[imp_df['id'] == selected_imp_id].iloc[0].to_dict()

            st.markdown("#### 2. 선택된 수입 건 정보 (참고용)")
            c1, c2, c3 = st.columns(3)
            c1.info(f"**CK관리번호**: {target_row.get('ck_code') or '-'}")
            c2.info(f"**원산지**: {target_row.get('origin') or '-'}")
            c3.info(f"**품명**: {target_row.get('product_name')}")

            # 이 수입 건에 연결된 삼각무역 태그 목록 (여러 건 가능)
            tri_df = get_triangular_trades(selected_imp_id)

            if 'tri_edit_id' not in st.session_state: st.session_state['tri_edit_id'] = 'NEW'

            def _tri_pay_summary(r):
                pays = [x for x in parse_json_field(r.get('payments')) if isinstance(x, dict)]
                if not pays:
                    amt = r.get('payment_amount')
                    return "결제 -" if pd.isna(amt) or not float(amt or 0) else f"결제 {float(amt):,.2f}"
                return f"결제 {len(pays)}회 · 합계 {sum(float(x.get('amount') or 0) for x in pays):,.2f}"

            if not tri_df.empty:
                st.markdown("#### 3. 등록된 부가 정보 목록")
                for _, trow in tri_df.iterrows():
                    editing = st.session_state['tri_edit_id'] == trow['id']
                    with st.container(border=True):
                        cc1, cc2, cc3 = st.columns([3, 1, 1])
                        memo = str(trow.get('note') or '').strip()
                        cc1.markdown(f"{'✏️ ' if editing else ''}**수입자:** {trow.get('importer') or '-'} | **Invoice:** {trow.get('invoice_no') or '-'} | **ETA:** {trow.get('eta') or '-'}  \n"
                                     f"{_tri_pay_summary(trow)}" + (f" | 📝 {memo}" if memo else ""))
                        if cc2.button("수정", key=f"tri_edit_{trow['id']}", use_container_width=True):
                            st.session_state['tri_edit_id'] = trow['id']
                            st.session_state['tri_form_ver'] = st.session_state.get('tri_form_ver', 0) + 1
                            st.rerun()
                        if cc3.button("삭제", key=f"tri_del_{trow['id']}", use_container_width=True):
                            ok, msg = delete_triangular_trade(trow['id'])
                            if ok:
                                st.session_state['tri_edit_id'] = 'NEW'
                                st.session_state['tri_form_ver'] = st.session_state.get('tri_form_ver', 0) + 1
                                st.rerun()
                            else: st.error(msg)
                if st.button("➕ 새 부가 정보 추가", use_container_width=True):
                    st.session_state['tri_edit_id'] = 'NEW'
                    st.session_state['tri_form_ver'] = st.session_state.get('tri_form_ver', 0) + 1
                    st.rerun()

            edit_id = st.session_state['tri_edit_id']
            existing_data = None
            if edit_id != 'NEW' and not tri_df.empty:
                match = tri_df[tri_df['id'] == edit_id]
                if not match.empty: existing_data = match.iloc[0].to_dict()

            action_txt = "수정" if existing_data else "신규 등록"
            st.markdown(f"#### 4. 삼각무역 부가 정보 ({action_txt})")

            # 결제 행 추가/삭제 버튼이 필요해서 st.form을 쓰지 않고 일반 위젯으로 구성한다.
            # 위젯 키에 버전/대상 id를 넣어, 다른 건으로 전환하거나 저장한 뒤에는 입력값이 새로 초기화된다.
            kp = f"tri_{st.session_state.get('tri_form_ver', 0)}_{selected_imp_id}_{edit_id}"
            ed = existing_data or {}

            def _txt(v): return '' if v is None or (not isinstance(v, str) and pd.isna(v)) else str(v)
            def _num(v):
                try: return 0.0 if v is None or pd.isna(v) else float(v)
                except (TypeError, ValueError): return 0.0

            st.caption(f"이 수입 건에 대한 부가 정보를 {action_txt}합니다.")
            c1, c2, c3 = st.columns(3)
            c1.text_input("CK관리번호 (자동)", value=target_row.get('ck_code') or '', disabled=True, key=f"{kp}_ck")
            c2.text_input("원산지 (자동)", value=target_row.get('origin') or '', disabled=True, key=f"{kp}_og")
            c3.text_input("품명 (자동)", value=target_row.get('product_name') or '', disabled=True, key=f"{kp}_pn")

            c1, c2, c3 = st.columns(3)
            in_importer = c1.text_input("수입자", value=_txt(ed.get('importer')), placeholder="Buyer 입력", key=f"{kp}_importer")
            in_size = c2.text_input("사이즈", value=_txt(ed.get('size')), key=f"{kp}_size")
            in_packing = c3.text_input("Packing", value=_txt(ed.get('packing')), key=f"{kp}_packing")

            c1, c2, c3 = st.columns(3)
            in_qty = c1.number_input("오픈수량", value=_num(ed.get('open_qty')), key=f"{kp}_qty")
            in_unit = c2.text_input("단위", value=_txt(ed.get('unit')), key=f"{kp}_unit")
            in_amt = c3.number_input("오픈금액", value=_num(ed.get('open_amount')), key=f"{kp}_amt")

            c1, c2 = st.columns(2)
            in_inv = c1.text_input("Invoice No.", value=_txt(ed.get('invoice_no')), key=f"{kp}_inv")
            in_eta = c2.date_input("ETA", value=_to_date(ed.get('eta')) if ed.get('eta') else None, key=f"{kp}_eta")

            # ---- 결제 정보 (여러 건) ----
            st.markdown("<div class='form-header'>결제 정보 (필요하면 행을 추가하세요)</div>", unsafe_allow_html=True)
            pay_init = [x for x in parse_json_field(ed.get('payments')) if isinstance(x, dict)]
            if not pay_init and (_num(ed.get('payment_amount')) or ed.get('payment_date')):   # 예전 단일 결제값 이어받기
                pay_init = [{'date': str(_to_date(ed.get('payment_date')) or ''), 'amount': _num(ed.get('payment_amount')), 'rate': _num(ed.get('exchange_rate'))}]
            n_key = f"{kp}_pay_n"
            if n_key not in st.session_state: st.session_state[n_key] = max(1, len(pay_init))
            pay_rows = []
            for i in range(st.session_state[n_key]):
                p0 = pay_init[i] if i < len(pay_init) else {}
                pc1, pc2, pc3 = st.columns(3)
                pd_ = pc1.date_input(f"결제일 #{i+1}", value=_to_date(p0.get('date')) if p0.get('date') else None, key=f"{kp}_pd_{i}")
                pa_ = pc2.number_input(f"결제금액 #{i+1}", value=_num(p0.get('amount')), key=f"{kp}_pa_{i}")
                pr_ = pc3.number_input(f"환율 #{i+1}", value=_num(p0.get('rate')), key=f"{kp}_pr_{i}")
                if pd_ or pa_ > 0 or pr_ > 0:
                    pay_rows.append({'date': str(pd_) if pd_ else None, 'amount': pa_, 'rate': pr_})
            bc1, bc2, bc3 = st.columns([1, 1, 2])
            if bc1.button("➕ 결제 행 추가", key=f"{kp}_pay_add", use_container_width=True):
                st.session_state[n_key] += 1
                st.rerun()
            if st.session_state[n_key] > 1 and bc2.button("➖ 마지막 행 삭제", key=f"{kp}_pay_del", use_container_width=True):
                st.session_state[n_key] -= 1
                st.rerun()
            bc3.caption(f"결제금액 합계: {sum(r['amount'] for r in pay_rows):,.2f}")

            # ---- 비고 ----
            st.markdown("<div class='form-header'>비고</div>", unsafe_allow_html=True)
            in_note = st.text_area("비고 / 메모", value=_txt(ed.get('note')), height=100, key=f"{kp}_note", label_visibility="collapsed")

            if st.button(f"💾 정보 {action_txt} (Tag)", type="primary", key=f"{kp}_save"):
                save_data = {
                    'import_id': selected_imp_id,
                    'ck_code': target_row.get('ck_code'),
                    'origin': target_row.get('origin'),
                    'product_name': target_row.get('product_name'),
                    'importer': in_importer,
                    'size': in_size, 'packing': in_packing,
                    'open_qty': in_qty, 'unit': in_unit, 'open_amount': in_amt,
                    'invoice_no': in_inv, 'eta': in_eta,
                    'payments': pay_rows, 'note': in_note,
                }
                tid = existing_data['id'] if existing_data else None
                ok, msg = save_triangular_trade(save_data, tid)
                if ok:
                    st.success(msg)
                    st.session_state['tri_edit_id'] = 'NEW'
                    st.session_state['tri_form_ver'] = st.session_state.get('tri_form_ver', 0) + 1
                    time.sleep(1)
                    st.rerun()
                else: st.error(f"오류: {msg}")

# --- TAB 5: 등록 및 관리 (복원됨) ---
elif selected_tab == MENU_OPTIONS[4]:
    m_form = IS_MOBILE and st.session_state.get('m_show_form', False)
    if IS_MOBILE:
        col_list, col_form = st.container(), st.container()  # 모바일: 목록/폼을 번갈아 전체 폭으로 표시
    else:
        col_list, col_form = st.columns([1, 2])

    if not m_form:
        with col_list:
            sub_t1, sub_t2 = st.tabs(["목록 선택", "엑셀 일괄 등록"])
        
            with sub_t1:
                st.subheader("등록 건 목록")
                df_list = get_schedule_data('import_schedules', 'ALL')

                with st.expander("🔍 조회 필터 (업체 / 품목 / 도착일)"):
                    fc1, fc2 = st.columns(2)
                    supplier_opts = ['전체']
                    if not df_list.empty and 'supplier' in df_list.columns:
                        supplier_opts += sorted([str(x) for x in df_list['supplier'].dropna().unique() if str(x).strip()])
                    product_opts = ['전체']
                    if not df_list.empty and 'product_name' in df_list.columns:
                        product_opts += sorted([str(x) for x in df_list['product_name'].dropna().unique() if str(x).strip()])
                    sel_supplier = fc1.selectbox("업체", supplier_opts, key="list_supplier")
                    sel_product = fc2.selectbox("품목", product_opts, key="list_product")
                    dc1, dc2 = st.columns(2)
                    date_from = dc1.date_input("도착일(부터)", value=None, key="list_date_from")
                    date_to = dc2.date_input("도착일(까지)", value=None, key="list_date_to")

                if not df_list.empty:
                    if sel_supplier != '전체': df_list = df_list[df_list['supplier'].astype(str) == sel_supplier]
                    if sel_product != '전체': df_list = df_list[df_list['product_name'].astype(str) == sel_product]
                    if date_from or date_to:
                        dcol = pd.to_datetime(df_list['expected_date'], errors='coerce').dt.date
                        if date_from: df_list = df_list[dcol.notna() & (dcol >= date_from)]
                        if date_to: df_list = df_list[dcol.notna() & (dcol <= date_to)]

                search_txt = st.text_input("🔍 키워드 검색 (CK, 품명 등)", key="list_search")
                if not df_list.empty and search_txt:
                    df_list = df_list[keyword_mask(df_list, search_txt)]
            
                if st.button("➕ 신규 등록 (빈 양식)", type="primary", use_container_width=True):
                    st.session_state['edit_mode'] = 'new'
                    st.session_state['selected_data'] = None
                    st.session_state['clearance_list'] = []
                    st.session_state['declaration_list'] = []
                    st.session_state['m_show_form'] = True
                    request_scroll_top()
                    st.rerun()

                st.markdown("---")
                if not df_list.empty:
                    # 건마다 위젯 4~5개가 생기므로 한 번에 일부만 그린다 (전체를 그리면 rerun마다 수백 개 위젯 생성)
                    LIST_PAGE = 30
                    list_shown = st.session_state.get('list_shown', LIST_PAGE)
                    st.caption(f"총 {len(df_list)}건 중 {min(list_shown, len(df_list))}건 표시 (검색/필터로 좁힐 수 있습니다)")
                    for idx, row in df_list.head(list_shown).iterrows():
                        st_icon = "🟢" if row['status'] == 'ARRIVED' else ("🟠" if row['status'] == 'PENDING' else "🔴")
                        label = f"{st_icon} **[{row['ck_code'] or 'NO-CK'}]** {row['product_name']}"
                        sub = f"{row['supplier'] or '-'} | ETA: {row['expected_date']}"
                        with st.container(border=True):
                            st.markdown(label)
                            st.caption(sub)
                            if st.button("상세/수정", key=f"sel_{row['id']}", use_container_width=True):
                                st.session_state['edit_mode'] = 'edit'
                                st.session_state['selected_data'] = row.to_dict()
                                st.session_state['clearance_list'] = parse_json_field(row.get('clearance_info'))
                                st.session_state['declaration_list'] = parse_json_field(row.get('declaration_info'))
                                st.session_state['m_show_form'] = True
                                request_scroll_top()
                                st.rerun()
                    if list_shown < len(df_list):
                        if st.button(f"더 보기 (+{LIST_PAGE})", key="list_more", use_container_width=True):
                            st.session_state['list_shown'] = list_shown + LIST_PAGE
                            st.rerun()
                else: st.info("데이터가 없습니다.")
        
            with sub_t2:
                st.subheader("엑셀 파일 업로드 (수입)")
                up_file = st.file_uploader("파일 선택", type=['csv', 'xlsx'])
                if up_file:
                    if st.button("분석 및 등록 시작", use_container_width=True):
                        try:
                            if up_file.name.endswith('.csv'):
                                try: df_up = pd.read_csv(up_file)
                                except: up_file.seek(0); df_up = pd.read_csv(up_file, encoding='cp949')
                            else:
                                xl = pd.ExcelFile(up_file)
                                df_up = xl.parse('수입' if '수입' in xl.sheet_names else xl.sheet_names[0])
                            
                            valid_rows, err_list, notice_list = parse_import_full_excel(df_up)

                            if notice_list:
                                st.info(f"ℹ️ 안내 {len(notice_list)}건 (임시 품목은 ERP 실제 코드로 [품목 관리] 탭에서 나중에 정정해주세요).")
                                with st.expander("안내 내역 보기"):
                                    for n in notice_list: st.write(f"- {n}")

                            if err_list:
                                st.error(f"{len(err_list)}건의 에러가 있습니다.")
                                with st.expander("에러 상세 보기"):
                                    for e in err_list: st.write(f"- {e}")

                            if valid_rows:
                                st.success(f"{len(valid_rows)}건의 유효 데이터를 찾았습니다.")
                                prog = st.progress(0)
                                cnt = 0
                                fail_reasons = [] 
                            
                                existing_keys = get_existing_schedule_keys()
                                skipped = 0
                                for i, d in enumerate(valid_rows):
                                    if schedule_dup_key(d.get('ck_code'), d.get('product_id'), d.get('quantity'), d.get('size'), d.get('packing')) in existing_keys:
                                        skipped += 1
                                        prog.progress((i+1)/len(valid_rows))
                                        continue
                                    ok, msg = save_schedule(d)
                                    if ok: cnt += 1
                                    else: fail_reasons.append(f"행 {i+1}: {msg}")
                                    prog.progress((i+1)/len(valid_rows))

                                if skipped: st.info(f"이미 등록된 {skipped}건은 중복 방지를 위해 건너뛰었습니다.")
                                if cnt > 0: st.toast(f"{cnt}건 일괄 등록 완료!"); st.success(f"총 {cnt}건 등록 성공")
                                if fail_reasons:
                                    with st.expander("실패 상세 사유 보기"):
                                        for reason in fail_reasons: st.write(reason)
                                time.sleep(1)
                        except Exception as e: st.error(f"오류 발생: {e}")

    if not IS_MOBILE or m_form:
        # [우측] 상세 입력 폼 (복원)
        with col_form:
            edit_mode = st.session_state.get('edit_mode', 'new')
            data = st.session_state.get('selected_data') or {}

            if 'clearance_list' not in st.session_state: st.session_state['clearance_list'] = []
            if 'declaration_list' not in st.session_state: st.session_state['declaration_list'] = []
        
            if IS_MOBILE and st.button("← 목록으로", key="m_back_to_list", use_container_width=True):
                st.session_state['m_show_form'] = False
                request_scroll_top()
                st.rerun()

            title_prefix = "수정" if edit_mode == 'edit' else "신규 등록"
            st.subheader(f"📝 상세 정보 {title_prefix}")
        
            if edit_mode == 'edit' and not data:
                st.info("좌측 목록에서 항목을 선택해주세요.")
            else:
                rec_key = data.get('id', 'new') if data else 'new'

                # [품목 식별] 폼 바깥에 둬서 품명/원산지/사이즈를 바꿀 때마다 바로 매칭 결과가 갱신되게 함
                # (st.form 안에서는 제출 전까지 화면이 갱신되지 않아 실시간 매칭이 불가능함)
                st.markdown("<div class='form-header'>품목 식별 (수출자+품명+원산지+사이즈+Packing으로 코드 자동 매칭)</div>", unsafe_allow_html=True)
                p_df = get_products_df()
                existing_names = sorted(p_df['품목명'].dropna().astype(str).unique().tolist()) if not p_df.empty else []
                NEW_NAME_SENTINEL = "🆕 새 품명 직접 입력"
                default_name = str(data.get('product_name') or '') if data else ''

                idc1, idc2, idc3 = st.columns(3)
                name_opts = [NEW_NAME_SENTINEL] + existing_names
                name_idx = name_opts.index(default_name) if default_name in existing_names else 0
                sel_name_choice = idc1.selectbox("품명", name_opts, index=name_idx, key=f"id_name_sel_{rec_key}")
                if sel_name_choice == NEW_NAME_SENTINEL:
                    id_name = idc1.text_input("새 품명 입력", value=default_name if default_name not in existing_names else '', key=f"id_name_new_{rec_key}")
                else:
                    id_name = sel_name_choice
                id_origin = idc2.text_input("원산지", value=data.get('origin', '') if data else '', key=f"id_origin_{rec_key}")
                id_size = idc3.text_input("사이즈", value=data.get('size', '') if data else '', key=f"id_size_{rec_key}")
                idc4, idc5 = st.columns(2)
                supplier = idc4.text_input("수출자(수입자)", value=data.get('supplier', '') if data else '', key=f"id_supplier_{rec_key}")
                packing = idc5.text_input("Packing", value=data.get('packing', '') if data else '', key=f"id_packing_{rec_key}")

                match_row, match_how, match_cands = resolve_product_full(p_df, supplier, id_name, id_origin, id_size, packing)
                pending_new_product = False
                blocked_msg = None
                if match_row is not None:
                    sel_pid = match_row['ID']
                    basis = "조합표(수출자+품명+원산지+사이즈+Packing)" if match_how == 'map' else "품명+원산지+사이즈"
                    st.success(f"✅ 매칭된 품목코드: **{match_row['품목코드']}** ([{match_row['카테고리']}] {match_row['품목명']}) · 기준: {basis}")
                elif match_how == 'ambiguous':
                    st.warning(f"⚠️ 같은 조건의 품목코드 후보가 {len(match_cands)}개입니다. 조합표에 없는 수출자/Packing 조합이므로 코드를 직접 선택하세요.")
                    cand_lbl = {r['ID']: f"{r['품목코드']} · {r['품목명']} · {r['원산지'] if pd.notna(r['원산지']) and str(r['원산지']).strip() else '-'} · {r['사이즈'] if pd.notna(r['사이즈']) and str(r['사이즈']).strip() else '-'}"
                                for _, r in match_cands.iterrows()}
                    sel_pid = st.selectbox("품목코드 직접 선택", list(cand_lbl.keys()), format_func=lambda x: cand_lbl[x], key=f"id_cand_{rec_key}")
                elif match_how == 'map_missing':
                    sel_pid = None
                    blocked_msg = f"조합표에 지정된 품목코드({', '.join(match_cands)})가 DB 품목에 없습니다. [품목 관리]에서 해당 코드를 먼저 등록해주세요."
                    st.error("🚫 " + blocked_msg)
                elif str(id_name).strip():
                    sel_pid = None
                    pending_new_product = True
                    variants = get_product_variants(p_df, id_name)
                    if not variants.empty:
                        with st.expander(f"ℹ️ '{id_name}'의 기존 원산지/사이즈 조합 {len(variants)}건 (참고)"):
                            st.dataframe(variants[['품목코드', '원산지', '사이즈']], hide_index=True, use_container_width=True)
                    st.warning("⚠️ 신규 품목 조합입니다 (일치하는 기존 코드가 없습니다). 저장 시 임시 코드가 자동 생성됩니다 (예: 신규-1). 실제 ERP 코드로는 나중에 [품목 관리] 탭에서 정정해주세요.")
                else:
                    sel_pid = None
                    st.info("품명을 입력/선택하면 품목코드가 자동으로 매칭됩니다.")

                def _finish_import_save(succ, msg):
                    if succ:
                        _pat = re.compile(rf"^(clr_[dqr]|decl_[dn]|clr_cnt|decl_cnt)_{re.escape(str(rec_key))}(_|$)")
                        for _k in [k for k in st.session_state if _pat.match(str(k))]:
                            st.session_state.pop(_k, None)
                        st.success(msg)
                        st.session_state['m_show_form'] = False
                        request_scroll_top()
                        time.sleep(1)
                        st.rerun()
                    else: st.error(f"저장 실패: {msg}")

                # 입고수량을 0으로 수정한 건: 상태를 어떻게 할지 확인 후 저장
                _pend = st.session_state.get('arrival_zero_pending')
                if _pend and _pend['sid'] == (data.get('id') if edit_mode == 'edit' else None):
                    with st.container(border=True):
                        st.warning("실 입고 수량을 0으로 수정했습니다. 이 건의 상태를 어떻게 할까요? (아직 저장되지 않았습니다)")
                        zb1, zb2, zb3 = st.columns(3)
                        _choice = None
                        if zb1.button("↩️ 진행중으로 되돌리기 (실 입고일도 삭제)", use_container_width=True, key=f"zero_pending_{rec_key}"): _choice = 'PENDING'
                        if zb2.button("✅ 도착 상태 유지", use_container_width=True, key=f"zero_arrived_{rec_key}"): _choice = 'ARRIVED'
                        if zb3.button("취소 (저장 안 함)", use_container_width=True, key=f"zero_cancel_{rec_key}"):
                            st.session_state.pop('arrival_zero_pending', None)
                            st.rerun()
                        if _choice:
                            _sd = dict(_pend['data'])
                            _sd['status'] = _choice
                            if _choice == 'PENDING': _sd['arrival_date'] = None
                            st.session_state.pop('arrival_zero_pending', None)
                            _ok, _msg = save_schedule(_sd, _pend['sid'])
                            _finish_import_save(_ok, _msg)
                elif _pend:
                    st.session_state.pop('arrival_zero_pending', None)

                with st.form(f"detail_form_{rec_key}"):
                    ft1, ft2, ft3, ft4 = st.tabs(["기본/계약", "물류/일정", "결제/L/C", "통관/기타"])

                    with ft1:
                        st.markdown("<div class='form-header'>기본 식별 정보</div>", unsafe_allow_html=True)
                        c1, c2, c3 = st.columns(3)
                        ck_code = c1.text_input("CK 관리번호", value=data.get('ck_code', ''))
                        global_code = c2.text_input("글로벌 번호", value=data.get('global_code', ''))
                        doojin_code = c3.text_input("두진 번호", value=data.get('doojin_code', ''))

                        st.markdown("<div class='form-header'>계약 및 물품 정보</div>", unsafe_allow_html=True)
                        c1, c2 = st.columns(2)
                        agency = c1.text_input("대행사", value=data.get('agency', ''))
                        agency_contract = c2.text_input("대행 계약서", value=data.get('agency_contract', ''))

                        c1, c2, c3 = st.columns(3)
                        unit_price = c1.number_input("단가", value=float(data.get('unit_price') or 0.0), step=0.01, format="%.2f")
                        cur_opts = list(CURRENCY_OPTS)
                        cur_now = str(data.get('currency') or 'USD').strip() or 'USD'
                        if cur_now not in cur_opts: cur_opts.append(cur_now)
                        currency = c2.selectbox("통화", cur_opts, index=cur_opts.index(cur_now))
                        unit2 = c3.text_input("단가 단위", value=data.get('unit2', 'kg'))

                        c1, c2 = st.columns(2)
                        quantity = c1.number_input("오픈 수량", value=float(data.get('quantity') or 0.0))
                        unit = c2.text_input("수량 단위", value=data.get('unit') or '', placeholder="CTN")

                        c1, c2, c3 = st.columns(3)
                        doc_qty = c1.number_input("서류 수량", value=float(data.get('doc_qty') or 0.0))
                        box_qty = c2.number_input("박스 수량", value=float(data.get('box_qty') or 0.0))
                        open_amount = c3.number_input("오픈 금액", value=float(data.get('open_amount') or 0.0))

                        c1, c2 = st.columns(2)
                        doc_amount = c1.number_input("서류 금액", value=float(data.get('doc_amount') or 0.0))

                        c1, c2 = st.columns(2)
                        terms_opts = ['', 'FOB', 'CFR', 'CIF', 'EXW', '기타']
                        cur_terms = str(data.get('trade_terms') or '')
                        if cur_terms not in terms_opts: terms_opts.append(cur_terms)
                        trade_terms = c1.selectbox("거래조건", terms_opts, index=terms_opts.index(cur_terms), format_func=lambda x: x or '(미지정)')
                        freight = c2.number_input("운임 (USD) · FOB일 때 입력", value=float(data.get('freight') or 0.0), step=0.01, format="%.2f",
                                                  help="참고용입니다. 결제 총액(오픈/서류/결제 금액)에는 포함되지 않습니다. 거래조건이 FOB가 아니면 저장되지 않습니다.")

                    with ft2:
                        st.markdown("<div class='form-header'>일정 및 물류 정보</div>", unsafe_allow_html=True)
                        c1, c2, c3 = st.columns(3)
                        etd = c1.date_input("ETD (출항)", value=safe_date_parse(data.get('etd')))
                        eta = c2.date_input("ETA (입항/예정일)", value=safe_date_parse(data.get('expected_date')) or get_kst_today())
                        eta_tbd = c3.checkbox("ETA 미정", value=bool(data.get('eta_tbd')) if pd.notna(data.get('eta_tbd')) else False,
                                              help="ETA가 정해지지 않은 건. 수입진행상황에 'ETA 미정'으로 계속 표시됩니다.")

                        c1, c2 = st.columns(2)
                        arrival_date = c1.date_input("실 입고일", value=safe_date_parse(data.get('arrival_date')))
                        actual_in_qty = c2.number_input("실 입고 수량", value=float(data.get('actual_in_qty') or 0.0))

                        c1, c2, c3 = st.columns(3)
                        warehouse = c1.text_input("창고", value=data.get('warehouse', ''))
                        destination = c2.text_input("착지", value=data.get('destination', ''))
                        arrival_exchange_rate = c3.number_input("도착일 환율", value=float(data.get('arrival_exchange_rate') or 0.0))

                        st.caption("🚚 운송현황은 입력하지 않습니다. ETD/ETA/입고일 기준으로 장부 상세와 수입진행상황에 자동 표시됩니다.")

                        st.markdown("<div class='form-header'>B/L 정보</div>", unsafe_allow_html=True)
                        c1, c2, c3 = st.columns(3)
                        invoice_no = c1.text_input("Invoice No.", value=data.get('invoice_no', ''))
                        bl_no = c2.text_input("B/L No.", value=data.get('bl_no', ''))
                        customs_broker_date = c3.date_input("관세사 전달일", value=safe_date_parse(data.get('customs_broker_date')))

                    with ft3:
                        st.markdown("<div class='form-header'>L/C 정보</div>", unsafe_allow_html=True)
                        c1, c2, c3 = st.columns(3)
                        tt_check = c1.text_input("T/T 여부", value=data.get('tt_check', ''))
                        bank = c2.text_input("개설 은행", value=data.get('bank', ''))
                        open_date = c3.date_input("개설일", value=safe_date_parse(data.get('open_date')))

                        c1, c2, c3 = st.columns(3)
                        lc_no = c1.text_input("L/C No.", value=data.get('lc_no', ''))
                        lg_no = c2.text_input("L/G", value=data.get('lg_no', ''))
                        insurance = c3.text_input("보험", value=data.get('insurance', ''))

                        c1, c2 = st.columns(2)
                        usance = c1.text_input("Usance", value=data.get('usance', ''))
                        at_sight = c2.text_input("At Sight", value=data.get('at_sight', ''))

                        st.markdown("<div class='form-header'>결제 및 인수</div>", unsafe_allow_html=True)
                        c1, c2, c3 = st.columns(3)
                        doc_acceptance = c1.date_input("서류 인수일", value=safe_date_parse(data.get('doc_acceptance')))
                        maturity_date = c2.date_input("만기일", value=safe_date_parse(data.get('maturity_date')))
                        ext_maturity_date = c3.date_input("연장 만기일", value=safe_date_parse(data.get('ext_maturity_date')))

                        c1, c2, c3 = st.columns(3)
                        acceptance_rate = c1.number_input("인수수수료율", value=float(data.get('acceptance_rate') or 0.0))
                        acceptance_fee = c2.number_input("인수수수료", value=float(data.get('acceptance_fee') or 0.0))
                        discount_fee = c3.number_input("인수할인료", value=float(data.get('discount_fee') or 0.0))

                        c1, c2, c3 = st.columns(3)
                        payment_date = c1.date_input("결제일", value=safe_date_parse(data.get('payment_date')))
                        payment_amount = c2.number_input("결제 금액", value=float(data.get('payment_amount') or 0.0))
                        exchange_rate = c3.number_input("환율", value=float(data.get('exchange_rate') or 0.0))

                        c1, c2 = st.columns(2)
                        balance = c1.number_input("잔액", value=float(data.get('balance') or 0.0))
                        avg_exchange_rate = c2.number_input("평균환율", value=float(data.get('avg_exchange_rate') or 0.0))

                    with ft4:
                        st.markdown("<div class='form-header'>통관 정보</div>", unsafe_allow_html=True)
                        clr_data = st.session_state['clearance_list']
                        new_clr_list = []
                        for i in range(max(1, len(clr_data))):      # 기본 1줄 (이미 여러 건이 저장된 경우는 유실되지 않도록 그 개수만큼 표시)
                            def_date = None; def_qty = 0.0; def_rate = 0.0
                            if i < len(clr_data):
                                try:
                                    if clr_data[i].get('date'): def_date = datetime.strptime(clr_data[i]['date'], '%Y-%m-%d').date()
                                    def_qty = float(clr_data[i].get('qty', 0))
                                    def_rate = float(clr_data[i].get('rate', 0))
                                except: pass
                            cc1, cc2, cc3 = st.columns(3)
                            cd = cc1.date_input(f"통관일자 #{i+1}", value=def_date, key=f"clr_d_{rec_key}_{i}")
                            cq = cc2.number_input(f"수량 #{i+1}", value=def_qty, key=f"clr_q_{rec_key}_{i}")
                            cr = cc3.number_input(f"환율 #{i+1}", value=def_rate, key=f"clr_r_{rec_key}_{i}")
                            if cd or cq > 0: new_clr_list.append({"date": str(cd) if cd else None, "qty": cq, "rate": cr})

                        st.markdown("<div class='form-header'>수입신고 정보</div>", unsafe_allow_html=True)
                        decl_data = st.session_state['declaration_list']
                        new_decl_list = []
                        for i in range(max(1, len(decl_data))):
                            d_def_date = None; d_def_no = ""
                            if i < len(decl_data):
                                try:
                                    if decl_data[i].get('date'): d_def_date = datetime.strptime(decl_data[i]['date'], '%Y-%m-%d').date()
                                    d_def_no = decl_data[i].get('no', "")
                                except: pass
                            dc1, dc2 = st.columns(2)
                            dd = dc1.date_input(f"신고일 #{i+1}", value=d_def_date, key=f"decl_d_{rec_key}_{i}")
                            dn = dc2.text_input(f"신고번호 #{i+1}", value=d_def_no, key=f"decl_n_{rec_key}_{i}")
                            if dd or dn: new_decl_list.append({"date": str(dd) if dd else None, "no": dn})

                        st.markdown("---")
                        note = st.text_area("비고 / 메모", value=data.get('note', ''), height=100)
                    
                        # 진행 상태는 입력하지 않는다: 실 입고일이 있으면 ARRIVED(재고 자동 등록), 없으면 PENDING. 취소 처리된 건은 그대로 유지.
                        curr_status = data.get('status', 'PENDING')
                        st.caption("🏁 진행 상태는 입력하지 않습니다. ETD/ETA 기준으로 장부 상세·수입진행상황에 자동 표시되고(ETA 경과 시 경과일 표시), "
                                   "'실 입고일' 또는 '실 입고 수량'을 입력하고 저장하면 도착으로 바뀝니다. (재고장 연동은 현재 중단 상태)")

                    st.markdown("---")
                    c_submit, c_del = st.columns([4, 1])
                    with c_submit:
                        if st.form_submit_button("💾 정보 저장", type="primary", use_container_width=True):
                            final_pid = sel_pid
                            if blocked_msg:
                                st.error(blocked_msg)
                                st.stop()
                            if not str(id_name).strip():
                                st.error("품목(품명)을 먼저 선택/입력해주세요.")
                                st.stop()
                            if pending_new_product:
                                variants = get_product_variants(p_df, id_name)
                                inherit_cat = str(variants.iloc[0]['카테고리']) if not variants.empty and pd.notna(variants.iloc[0]['카테고리']) else None
                                inherit_unit = str(variants.iloc[0]['단위']) if not variants.empty and pd.notna(variants.iloc[0]['단위']) else None
                                ok_np, new_code, err_np = register_product_variant(id_name, id_origin, id_size, inherit_cat, inherit_unit)
                                if not ok_np:
                                    st.error(f"신규 품목 생성 실패: {err_np}")
                                    st.stop()
                                new_p_df = get_products_df()
                                new_row = new_p_df[new_p_df['품목코드'] == new_code]
                                final_pid = new_row.iloc[0]['ID'] if not new_row.empty else None
                                st.toast(f"🆕 신규 품목코드 {new_code} 생성됨", icon="🆕")
                            save_data = {
                                'ck_code': ck_code, 'global_code': global_code, 'doojin_code': doojin_code,
                                'product_id': final_pid, 'agency': agency, 'agency_contract': agency_contract,
                                'supplier': supplier, 'origin': id_origin, 'size': id_size, 'packing': packing,
                                'unit_price': unit_price, 'currency': currency, 'unit2': unit2, 'unit': unit,
                                'quantity': quantity, 'open_qty': quantity, 'doc_qty': doc_qty, 'box_qty': box_qty,
                                'open_amount': open_amount, 'doc_amount': doc_amount,
                                'tt_check': tt_check, 'bank': bank, 'usance': usance, 'at_sight': at_sight,
                                'lc_no': lc_no, 'open_date': open_date,
                                'invoice_no': invoice_no, 'bl_no': bl_no, 'lg_no': lg_no, 'insurance': insurance,
                                'etd': etd, 'expected_date': eta, 'eta_tbd': eta_tbd, 'arrival_date': arrival_date, 'customs_broker_date': customs_broker_date,
                                'warehouse': warehouse, 'destination': destination, 'actual_in_qty': actual_in_qty,
                                'arrival_exchange_rate': arrival_exchange_rate,
                                'doc_acceptance': doc_acceptance, 'maturity_date': maturity_date, 'ext_maturity_date': ext_maturity_date,
                                'acceptance_rate': acceptance_rate, 'acceptance_fee': acceptance_fee, 'discount_fee': discount_fee,
                                'payment_date': payment_date, 'payment_amount': payment_amount, 'exchange_rate': exchange_rate,
                                'balance': balance, 'avg_exchange_rate': avg_exchange_rate,
                                'trade_terms': trade_terms, 'freight': freight if trade_terms == 'FOB' else 0,
                                'note': note, 'status': ('PENDING' if curr_status == 'PENDING' and not (arrival_date or actual_in_qty > 0) else ('ARRIVED' if curr_status in ('PENDING', 'ARRIVED') else curr_status)),
                                'clearance_info': new_clr_list, 'declaration_info': new_decl_list
                            }
                            sid = data.get('id') if edit_mode == 'edit' else None
                            _prev_in = data.get('actual_in_qty')
                            _prev_in = float(_prev_in) if _prev_in is not None and pd.notna(_prev_in) else 0.0
                            if edit_mode == 'edit' and curr_status == 'ARRIVED' and _prev_in > 0 and not actual_in_qty:
                                # 입고수량을 0으로 고치는 경우에만 상태 변경 여부를 물어본다 (저장은 확인 후)
                                st.session_state['arrival_zero_pending'] = {'sid': sid, 'data': save_data}
                                st.rerun()
                            succ, msg = save_schedule(save_data, sid)
                            _finish_import_save(succ, msg)
                
                    with c_del:
                        if edit_mode == 'edit':
                            if st.form_submit_button("🗑️ 삭제"):
                                delete_schedule(data['id'])
                                st.session_state['edit_mode'] = 'new'
                                st.session_state['selected_data'] = None
                                st.session_state['m_show_form'] = False
                                request_scroll_top()
                                st.rerun()

# --- TAB 6: 품목 관리 ---
elif selected_tab == MENU_OPTIONS[5]:
    st.markdown("### 📦 시스템 품목 관리")
    st.caption("품목코드는 '품명' 단위가 아니라 **품명+원산지+사이즈** 조합 단위로 부여됩니다 (같은 품명도 원산지/사이즈가 다르면 코드가 다릅니다).")
    col_p1, col_p2 = st.columns([1, 2])
    with col_p1:
        st.markdown("#### 신규 품목 등록")
        with st.form("new_prod_form"):
            new_code = st.text_input("품목코드 (고유값)", placeholder="예: P1001")
            new_name = st.text_input("품목명")
            c1, c2 = st.columns(2)
            new_origin = c1.text_input("원산지")
            new_size = c2.text_input("사이즈")
            new_cat = st.text_input("카테고리", placeholder="예: 수입")
            new_unit = st.text_input("기본 단위", value="Box")

            if st.form_submit_button("품목 저장", type="primary"):
                if new_code and new_name:
                    succ, msg = register_new_product(new_code, new_name, new_cat, new_unit)
                    if succ:
                        # 원산지/사이즈는 register_new_product 시그니처에 없으므로 바로 이어서 채워준다
                        try:
                            with conn.session as s:
                                s.execute(text("UPDATE products SET origin=:o, size=:s WHERE product_code=:c"),
                                          {"o": new_origin or None, "s": new_size or None, "c": new_code})
                                s.commit()
                            get_products_df.clear()
                        except Exception:
                            rollback_session()
                        st.success(msg)
                        time.sleep(1)
                        st.rerun()
                    else: st.error(msg)
                else: st.warning("코드와 품목명은 필수입니다.")

        st.markdown("---")
        st.markdown("#### 품목코드 마스터 일괄 업로드")
        st.caption("품목코드/제품명/원산지/사이즈(/규격) 컬럼이 있는 엑셀을 올리면, 코드가 이미 있으면 정보를 갱신하고 없으면 신규 등록합니다.")
        code_file = st.file_uploader("품목코드 마스터 파일 (xlsx)", type=['xlsx'], key="code_master_upload")
        if code_file and st.button("일괄 반영", use_container_width=True):
            try:
                df_cm = pd.read_excel(code_file)
                col_code = find_col_loose(df_cm.columns, ['품목코드', '코드'])
                col_name = find_col_loose(df_cm.columns, ['제품명', '품명', '품목명'])
                col_origin = find_col_loose(df_cm.columns, ['원산지'])
                col_size = find_col_loose(df_cm.columns, ['사이즈'])
                if not col_code or not col_name:
                    st.error("'품목코드'와 '제품명(품명)' 컬럼을 찾을 수 없습니다.")
                else:
                    rows = []
                    for _, r in df_cm.iterrows():
                        rows.append({
                            'code': r.get(col_code), 'name': r.get(col_name),
                            'origin': r.get(col_origin) if col_origin else None,
                            'size': r.get(col_size) if col_size else None,
                        })
                    ok_cnt, fail = upsert_product_code_master(rows)
                    st.success(f"{ok_cnt}건 반영 완료")
                    if fail:
                        with st.expander(f"실패 {len(fail)}건"):
                            for f in fail: st.write(f"- {f}")
                    time.sleep(1)
                    st.rerun()
            except Exception as e:
                st.error(f"업로드 처리 오류: {e}")

        st.markdown("---")
        st.markdown("#### 품목코드 조합표 (수출자+품명+원산지+사이즈+Packing → 코드)")
        cm_now = get_code_map_df()
        st.caption(f"현재 등록된 조합 {len(cm_now)}건. 같은 품명/원산지/사이즈라도 수출자·Packing에 따라 코드가 다른 경우, 이 표로 정확한 코드를 찾습니다. "
                   "숫자 코드만 반영되며 '신규/삼각/기타' 표기는 건너뜁니다.")
        map_file = st.file_uploader("조합표 파일 (xlsx, '정리' 시트 또는 첫 시트)", type=['xlsx'], key="code_map_upload")
        if map_file and st.button("조합표 반영 (기존 조합표 전체 교체)", use_container_width=True):
            try:
                xl_map = pd.ExcelFile(map_file)
                df_map = xl_map.parse('정리' if '정리' in xl_map.sheet_names else xl_map.sheet_names[0])
                map_rows, map_skipped = parse_code_map_sheet(df_map)
                ok_map, err_map = replace_code_map(map_rows)
                if ok_map:
                    st.success(f"조합 {len(map_rows)}건 반영 완료 (숫자 코드가 아니어서 건너뜀: {map_skipped}건)")
                    time.sleep(1)
                    st.rerun()
                else: st.error(f"반영 실패: {err_map}")
            except Exception as e:
                st.error(f"조합표 처리 오류: {e}")

    with col_p2:
        st.markdown("#### 등록된 품목 리스트")
        curr_prods = get_products_df()
        if not curr_prods.empty:
            prod_search = st.text_input("🔍 품목명/코드/원산지 검색", key="prod_mgmt_search")
            view_prods = curr_prods
            if prod_search:
                view_prods = view_prods[keyword_mask(view_prods, prod_search)]
            st.caption(f"총 {len(curr_prods)}개 품목 중 {len(view_prods)}개 표시")
            st.dataframe(view_prods, use_container_width=True, hide_index=True)
        else: st.info("등록된 품목이 없습니다.")