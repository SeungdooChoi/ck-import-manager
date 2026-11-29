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
import calendar
from datetime import date as _date
import streamlit.components.v1 as components

# ==========================================
# 0. 기본 설정 및 스타일
# ==========================================
st.set_page_config(page_title="해마팀 업무관리", layout="wide", page_icon="🚢")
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

# ==========================================
# 은행별 신용장 한도 · 수수료: 값은 소스에 두지 않고, 앱의 '한도 · 수수료 설정'에서 입력해 DB(bank_limits / bank_fees)에 저장한다.
# ==========================================
LIMIT_COLS = ['company', 'bank_key', 'label', 'kind', 'limit_amt', 'note']
FEE_COLS = ['company', 'bank_key', 'label', 'open_fee', 'discount_txt', 'discount_eff', 'accept_fee', 'interest', 'refund_note']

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

            # 해태 정산 장부 ('해태와 미정산분' > '미정산분' 시트 전체 구역, 업로드 시 전체 교체)
            s.execute(text("""
                CREATE TABLE IF NOT EXISTS haitai_settlement (
                    id SERIAL PRIMARY KEY, sec_idx INTEGER, seq INTEGER, ck_code TEXT, ht_code TEXT, product_name TEXT, origin TEXT, qty TEXT,
                    etd TEXT, eta TEXT, amount NUMERIC, received NUMERIC, receivable NUMERIC, unsent NUMERIC, balance NUMERIC,
                    remit_date TEXT, trade_type TEXT, bank TEXT, note TEXT, extra TEXT, cont BOOLEAN DEFAULT FALSE, grp_code TEXT, grp_ht TEXT
                );
            """))
            s.execute(text("ALTER TABLE haitai_settlement ADD COLUMN IF NOT EXISTS sec_idx INTEGER;"))
            s.execute(text("ALTER TABLE haitai_settlement ADD COLUMN IF NOT EXISTS extra TEXT;"))
            s.execute(text("ALTER TABLE haitai_settlement ADD COLUMN IF NOT EXISTS grp_ht TEXT;"))
            s.execute(text("CREATE TABLE IF NOT EXISTS haitai_sections (idx INTEGER PRIMARY KEY, title TEXT, asof TEXT, headers JSONB);"))

            # 은행별 신용장 한도 / 수수료율 (앱 화면에서 입력)
            s.execute(text("""
                CREATE TABLE IF NOT EXISTS bank_limits (
                    id SERIAL PRIMARY KEY, company TEXT, bank_key TEXT, label TEXT, kind TEXT, limit_amt NUMERIC, note TEXT
                );
            """))
            s.execute(text("""
                CREATE TABLE IF NOT EXISTS bank_fees (
                    id SERIAL PRIMARY KEY, company TEXT, bank_key TEXT, label TEXT, open_fee TEXT, discount_txt TEXT, discount_eff TEXT,
                    accept_fee TEXT, interest TEXT, refund_note TEXT
                );
            """))

            # 변경 이력 (누가 · 언제 · 무엇을 · 어떻게 바꿨는지, 일별 조회용)
            s.execute(text("""
                CREATE TABLE IF NOT EXISTS audit_log (
                    id SERIAL PRIMARY KEY, ts TIMESTAMPTZ DEFAULT NOW(), log_date DATE, user_id TEXT, user_name TEXT,
                    area TEXT, action TEXT, target TEXT, table_name TEXT, record_id INTEGER, changes JSONB, note TEXT
                );
            """))
            s.execute(text("CREATE INDEX IF NOT EXISTS idx_audit_log_date ON audit_log (log_date);"))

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

# ==========================================
# 변경 이력 기록 (audit_log)
# ==========================================
AUDIT_AREAS = {'import_schedules': '수입장부', 'export_schedules': '수출', 'triangular_trades': '삼각무역', 'bank_limits': '은행 한도',
               'bank_fees': '은행 수수료', 'haitai_settlement': '해태 정산 장부', 'products': '품목', 'product_code_map': '품목코드 조합표'}
FIELD_KR = {
    'ck_code': 'CK 관리번호', 'global_code': '글로벌 번호', 'doojin_code': '두진 번호', 'agency': '대행사', 'agency_contract': '대행 계약서',
    'supplier': '수출자/바이어', 'origin': '원산지', 'size': '사이즈', 'packing': 'Packing', 'product_id': '품목ID', 'quantity': '오픈수량',
    'open_qty': '오픈수량', 'doc_qty': '서류수량', 'box_qty': '박스수량', 'unit': '수량단위', 'unit2': '단가단위', 'unit_price': '단가',
    'currency': '통화', 'open_amount': '오픈금액', 'doc_amount': '서류금액', 'tt_check': 'T/T', 'bank': '은행', 'usance': 'Usance',
    'at_sight': 'At Sight', 'open_date': '개설일', 'lc_no': 'L/C No.', 'invoice_no': 'Invoice No.', 'bl_no': 'B/L No.', 'lg_no': 'L/G',
    'insurance': '보험', 'customs_broker_date': '관세사 전달일', 'etd': 'ETD', 'expected_date': 'ETA', 'eta': 'ETA', 'eta_tbd': 'ETA 미정',
    'arrival_date': '실 입고일', 'actual_in_qty': '실 입고수량', 'warehouse': '창고', 'destination': '착지', 'arrival_exchange_rate': '도착일 환율',
    'doc_acceptance': '서류 인수일', 'acceptance_rate': '인수수수료율', 'maturity_date': '만기일', 'ext_maturity_date': '연장 만기일',
    'acceptance_fee': '인수수수료', 'discount_fee': '인수할인료', 'payment_date': '결제일', 'payment_amount': '결제금액', 'exchange_rate': '환율',
    'balance': '잔액', 'avg_exchange_rate': '평균환율', 'clearance_info': '통관 정보', 'declaration_info': '수입신고 정보',
    'trade_terms': '거래조건', 'freight': '운임', 'status': '상태', 'note': '비고', 'payments': '결제 정보', 'importer': '수입자',
    'product_name': '품명', 'company': '업체', 'bank_key': '은행키', 'label': '표시명', 'kind': '구분', 'limit_amt': '총한도',
    'open_fee': '개설수수료(%)', 'discount_txt': '인수할인료(%)', 'discount_eff': '인수할인료(%)≒', 'accept_fee': '인수수수료(%)',
    'interest': '유산스이자', 'refund_note': '선결제 환출', 'transport_status': '운송현황', 'remaining_qty': '잔량', 'no_stock_sync': '재고연동 제외'}

def _audit_user():
    u = st.session_state.get('import_user') or {}
    return (str(u.get('user_id')) if u.get('user_id') is not None else None), str(u.get('name') or '')

def _aval(v):
    """변경 비교/표시용 문자열 (None·빈칸·NaN은 '', 숫자는 깔끔하게, JSON은 정렬해서 비교)"""
    if v is None: return ''
    if isinstance(v, bool): return '예' if v else '아니오'
    if isinstance(v, (list, dict)): return json.dumps(v, ensure_ascii=False, sort_keys=True)
    if isinstance(v, (int, float, np.generic)):
        f = float(v)
        if pd.isna(f): return ''
        return str(int(f)) if f == int(f) else f"{f:.6f}".rstrip('0').rstrip('.')
    t = str(v).strip()
    if t.lower() in ('nan', 'none', 'nat'): return ''
    if t[:1] in ('[', '{'):
        try: return json.dumps(json.loads(t), ensure_ascii=False, sort_keys=True)
        except Exception: return t
    return t

def audit_diff(old, new, cols):
    ch = {}
    for c in cols:
        o, n = _aval(old.get(c)), _aval(new.get(c))
        if o == n or (o in ('', '0') and n in ('', '0')): continue
        ch[c] = [o[:300], n[:300]]
    return ch

def audit_label(row):
    code = next((str(row.get(k)).strip() for k in ('ck_code', 'global_code', 'doojin_code') if _aval(row.get(k))), '')
    parts = [code, _aval(row.get('supplier')) or _aval(row.get('importer')), _aval(row.get('size'))]
    return ' / '.join(x for x in parts if x) or '-'

def audit_write(s, action, table, record_id, target, changes=None, note=None):
    """이미 열려 있는 세션(s)에 이력을 남긴다. savepoint 안에서 실행해서, 기록이 실패해도 원래 저장에는 영향을 주지 않는다."""
    try:
        uid, uname = _audit_user()
        with s.begin_nested():
            s.execute(text("""INSERT INTO audit_log (log_date, user_id, user_name, area, action, target, table_name, record_id, changes, note)
                              VALUES (:d, :uid, :un, :area, :act, :tg, :tb, :rid, CAST(:ch AS JSONB), :note)"""),
                      dict(d=get_kst_today(), uid=uid, un=uname, area=AUDIT_AREAS.get(table, table), act=action, tg=target, tb=table,
                           rid=record_id, ch=json.dumps(changes or {}, ensure_ascii=False), note=note))
    except Exception:
        pass

def audit_note(table, action, target, note=None, changes=None):
    """세션을 새로 열어 단독으로 이력을 남긴다 (품목 등록 등 단순한 건용)."""
    try:
        with conn.session as s:
            audit_write(s, action, table, None, target, changes, note)
            s.commit()
    except Exception:
        pass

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
            audit_write(s, '등록', 'products', None, f"{code} {name}", None, f"카테고리 {cat} · 단위 {unit}")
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
            audit_write(s, '업로드', 'product_code_map', None, '품목코드 조합표 전체 교체', None, f"{len(rows)}건")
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
            audit_write(s, '등록', 'products', None, f"{code} {name}", None, f"임시 품목 자동 생성 · 원산지 {origin or '-'} · 사이즈 {size or '-'}")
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
                sel_cols = list(dict.fromkeys(use_cols + ['ck_code', 'global_code', 'doojin_code', 'supplier', 'size']))
                old_row = s.execute(text(f"SELECT {', '.join(sel_cols)} FROM {table_name} WHERE id = :id"), {"id": sid_int}).mappings().fetchone()
                set_clause = ", ".join([f"{c} = CAST(:{c} AS JSONB)" if c in json_cols else f"{c} = :{c}" for c in use_cols])
                s.execute(text(f"UPDATE {table_name} SET {set_clause} WHERE id = :id"), {**params, "id": sid_int})
                target_id = sid_int
                if old_row is not None:
                    ch = audit_diff(dict(old_row), params, use_cols)
                    if ch: audit_write(s, '수정', table_name, target_id, audit_label(dict(old_row)), ch)
            else:
                col_str = ", ".join(use_cols)
                val_str = ", ".join([f"CAST(:{c} AS JSONB)" if c in json_cols else f":{c}" for c in use_cols])
                res = s.execute(text(f"INSERT INTO {table_name} ({col_str}) VALUES ({val_str}) RETURNING id"), params)
                target_id = res.fetchone()[0]
                keyf = [k for k in ('supplier', 'origin', 'size', 'quantity', 'unit_price', 'open_amount', 'expected_date', 'invoice_no') if k in params and _aval(params[k]) not in ('', '0')]
                audit_write(s, '등록', table_name, target_id, audit_label(data), {k: ['', _aval(params[k])] for k in keyf})
            s.commit()

        st.session_state['_last_saved_id'] = target_id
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
            old = s.execute(text(f"SELECT ck_code, global_code, doojin_code, supplier, size, quantity, open_amount FROM {table_name} WHERE id = :sid"), {"sid": sid}).mappings().fetchone()
            s.execute(text(f"DELETE FROM {table_name} WHERE id = :sid"), {"sid": sid})
            if old is not None:
                audit_write(s, '삭제', table_name, sid, audit_label(dict(old)), {k: [_aval(old[k]), ''] for k in ('quantity', 'open_amount') if _aval(old[k]) not in ('', '0')})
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
                old_row = s.execute(text(f"SELECT {', '.join(cols)} FROM triangular_trades WHERE id = :id"), {"id": target_id}).mappings().fetchone()
                set_clause = ", ".join([f"{c} = CAST(:{c} AS JSONB)" if c == 'payments' else f"{c} = :{c}" for c in cols])
                sql = f"UPDATE triangular_trades SET {set_clause} WHERE id = :id"
                params['id'] = target_id
                s.execute(text(sql), params)
                msg = "수정 완료"
                if old_row is not None:
                    ch = audit_diff(dict(old_row), params, [c for c in cols if c not in ('payment_date', 'payment_amount', 'exchange_rate')])
                    if ch: audit_write(s, '수정', 'triangular_trades', target_id, audit_label(dict(old_row)), ch)
            else:
                # Insert
                col_str = ", ".join(cols)
                val_str = ", ".join([f"CAST(:{c} AS JSONB)" if c == 'payments' else f":{c}" for c in cols])
                new_id = s.execute(text(f"INSERT INTO triangular_trades ({col_str}) VALUES ({val_str}) RETURNING id"), params).fetchone()[0]
                msg = "등록 완료"
                keyf = [k for k in ('importer', 'open_qty', 'open_amount', 'invoice_no', 'eta') if _aval(params.get(k)) not in ('', '0')]
                audit_write(s, '등록', 'triangular_trades', new_id, audit_label(params), {k: ['', _aval(params[k])] for k in keyf})
                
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
            old = s.execute(text("SELECT ck_code, importer, open_amount FROM triangular_trades WHERE id = :id"), {"id": tid}).mappings().fetchone()
            s.execute(text("DELETE FROM triangular_trades WHERE id = :id"), {"id": tid})
            if old is not None:
                audit_write(s, '삭제', 'triangular_trades', tid, audit_label(dict(old)), {'open_amount': [_aval(old['open_amount']), '']} if _aval(old['open_amount']) not in ('', '0') else {})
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
    in_qty = (pd.to_numeric(df['actual_in_qty'], errors='coerce').fillna(0) > 0) if 'actual_in_qty' in df.columns else pd.Series(False, index=df.index)
    conds = [stt == 'CANCELED', (stt == 'ARRIVED') | arr.notna() | in_qty, (~tbd) & eta.notna() & (eta < t), etd.notna() & (etd <= t)]
    out = pd.Series(np.select(conds, ['취소', '도착', '__late__', '운송중'], default='선적예정'), index=df.index)
    days = (t - eta).dt.days.fillna(0).astype(int)
    return out.mask(out == '__late__', 'ETA ' + days.astype(str) + '일 경과')

def progress_candidate_mask(df, today):
    """progress_kind의 '대상 여부' 판정을 DataFrame 단위로 벡터 처리 (행마다 날짜 변환하던 것을 대체)"""
    if df.empty: return pd.Series([], dtype=bool, index=df.index)
    no_arrival = pd.to_datetime(df['arrival_date'], errors='coerce').isna() if 'arrival_date' in df.columns else pd.Series(True, index=df.index)
    eta = pd.to_datetime(df['expected_date'], errors='coerce')
    tbd = df['eta_tbd'].fillna(False).astype(bool) if 'eta_tbd' in df.columns else pd.Series(False, index=df.index)
    in_qty = (pd.to_numeric(df['actual_in_qty'], errors='coerce').fillna(0) > 0) if 'actual_in_qty' in df.columns else pd.Series(False, index=df.index)
    return (df['status'] == 'PENDING') & no_arrival & ~in_qty & (tbd | eta.notna())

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
    in_q = pd.to_numeric(r.get('actual_in_qty'), errors='coerce')
    if pd.notna(in_q) and in_q > 0: return None        # 실 입고 수량이 입력된 건은 입고 완료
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

# ==========================================
# 결제현황 달력 (신용장 / Usance) — 엑셀 '결제달력' 양식
# ==========================================
def build_pay_calendar_df(df):
    """수입장부(import_schedules)에서 결제 예정(만기) 내역을 뽑는다. 결제일 = 연장만기일(있으면) 없으면 만기일."""
    cols = ['due', '업체', '관리번호', '은행', '품목', '결제금액', '선결제금액', '결제잔액', '인수할인료', '계', '완료']
    if df is None or df.empty: return pd.DataFrame(columns=cols)
    d = df.copy()
    col = lambda c: d[c] if c in d.columns else pd.Series(None, index=d.index)
    num = lambda c: pd.to_numeric(col(c), errors='coerce').fillna(0.0)
    due = pd.to_datetime(col('ext_maturity_date'), errors='coerce').fillna(pd.to_datetime(col('maturity_date'), errors='coerce'))
    d = d[(due.notna()) & (col('status') != 'CANCELED')].copy()
    if d.empty: return pd.DataFrame(columns=cols)
    due = due.loc[d.index]
    strc = lambda c: col(c).loc[d.index].fillna('').astype(str).str.strip()
    g, dj, ck = strc('global_code'), strc('doojin_code'), strc('ck_code')
    company = np.where(g != '', '글로벌', np.where(dj != '', '두진', 'CK'))
    code = np.where(g != '', g, np.where(dj != '', dj, ck))
    amt_doc, amt_open = num('doc_amount').loc[d.index], num('open_amount').loc[d.index]
    amt_alt = num('quantity').loc[d.index] * num('unit_price').loc[d.index]
    amt = pd.Series(np.where(amt_doc > 0, amt_doc, np.where(amt_open > 0, amt_open, amt_alt)), index=d.index)
    paid_dt = pd.to_datetime(col('payment_date'), errors='coerce').loc[d.index]
    paid_amt = num('payment_amount').loc[d.index]
    pre = pd.Series(np.where(paid_dt.notna() & (paid_dt < due), np.minimum(paid_amt, amt), 0.0), index=d.index)   # 만기 전에 미리 낸 금액
    rest = (amt - pre).clip(lower=0)
    fee = num('discount_fee').loc[d.index]
    bank = strc('bank').replace('', '(미지정)')
    out = pd.DataFrame({
        'due': due.dt.normalize(), '업체': company, '관리번호': code, '은행': bank, '품목': col('product_name').loc[d.index].fillna('').astype(str),
        '결제금액': amt, '선결제금액': pre, '결제잔액': rest, '인수할인료': fee, '계': rest + fee, '완료': paid_dt.notna(),
    }, index=d.index)
    return out.sort_values(['due', '업체', '관리번호']).reset_index(drop=True)

def _fmt_amt(v):
    try:
        if v is None or pd.isna(v) or abs(float(v)) < 0.005: return ''
        v = float(v)
        return f"{v:,.0f}" if abs(v - round(v)) < 0.005 else f"{v:,.2f}"
    except (TypeError, ValueError):
        return ''

PAYCAL_CSS = """
<style>
.pc-wrap { overflow:auto; max-height:80vh; margin-bottom:18px; border:1px solid rgba(135,142,149,.4); }
table.pc { border-collapse:collapse; width:100%; font-size:15px; line-height:1.4; }
table.pc th, table.pc td { border:1px solid rgba(135,142,149,.3); padding:6px 9px; vertical-align:middle; }
table.pc th { background:rgba(135,142,149,.2); text-align:center; white-space:nowrap; }
table.pc th.pc-title { text-align:left; font-size:18px; padding:10px 12px; }
table.pc td.c { text-align:center; white-space:nowrap; }
table.pc td.n { text-align:right; white-space:nowrap; font-variant-numeric:tabular-nums; }
table.pc td.d { text-align:center; font-weight:700; white-space:nowrap; }
table.pc td.s { text-align:right; font-weight:700; font-variant-numeric:tabular-nums; background:rgba(135,142,149,.08); white-space:nowrap; }
table.pc tr.we td.d { color:#e03131; }
table.pc tr.td td { background:rgba(255,212,59,.22); }
table.pc tr.dn td.n, table.pc tr.dn td.c, table.pc tr.dn td.t { color:rgba(135,142,149,.9); text-decoration:line-through; }
table.pc tr.tot td { font-weight:700; background:rgba(135,142,149,.2); text-align:right; }
.pc-co-CK { color:#1971c2; font-weight:700; } .pc-co-글로벌 { color:#2f9e44; font-weight:700; } .pc-co-두진 { color:#e8590c; font-weight:700; }
</style>
"""

def pay_calendar_html(cal, year, month, only_entry_days=False, title_extra=''):
    """엑셀 '결제달력' 양식: 일자/요일 | 업체 | 관리번호 | 은행 | 품목 | 결제금액 | 선결제금액 | 결제잔액 | 인수할인료 | 계 | 일계 | 주계 + 월 합계(계)"""
    wk = '월화수목금토일'
    m = cal[(cal['due'].dt.year == year) & (cal['due'].dt.month == month)] if not cal.empty else cal
    by_date = {k: v for k, v in m.groupby(m['due'].dt.date)} if not m.empty else {}
    ent = set(by_date)
    last = calendar.monthrange(year, month)[1]
    all_d = [_date(year, month, i) for i in range(1, last + 1)]
    dates = sorted(ent) if only_entry_days else [d for d in all_d if d.weekday() < 5 or d in ent]
    wkey = lambda d: d - timedelta(days=d.weekday())
    week_rows, week_tot = {}, {}
    for d in dates:
        e = by_date.get(d)
        week_rows[wkey(d)] = week_rows.get(wkey(d), 0) + (len(e) if e is not None else 1)
        week_tot[wkey(d)] = week_tot.get(wkey(d), 0.0) + (float(e['계'].sum()) if e is not None else 0.0)
    today = get_kst_today()
    h = [f"<div class='pc-wrap'><table class='pc'><thead><tr><th class='pc-title' colspan='13'>※ {year}년 {month:02d}월{title_extra}</th></tr>"
         "<tr><th>일자</th><th>요일</th><th>업체</th><th>관리번호</th><th>은행</th><th>품목</th><th>결제금액</th><th>선결제금액</th>"
         "<th>결제잔액</th><th>인수할인료</th><th>계</th><th>일계</th><th>주계</th></tr></thead><tbody>"]
    seen_week = set()
    for d in dates:
        e = by_date.get(d)
        recs = e.to_dict('records') if e is not None else [None]
        n, dtot = len(recs), (float(e['계'].sum()) if e is not None else 0.0)
        for i, r in enumerate(recs):
            cls = ('we ' if d.weekday() >= 5 else '') + ('td ' if d == today else '') + ('dn' if (r and r['완료']) else '')
            row = f"<tr class='{cls.strip()}'>"
            if i == 0:
                row += f"<td class='d' rowspan='{n}'>{d.day}</td><td class='d' rowspan='{n}'>{wk[d.weekday()]}</td>"
            if r:
                row += (f"<td class='c'><span class='pc-co-{_html.escape(r['업체'])}'>{_html.escape(r['업체'])}</span></td><td class='c'>{_esc(r['관리번호'], '')}</td>"
                        f"<td class='c'>{_esc(r['은행'], '')}</td><td class='t'>{_esc(r['품목'], '')}</td><td class='n'>{_fmt_amt(r['결제금액'])}</td>"
                        f"<td class='n'>{_fmt_amt(r['선결제금액'])}</td><td class='n'>{_fmt_amt(r['결제잔액'])}</td><td class='n'>{_fmt_amt(r['인수할인료'])}</td>"
                        f"<td class='n'>{_fmt_amt(r['계'])}</td>")
            else:
                row += "<td></td>" * 9
            if i == 0:
                row += f"<td class='s' rowspan='{n}'>{_fmt_amt(dtot)}</td>"
                if wkey(d) not in seen_week:
                    seen_week.add(wkey(d))
                    row += f"<td class='s' rowspan='{week_rows[wkey(d)]}'>{_fmt_amt(week_tot[wkey(d)])}</td>"
            h.append(row + "</tr>")
    t = lambda c: float(m[c].sum()) if not m.empty else 0.0
    h.append(f"<tr class='tot'><td colspan='6' style='text-align:center'>계</td><td>{_fmt_amt(t('결제금액'))}</td><td>{_fmt_amt(t('선결제금액'))}</td>"
             f"<td>{_fmt_amt(t('결제잔액'))}</td><td>{_fmt_amt(t('인수할인료'))}</td><td>{_fmt_amt(t('계'))}</td><td></td><td>{_fmt_amt(t('계'))}</td></tr>")
    return "".join(h) + "</tbody></table></div>"

def canon_bank(v):
    """장부에 적힌 은행명을 설정표의 은행키로 통일 (예: '농협은행(송내동지점)', '농협송내' -> '농협송내')"""
    t = re.sub(r'\s+', '', str(v or ''))
    if not t or t.lower() == 'nan': return ''
    if '농협' in t or 'NH' in t.upper():
        return '농협테크노' if '테크노' in t else '농협송내'
    for k in ('기업', '국민', '신한', '우리', '하나', '수협', '부산'):
        if k in t: return k
    return t

@st.cache_data(ttl=300)
def get_bank_limits():
    try:
        with conn.session as s:
            rows = s.execute(text("SELECT company, bank_key, label, kind, limit_amt, note FROM bank_limits ORDER BY id")).fetchall()
        df = pd.DataFrame([tuple(r) for r in rows], columns=LIMIT_COLS)
    except Exception:
        df = pd.DataFrame(columns=LIMIT_COLS)
    df['limit_amt'] = pd.to_numeric(df['limit_amt'], errors='coerce').fillna(0.0)
    return df

@st.cache_data(ttl=300)
def get_bank_fees():
    try:
        with conn.session as s:
            rows = s.execute(text(f"SELECT {', '.join(FEE_COLS)} FROM bank_fees ORDER BY id")).fetchall()
        return pd.DataFrame([tuple(r) for r in rows], columns=FEE_COLS)
    except Exception:
        return pd.DataFrame(columns=FEE_COLS)

def save_bank_table(table, df, cols):
    try:
        with conn.session as s:
            rowtxt = lambda rec: ' | '.join(_aval(rec.get(c)) for c in cols)
            before = [rowtxt(dict(r)) for r in s.execute(text(f"SELECT {', '.join(cols)} FROM {table} ORDER BY id")).mappings().fetchall()]
            s.execute(text(f"DELETE FROM {table}"))
            after = []
            for rec in df[cols].to_dict('records'):
                rec = {k: (None if pd.isna(v) else v) for k, v in rec.items()}
                if not str(rec.get('bank_key') or '').strip(): continue
                s.execute(text(f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join(':' + c for c in cols)})"), rec)
                after.append(rowtxt(rec))
            added = [x for x in after if x not in before]
            removed = [x for x in before if x not in after]
            if added or removed:
                head = ' | '.join(FIELD_KR.get(c, c) for c in cols)
                audit_write(s, '설정 변경', table, None, f"{AUDIT_AREAS.get(table, table)} ({head})",
                            {k: {'rows': v[:30]} for k, v in (('추가/변경 후', added), ('삭제/변경 전', removed)) if v},
                            f"행 {len(before)} → {len(after)}")
            s.commit()
        get_bank_limits.clear(); get_bank_fees.clear()
        return True, None
    except Exception as e:
        rollback_session()
        return False, str(e)

def lc_usage_df(imp_df):
    """수입장부에서 '아직 결제되지 않은 L/C'가 은행 한도를 얼마나 쓰고 있는지 집계 (업체 × 은행 × Usance/At Sight)."""
    empty = pd.DataFrame(columns=['company', 'bank_key', 'kind', 'used', 'n'])
    if imp_df is None or imp_df.empty: return empty
    d = imp_df.copy()
    col = lambda c: d[c] if c in d.columns else pd.Series(None, index=d.index)
    paid = pd.to_datetime(col('payment_date'), errors='coerce')
    d = d[(col('status') != 'CANCELED') & paid.isna()].copy()
    if d.empty: return empty
    txt = lambda c: col(c).loc[d.index].fillna('').astype(str).str.strip()
    bad = {'', '0', '0.0', 'nan', 'None', 'NaN'}
    usance, at_sight = txt('usance'), txt('at_sight')
    kind = np.where(~usance.isin(bad), 'USANCE', np.where(~at_sight.isin(bad), 'AT SIGHT', ''))
    num = lambda c: pd.to_numeric(col(c), errors='coerce').fillna(0.0).loc[d.index]
    amt = np.where(num('doc_amount') > 0, num('doc_amount'), np.where(num('open_amount') > 0, num('open_amount'), num('quantity') * num('unit_price')))
    g, dj = txt('global_code'), txt('doojin_code')
    company = np.where(g != '', '글로벌', np.where(dj != '', '두진', 'CK'))
    out = pd.DataFrame({'company': company, 'bank_key': txt('bank').map(canon_bank), 'kind': kind, 'used': amt})
    out = out[(out['kind'] != '') & (out['bank_key'] != '')]
    return out.groupby(['company', 'bank_key', 'kind']).agg(used=('used', 'sum'), n=('used', 'size')).reset_index()

def bank_limit_summary(limits, usage, fees):
    """한도표 + 사용액(수입장부 자동집계) + 수수료율을 한 표로. 남은한도 = 총한도 - 사용중."""
    lim = (limits.groupby(['company', 'bank_key', 'kind'])
           .agg(총한도=('limit_amt', 'sum'), 구분명=('label', lambda s: ' / '.join(dict.fromkeys(map(str, s)))), 비고=('note', lambda s: ' '.join(x for x in s if x))).reset_index()
           if not limits.empty else pd.DataFrame(columns=['company', 'bank_key', 'kind', '총한도', '구분명', '비고']))
    sm = lim.merge(usage, on=['company', 'bank_key', 'kind'], how='outer')
    sm['총한도'] = pd.to_numeric(sm['총한도'], errors='coerce').fillna(0.0).astype(float)
    sm['used'] = pd.to_numeric(sm['used'], errors='coerce').fillna(0.0).astype(float)
    sm['n'] = pd.to_numeric(sm['n'], errors='coerce').fillna(0).astype(int)
    sm['구분명'] = sm['구분명'].fillna(sm['bank_key']); sm['비고'] = sm['비고'].fillna('')
    sm['남은한도'] = sm['총한도'] - sm['used']
    den = sm['총한도'].where(sm['총한도'] > 0)            # 0으로 나누지 않도록 한도가 없는 행은 NaN으로 둔다
    sm['사용률'] = np.where(sm['총한도'] > 0, (sm['used'] / den * 100).clip(upper=100).fillna(0.0), np.where(sm['used'] > 0, 100.0, 0.0)).astype(float)
    # 수수료율: 같은 업체 행이 없으면 CK 행으로 대체
    f = fees.copy()
    fk = {(r.company, r.bank_key): r for r in f.itertuples()}
    def pick(company, key, attr):
        r = fk.get((company, key)) or fk.get(('CK', key))
        return getattr(r, attr, '') if r else ''
    for out_col, attr in (('개설수수료(%)', 'open_fee'), ('인수할인료(%)', 'discount_txt'), ('인수수수료(%)', 'accept_fee'), ('유산스이자', 'interest'), ('선결제 환출', 'refund_note')):
        sm[out_col] = [pick(c, k, attr) for c, k in zip(sm['company'], sm['bank_key'])]
    order = {'CK': 0, '글로벌': 1, '두진': 2}
    sm['_o'] = sm['company'].map(order).fillna(9)
    sm['_k'] = sm['kind'].map({'USANCE': 0, 'AT SIGHT': 1}).fillna(2)
    return sm.sort_values(['_o', '_k', '총한도'], ascending=[True, True, False]).drop(columns=['_o', '_k']).reset_index(drop=True)

# ==========================================
# 해태 정산 — 엑셀 '해태와 미정산분' > '미정산분' 시트의 모든 구역을 읽어 수입장부(앱)와 크로스체크
# ==========================================
def _norm_code(x):
    return re.sub(r'\s+', '', str(x or '')).upper()

def _read_sheet_rows(file_bytes, filename, prefer='미정산분'):
    if str(filename).lower().endswith('.xls'):
        import xlrd
        wb = xlrd.open_workbook(file_contents=file_bytes)
        sh = wb.sheet_by_name(prefer) if prefer in wb.sheet_names() else wb.sheet_by_index(0)
        return [[sh.cell_value(r, c) for c in range(sh.ncols)] for r in range(sh.nrows)]
    import openpyxl
    wb = openpyxl.load_workbook(io.BytesIO(file_bytes), data_only=True, read_only=True)
    ws = wb[prefer] if prefer in wb.sheetnames else wb.worksheets[0]
    return [list(r) for r in ws.iter_rows(values_only=True)]

def parse_haitai_ledger(file_bytes, filename):
    """'미정산분' 시트의 구역(★/◎ 제목 줄)을 모두 읽는다. 반환: (rows, sections)"""
    rows = _read_sheet_rows(file_bytes, filename)
    sv = lambda v: '' if v is None else str(v).strip()

    def fnum(v):
        if isinstance(v, bool) or v is None or v == '': return None
        if isinstance(v, (int, float)): return float(v)
        try: return float(str(v).replace(',', '').strip())
        except ValueError: return None

    def dtxt(v):
        if isinstance(v, datetime): return v.strftime('%Y-%m-%d')
        if isinstance(v, float) and v > 20000: return (datetime(1899, 12, 30) + timedelta(days=v)).strftime('%Y-%m-%d')
        return sv(v)

    sections, out, cur, prev_code, prev_type, prev_ht = [], [], None, '', '', ''
    for r in rows:
        r = list(r) + [''] * (17 - len(r))
        t = sv(r[0])
        if t[:1] in ('★', '◎'):
            cur = dict(idx=len(sections), title=t, asof=' '.join(sv(x) for x in r[1:] if sv(x)), headers=None)
            sections.append(cur); prev_code = prev_type = prev_ht = ''
            continue
        if cur is None: continue
        if t.replace(' ', '') == '관리번호':
            if cur['headers'] is None: cur['headers'] = [re.sub(r'\s+', ' ', sv(x)) for x in r[:17]]
            continue
        if t.startswith('[') and '기준' in t:
            cur['asof'] = t
            continue
        if cur['headers'] is None or t in ('계', '합계'): continue
        code, ht, prod = t, sv(r[1]), sv(r[2])
        money = [fnum(r[k]) for k in (7, 8, 9, 10, 11)]
        if not code and not ht and not prod and all(x is None for x in money): continue
        cont = (not code and not ht and not prod)          # 같은 건의 분할 수금(송금) 줄
        ttype = sv(r[13]) or (prev_type if cont else '')
        grp = code if code else (prev_code if cont else '')
        grp_ht = ht if ht else (prev_ht if cont else '')
        if code: prev_code, prev_type = code, ttype
        if code or ht: prev_ht = ht
        qv = r[4]
        out.append(dict(
            sec_idx=cur['idx'], seq=len(out), ck_code=code, ht_code=ht, product_name=prod, origin=sv(r[3]),
            qty=(f"{qv:,.0f}" if qv == int(qv) else f"{qv:,.2f}") if isinstance(qv, float) else sv(qv),
            etd=dtxt(r[5]), eta=dtxt(r[6]), amount=money[0], received=money[1], receivable=money[2], unsent=money[3], balance=money[4],
            remit_date=dtxt(r[12]), trade_type=ttype, bank=sv(r[14]), note=sv(r[15]), extra=sv(r[16]), cont=cont, grp_code=grp, grp_ht=grp_ht))
    sections = [s_ for s_ in sections if s_['headers'] is not None and any(o['sec_idx'] == s_['idx'] for o in out)]
    if not out:
        raise ValueError("'미정산분' 시트에서 정산 내역을 찾을 수 없습니다. 파일 양식을 확인해주세요.")
    return out, sections

def replace_haitai(rows, sections):
    try:
        with conn.session as s:
            s.execute(text("DELETE FROM haitai_settlement"))
            s.execute(text("DELETE FROM haitai_sections"))
            for sec in sections:
                s.execute(text("INSERT INTO haitai_sections (idx, title, asof, headers) VALUES (:idx, :title, :asof, CAST(:headers AS JSONB))"),
                          dict(idx=sec['idx'], title=sec['title'], asof=sec['asof'], headers=json.dumps(sec['headers'], ensure_ascii=False)))
            for r in rows:
                s.execute(text("""INSERT INTO haitai_settlement
                    (sec_idx, seq, ck_code, ht_code, product_name, origin, qty, etd, eta, amount, received, receivable, unsent, balance,
                     remit_date, trade_type, bank, note, extra, cont, grp_code, grp_ht)
                    VALUES (:sec_idx, :seq, :ck_code, :ht_code, :product_name, :origin, :qty, :etd, :eta, :amount, :received, :receivable, :unsent,
                            :balance, :remit_date, :trade_type, :bank, :note, :extra, :cont, :grp_code, :grp_ht)"""), r)
            audit_write(s, '업로드', 'haitai_settlement', None, '해태 정산 장부 전체 교체', None, f"{len(sections)}개 구역 · {len(rows)}줄")
            s.commit()
        get_haitai_df.clear(); get_haitai_sections.clear()
        return True, None
    except Exception as e:
        rollback_session()
        return False, str(e)

HT_COLS = ['sec_idx', 'seq', 'ck_code', 'ht_code', 'product_name', 'origin', 'qty', 'etd', 'eta', 'amount', 'received', 'receivable', 'unsent', 'balance',
           'remit_date', 'trade_type', 'bank', 'note', 'extra', 'cont', 'grp_code', 'grp_ht']

@st.cache_data(ttl=300)
def get_haitai_df():
    try:
        with conn.session as s:
            rows = s.execute(text(f"SELECT {', '.join(HT_COLS)} FROM haitai_settlement ORDER BY seq")).fetchall()
        df = pd.DataFrame([tuple(r) for r in rows], columns=HT_COLS)
    except Exception:
        df = pd.DataFrame(columns=HT_COLS)
    for c in ('amount', 'received', 'receivable', 'unsent', 'balance'):
        df[c] = pd.to_numeric(df[c], errors='coerce')
    df['grp_type'] = df['trade_type'].fillna('').astype(str).str.strip()
    return df

@st.cache_data(ttl=300)
def get_haitai_sections():
    try:
        with conn.session as s:
            rows = s.execute(text("SELECT idx, title, asof, headers FROM haitai_sections ORDER BY idx")).fetchall()
        return pd.DataFrame([tuple(r) for r in rows], columns=['idx', 'title', 'asof', 'headers'])
    except Exception:
        return pd.DataFrame(columns=['idx', 'title', 'asof', 'headers'])

def haitai_app_maps(imp_df, exp_df, tri_df):
    """수입장부(수입/수출/삼각)를 관리번호별 · Invoice(해태번호)별로 집계: maps[구분][관리번호], maps['inv'][구분][Invoice]"""
    maps = {'수입': {}, '수출': {}, '삼각': {}, 'inv': {'수입': {}, '수출': {}, '삼각': {}}}

    def add(target, key, amt, paid, buyer):
        key = _norm_code(key)
        if not key: return
        m = target.setdefault(key, dict(a_amt=0.0, a_paid=0.0, buyers=set()))
        m['a_amt'] += float(amt or 0); m['a_paid'] += float(paid or 0)
        if buyer and str(buyer).strip() and str(buyer).lower() != 'nan': m['buyers'].add(str(buyer).strip())

    def numcol(d, c):
        return pd.to_numeric(d[c], errors='coerce').fillna(0.0) if c in d.columns else pd.Series(0.0, index=d.index)

    for kind, df in (('수입', imp_df), ('수출', exp_df)):
        if df is None or df.empty: continue
        d = df[df['status'] != 'CANCELED']
        if d.empty: continue
        base = np.where(numcol(d, 'doc_amount') > 0, numcol(d, 'doc_amount'), np.where(numcol(d, 'open_amount') > 0, numcol(d, 'open_amount'), numcol(d, 'quantity') * numcol(d, 'unit_price'))) \
            if kind == '수입' else np.where(numcol(d, 'open_amount') > 0, numcol(d, 'open_amount'), numcol(d, 'quantity') * numcol(d, 'unit_price'))
        amt = pd.Series(base, index=d.index)
        if kind == '수출': amt = amt + numcol(d, 'freight') + numcol(d, 'insurance')     # 수출 장부 결제금액은 운임·보험 포함
        paid = numcol(d, 'payment_amount')
        for idx, r in d.iterrows():
            for c in ('ck_code', 'global_code', 'doojin_code'):
                add(maps[kind], r.get(c), amt[idx], paid[idx], r.get('supplier'))
            add(maps['inv'][kind], r.get('invoice_no'), amt[idx], paid[idx], r.get('supplier'))
    if tri_df is not None and not tri_df.empty:
        for _, r in tri_df.iterrows():
            a_, p_ = pd.to_numeric(r['오픈금액'], errors='coerce'), pd.to_numeric(r['결제금액(합계)'], errors='coerce')
            add(maps['삼각'], r['CK관리번호'], a_, p_, r['수입자'])
            add(maps['inv']['삼각'], r['InvoiceNo'], a_, p_, r['수입자'])
    return maps

def haitai_crosscheck(ht, maps):
    """정산 장부 전체 줄을 앱(수입장부)과 맞춰본다. 해태번호(CK-HT###)가 앱 Invoice에 있으면 그 건끼리, 없으면 관리번호로 비교한다.
    반환: (결과 DataFrame, 앱에만 있는 해태 건 DataFrame)"""
    led = ht.copy()
    led['_key'] = led['grp_code'].map(_norm_code)
    led['_hk'] = (led['grp_ht'] if 'grp_ht' in led.columns else led['ht_code']).fillna('').map(_norm_code)
    type_map = {'수출': ['수출'], '반송수출': ['수출'], '삼각': ['삼각'], '수입': ['수입'], '선적': ['수입']}
    order_default = ['삼각', '수출', '수입']
    kinds_of = lambda typ: type_map.get(typ, order_default)

    def inv_hit(hk, typ):
        return next((k for k in kinds_of(typ) if hk and hk in maps['inv'][k]), None)

    led['_gkey'] = [('#' + hk) if inv_hit(hk, t) else k for hk, k, t in zip(led['_hk'], led['_key'], led['grp_type'])]
    grp = led.groupby(['sec_idx', '_gkey', 'grp_type']).agg(l_amt=('amount', 'sum'), l_rcv=('received', 'sum'), l_rec=('receivable', 'sum')).reset_index()
    res = {}
    for sec, gk, typ, l_amt, l_rcv, l_rec in zip(grp['sec_idx'], grp['_gkey'], grp['grp_type'], grp['l_amt'], grp['l_rcv'], grp['l_rec']):
        l_amt, l_rcv, l_rec = float(l_amt or 0), float(l_rcv or 0), float(l_rec or 0)
        if gk in ('', '-'):
            res[(sec, gk, typ)] = (None, None, '— 관리번호 없음'); continue
        kinds = kinds_of(typ)
        if gk.startswith('#'):
            hk = gk[1:]; hit = inv_hit(hk, typ); a = maps['inv'][hit][hk]; other = None
        else:
            hit = next((k for k in kinds if gk in maps[k]), None)
            a = maps[hit][gk] if hit else None
            other = next((k for k in ('삼각', '수출', '수입') if k not in kinds and gk in maps[k]), None)
        a_amt = a['a_amt'] if a else None
        a_paid = a['a_paid'] if a else None
        tol = max(1.0, l_amt * 0.001)
        if l_amt <= 0:
            msg = '⏳ 금액 미확정'
        elif not a:
            msg = f"🔁 구분 불일치 (앱: {other})" if other else '❌ 앱 미등록'
        elif abs(a_amt - l_amt) > tol:
            msg = f"⚠️ 금액 차이 (앱 {a_amt:,.0f} / 장부 {l_amt:,.0f})"
        elif a_paid and typ != '수출' and abs(a_paid - l_rcv) > tol:      # 수출은 결제가 블록(관리번호) 단위로 기록돼 건별 비교에서 제외
            msg = f"⚠️ 정산 차이 (앱 결제 {a_paid:,.0f} / 장부 {l_rcv:,.0f})"
        elif l_rec > 0.5:
            msg = f"💰 미정산 {l_rec:,.0f}"
        else:
            msg = '✅ 일치'
        res[(sec, gk, typ)] = (a_amt, a_paid, msg)
    gks = list(zip(led['sec_idx'], led['_gkey'], led['grp_type']))
    led['앱 금액($)'] = [res.get(k, (None, None, ''))[0] for k in gks]
    led['앱 결제($)'] = [res.get(k, (None, None, ''))[1] for k in gks]
    led['크로스체크'] = [res.get(k, (None, None, ''))[2] for k in gks]
    led['앱 미결제($)'] = led['앱 금액($)'] - led['앱 결제($)']
    dup = led.duplicated(['sec_idx', '_gkey', 'grp_type'], keep='first')
    led.loc[dup, ['앱 금액($)', '앱 결제($)', '앱 미결제($)']] = np.nan

    led_keys = set(led['_key']) | set(led['_hk'])
    pat = re.compile(r'해태|haita', re.I)
    only = []
    for kind in ('수출', '삼각', '수입'):
        for k, v in maps[kind].items():
            buyers = ', '.join(sorted(v['buyers']))
            if k in led_keys or not pat.search(buyers): continue
            invs = [i for i, iv in maps['inv'][kind].items() if i in led_keys and iv['buyers'] & v['buyers']]
            if invs: continue
            only.append((kind, k, buyers, v['a_amt'], v['a_paid']))
    app_only = pd.DataFrame(only, columns=['구분', '관리번호', '바이어/수출자', '앱 금액($)', '앱 결제($)'])
    return led, app_only

HT_FIELDS = [('grp_code', '관리번호'), ('ht_code', '번호'), ('product_name', '품명'), ('origin', '원산지'), ('qty', '수량'), ('etd', 'E.T.D.'), ('eta', 'E.T.A.'),
             ('amount', '결제금액($)'), ('received', '수금액($)'), ('receivable', '미수금액($)'), ('unsent', '미송금액($)'), ('balance', '정산잔액($)'),
             ('remit_date', '송금일'), ('grp_type', '타입'), ('bank', '은행'), ('note', '비고')]
HT_MONEY = ['amount', 'received', 'receivable', 'unsent', 'balance']

def render_haitai_section(sec_title, headers, v_all, kp):
    """한 구역을 원본 엑셀의 열 이름/순서 그대로 보여주고, 앱 크로스체크 열을 덧붙인다."""
    hdr = list(headers or []) + [''] * 17
    labels, used = {}, {}
    for pos, (field, default) in enumerate(HT_FIELDS):
        lab = hdr[pos].strip() if pos < len(hdr) and hdr[pos].strip() else default
        lab = lab.replace('\n', ' ')
        if lab in used: lab = f"{lab} ({used[lab] + 1})"
        used[lab.split(' (')[0]] = used.get(lab.split(' (')[0], 0) + 1
        labels[field] = lab
    labels['grp_type'] = hdr[13].strip() or '타입'
    v = v_all.copy()
    v['연도'] = pd.to_numeric(v['grp_code'].astype(str).str.extract(r'(?:^|-)(\d{2})\d{2}')[0], errors='coerce') + 2000

    types = sorted(t for t in v['grp_type'].unique() if t)
    years = sorted([int(y) for y in v['연도'].dropna().unique()], reverse=True)
    this_y = get_kst_today().year
    fa, fb, fc = st.columns([2, 2, 2])
    sel_types = fa.multiselect("타입", types, default=[], key=f"{kp}_types", placeholder="전체")
    sel_years = fb.multiselect("관리번호 연도", years, default=[y for y in years if y >= this_y - 1], key=f"{kp}_years")
    only_open = fc.checkbox("미정산 · 불일치 건만", value=False, key=f"{kp}_open")
    kw = st.text_input("🔍 검색 (관리번호, 품명, 번호 등)", key=f"{kp}_kw")
    if sel_types: v = v[v['grp_type'].isin(sel_types)]
    if sel_years: v = v[v['연도'].isin(sel_years) | v['연도'].isna()]
    if str(kw or '').strip(): v = v[keyword_mask(v[['grp_code', 'ck_code', 'ht_code', 'product_name', 'origin', 'bank', 'note']], kw)]
    if only_open: v = v[v['크로스체크'] != '✅ 일치']

    m1, m2, m3, m4 = st.columns(4)
    m1.metric(labels['amount'], f"{v['amount'].sum():,.0f}")
    m2.metric(labels['received'], f"{v['received'].sum():,.0f}")
    m3.metric(labels['receivable'], f"{v['receivable'].sum():,.0f}")
    m4.metric("확인 필요", f"{int((~v['크로스체크'].isin(['✅ 일치', '— 관리번호 없음'])).sum())}줄")

    cols = [(f, labels[f]) for f, _ in HT_FIELDS if not (f == 'unsent' and v['unsent'].isna().all())]
    cols += [('앱 금액($)', '앱 금액($)'), ('앱 결제($)', '앱 결제($)'), ('앱 미결제($)', '앱 미결제($)'), ('크로스체크', '크로스체크')]
    if v['extra'].astype(str).str.strip().ne('').any(): cols.insert(len(cols) - 4, ('extra', hdr[16].strip() or '기타'))
    show = v[[c for c, _ in cols]].rename(columns=dict(cols))
    cfg = {lab: st.column_config.NumberColumn(lab, format="%.2f") for f, lab in cols if f in HT_MONEY + ['앱 금액($)', '앱 결제($)', '앱 미결제($)']}
    st.caption(f"{len(show)}줄 표시")
    st.dataframe(show, use_container_width=True, hide_index=True, height=520, column_config=cfg, key=f"{kp}_df")

# ==========================================
# 수입장부 엑셀(25·26년)의 '수출' / '삼각'(+두진) 시트 가져오기
# ==========================================
def _lbl(v):
    return re.sub(r'\s+', '', str(v if v is not None else ''))

class _LedgerSheet:
    """머리글(3행) 이름으로 열을 찾는 시트 래퍼. 같은 이름이 여러 번 나오면 nth로 구분한다."""
    def __init__(self, ws):
        self.ws = ws
        self.hdr_row = next((r for r in range(1, 8) if {'CK', '품명'} <= {_lbl(ws.cell(r, c).value) for c in range(1, ws.max_column + 1)}), None)
        self.cols = {}
        if self.hdr_row:
            for c in range(1, ws.max_column + 1):
                lab = _lbl(ws.cell(self.hdr_row, c).value)
                if lab: self.cols.setdefault(lab, []).append(c)
    def has(self, *labels):
        return any(l in self.cols for l in labels)
    def col(self, *labels, nth=0):
        for l in labels:
            if l in self.cols and len(self.cols[l]) > nth: return self.cols[l][nth]
        return None
    def get(self, r, *labels, nth=0, offset=0):
        c = self.col(*labels, nth=nth)
        return self.ws.cell(r, c + offset).value if c else None

def _txt(v):
    return '' if v is None or (isinstance(v, float) and pd.isna(v)) else str(v).strip()

def _num(v):
    if v is None or v == '': return 0.0
    try: return float(str(v).replace(',', '').strip())
    except ValueError: return 0.0

def _ld_date(v, base, mode='after'):
    """수입장부의 날짜 셀 -> 'YYYY-MM-DD'. 'yy/mm/dd'와 연도 없는 'm/d' 모두 처리."""
    if v is None or str(v).strip() == '': return None
    return parse_md_date(v, base, mode)

def _code_base(code):
    m = re.search(r'(?:^|-)(\d{2})(\d{2})', str(code or ''))
    if m:
        try: return _date(2000 + int(m.group(1)), max(1, min(12, int(m.group(2)))), 1)
        except ValueError: pass
    return get_kst_today()

def _is_sale_code(code):
    return bool(re.search(r'HT\d', str(code or ''), re.I))

def _read_ledger_items(ls):
    """시트의 품목 줄을 읽는다. 관리번호가 비어 있는 줄은 위 줄의 번호를 이어받고, 운임/보험/계 줄은 건너뛴다."""
    items, cur = [], ('', '', '')
    ws = ls.ws
    for r in range(ls.hdr_row + 1, ws.max_row + 1):
        name = _txt(ls.get(r, '품명'))
        codes = (_txt(ls.get(r, 'CK')), _txt(ls.get(r, '글로벌')), _txt(ls.get(r, '두진')))
        if any(codes): cur = codes
        if not name or name in ('운임', '보험', '계'): continue
        items.append(dict(row=r, ck=cur[0], gl=cur[1], dj=cur[2], name=name, ls=ls))
    return items

def _row_fields(ls, r):
    return dict(row=r)

def parse_export_sheet(ws, source):
    """'수출' 시트 -> 수출 장부(export_schedules) 입력용 dict 목록"""
    ls = _LedgerSheet(ws)
    if not ls.hdr_row: return []
    out, freight_by_code, last_code = [], {}, ''
    # 운임/보험 줄 (블록의 첫 품목 줄에 운임을, 보험은 비고에 덧붙인다)
    block_extra, cur_code = {}, ''
    for r in range(ls.hdr_row + 1, ws.max_row + 1):
        codes = (_txt(ls.get(r, 'CK')), _txt(ls.get(r, '글로벌')), _txt(ls.get(r, '두진')))
        if any(codes): cur_code = '|'.join(codes)
        nm = _txt(ls.get(r, '품명'))
        if nm in ('운임', '보험'):
            block_extra.setdefault(cur_code, {})[nm] = _num(ls.get(r, '금액'))
    first_seen = set()
    for it in _read_ledger_items(ls):
        r = it['row']
        code_key = '|'.join((it['ck'], it['gl'], it['dj']))
        base = _code_base(it['ck'] or it['gl'] or it['dj'])
        eta = _ld_date(ls.get(r, 'ETA'), base)
        etd = _ld_date(ls.get(r, '선적일'), base)
        base2 = datetime.strptime(eta, '%Y-%m-%d').date() if eta else base
        dec_c = ls.col('신고번호')
        decl = []
        if dec_c:
            dd, dn = _ld_date(ls.ws.cell(r, dec_c).value, base2), _txt(ls.ws.cell(r, dec_c + 1).value)
            if dd or dn: decl.append({'date': dd, 'no': dn})
        extra = block_extra.get(code_key, {}) if code_key not in first_seen else {}
        first_seen.add(code_key)
        note = _txt(ls.get(r, '비고'))
        out.append(dict(
            source=source, row=r, ck_code=it['ck'], global_code=it['gl'], doojin_code=it['dj'], supplier=_txt(ls.get(r, '수입자')),
            name=it['name'], origin=_txt(ls.get(r, '원산지')), size=_txt(ls.get(r, '사이즈')), packing=_txt(ls.get(r, 'Packing')),
            quantity=_num(ls.get(r, '수량')), unit=_txt(ls.get(r, '단위', nth=0)), unit_price=_num(ls.get(r, '단가(USD)')),
            unit2=_txt(ls.get(r, '단위', nth=1)), open_amount=_num(ls.get(r, '금액')), tt_check=_txt(ls.get(r, 'T/T')),
            at_sight=_txt(ls.get(r, 'AtSight')), open_date=_ld_date(ls.get(r, '개설일'), base2, 'before'), lc_no=_txt(ls.get(r, 'L/C No.')),
            invoice_no=_txt(ls.get(r, 'InvoiceNo.', 'InvoiceNo')), bl_no=_txt(ls.get(r, 'B/LNo.', 'B/LNo')), etd=etd, expected_date=eta,
            destination=_txt(ls.get(r, '도착지')), payment_date=_ld_date(ls.get(r, '결제일'), base2), payment_amount=_num(ls.get(r, '결제금액')),
            exchange_rate=_num(ls.get(r, '환율', nth=1)) or _num(ls.get(r, '환율')), balance=_num(ls.get(r, '잔액')), note=note,
            freight=extra.get('운임', 0.0), insurance=(f"{extra['보험']:g}" if extra.get('보험') else ''), declaration_info=decl))
    return out

def parse_triangular_sheet(ws, source):
    """'삼각'/'두진' 시트 -> [{cost: 원가(L/C 매입) 줄, sale: 해태 등 판매 줄}] 쌍 목록.
    판매 줄은 관리번호가 'CK-HT740', 'GS-HT213'처럼 HT번호이고, 바로 앞의 원가 줄과 품목/사이즈로 짝을 맞춘다."""
    ls = _LedgerSheet(ws)
    if not ls.hdr_row: return []
    recs = []
    for it in _read_ledger_items(ls):
        r = it['row']
        code = it['ck'] or it['gl'] or it['dj']
        base = _code_base(code)
        eta = _ld_date(ls.get(r, 'ETA'), base)
        base2 = datetime.strptime(eta, '%Y-%m-%d').date() if eta else base
        etd = _ld_date(ls.get(r, 'ETD'), base2)
        pay_date = _ld_date(ls.get(r, '결제일'), base2)
        recs.append(dict(
            source=source, row=r, ck=it['ck'], gl=it['gl'], dj=it['dj'], code=code, sale=_is_sale_code(code),
            supplier=_txt(ls.get(r, '수출자(수입자)')), name=it['name'], origin=_txt(ls.get(r, '원산지')), size=_txt(ls.get(r, '사이즈')),
            packing=_txt(ls.get(r, 'Packing')), open_qty=_num(ls.get(r, '오픈수량')), unit=_txt(ls.get(r, '단위', nth=0)),
            doc_qty=_num(ls.get(r, '서류수량')), unit_price=_num(ls.get(r, '단가(USD)')), unit2=_txt(ls.get(r, '단위', nth=1)),
            open_amount=_num(ls.get(r, '오픈금액')), doc_amount=_num(ls.get(r, '서류금액')), tt_check=_txt(ls.get(r, 'T/T')),
            bank=_txt(ls.get(r, '은행')), usance=_txt(ls.get(r, 'Usance')), open_date=_ld_date(ls.get(r, '개설일'), base2, 'before'),
            lc_no=_txt(ls.get(r, 'L/CNo.', 'L/CNo')), invoice_no=_txt(ls.get(r, 'InvoiceNo.', 'InvoiceNo')), bl_no=_txt(ls.get(r, 'B/LNo.', 'B/LNo')),
            insurance=_txt(ls.get(r, '보험')), etd=etd, eta=eta, destination=_txt(ls.get(r, '도착지')),
            actual_in_qty=_num(ls.get(r, '실입고수량', '실입고수', '실입고')), note=_txt(ls.get(r, '비고')),
            doc_acceptance=_ld_date(ls.get(r, '서류인수'), base2), acceptance_rate=_num(ls.get(r, '인수수수료율')),
            maturity_date=_ld_date(ls.get(r, '만기일'), base2), ext_maturity_date=_ld_date(ls.get(r, '연장만기일'), base2),
            acceptance_fee=_num(ls.get(r, '인수수수료')), discount_fee=_num(ls.get(r, '인수할인료')),
            payment_date=pay_date, payment_amount=_num(ls.get(r, '결제금액')), exchange_rate=_num(ls.get(r, '환율', nth=1)) or _num(ls.get(r, '환율')),
            balance=_num(ls.get(r, '잔액')), arrival_exchange_rate=_num(ls.get(r, '도착일환율')), warehouse=_txt(ls.get(r, '창고'))))
    pairs, i = [], 0
    while i < len(recs):
        if recs[i]['sale']:
            pairs.append({'cost': None, 'sale': recs[i]}); i += 1; continue
        costs = []
        while i < len(recs) and not recs[i]['sale'] and (not costs or recs[i]['code'] == costs[0]['code']):
            costs.append(recs[i]); i += 1
        sales = []
        while i < len(recs) and recs[i]['sale']:
            sales.append(recs[i]); i += 1
        left = list(sales)
        for c in costs:
            pick = next((s_ for s_ in left if _norm_key(s_['name']) == _norm_key(c['name']) and _norm_key(s_['size']) == _norm_key(c['size'])), None)
            if pick is None and left and len(left) == len(costs) - costs.index(c) and len(costs) == len(sales):
                pick = left[0]
            if pick is not None: left.remove(pick)
            pairs.append({'cost': c, 'sale': pick})
        for s_ in left: pairs.append({'cost': None, 'sale': s_})
    return pairs

def _load_ledger_workbook(file_bytes):
    import openpyxl
    return openpyxl.load_workbook(io.BytesIO(file_bytes), data_only=True)

def _link_key(code):
    return _norm_code(code)

def _find_import_for(imp_df, cost):
    """원가 줄의 관리번호로 기존 수입 건을 찾는다 (같은 번호가 여러 줄이면 품명/사이즈로 고른다)."""
    if imp_df is None or imp_df.empty or cost is None: return None
    keys = {_link_key(cost['ck']), _link_key(cost['gl']), _link_key(cost['dj'])} - {''}
    if not keys: return None
    m = imp_df[(imp_df['ck_code'].map(_link_key).isin(keys)) | (imp_df['global_code'].map(_link_key).isin(keys)) | (imp_df['doojin_code'].map(_link_key).isin(keys))]
    if m.empty: return None
    exact = m[(m['product_name'].astype(str).map(_norm_key) == _norm_key(cost['name'])) & (m['size'].astype(str).map(_norm_key) == _norm_key(cost['size']))]
    return int((exact if not exact.empty else m).iloc[0]['id'])

def plan_triangular(pairs, imp_df, tri_df_all):
    """각 쌍에 대해 '무엇을 할지'를 계산한다 (미리보기용)."""
    plan = []
    for p in pairs:
        c, s_ = p['cost'], p['sale']
        imp_id = _find_import_for(imp_df, c)
        dup = False
        if imp_id is not None and s_ is not None and tri_df_all is not None and not tri_df_all.empty:
            t = tri_df_all[tri_df_all['수입ID'] == imp_id]
            dup = bool((t['InvoiceNo'].astype(str).str.strip() == s_['invoice_no']).any()) if s_['invoice_no'] else False
        if c is None: action = '⚠️ 원가 줄 없음 (건너뜀)'
        elif s_ is None: action = '수입 건만 생성' if imp_id is None else '이미 등록 (판매 줄 없음)'
        elif dup: action = '이미 등록됨 (건너뜀)'
        elif imp_id is None: action = '수입 건 생성 + 삼각 태그 추가'
        else: action = '기존 수입 건에 삼각 태그 추가'
        plan.append(dict(pair=p, imp_id=imp_id, action=action))
    return plan

def register_triangular_plan(plan, only_new_products=True):
    """미리보기에서 확인한 계획을 실제로 등록한다. 반환: (성공 건수, 메시지 목록)"""
    done, msgs = 0, []
    p_df = get_products_df()
    for item in plan:
        c, s_, imp_id, action = item['pair']['cost'], item['pair']['sale'], item['imp_id'], item['action']
        if action.startswith(('이미', '⚠️')): continue
        label = (c or s_)['code']
        try:
            if imp_id is None and c is not None:
                p_row, how, cands = resolve_product_full(p_df, c['supplier'], c['name'], c['origin'], c['size'], c['packing'])
                if p_row is not None: pid = p_row['ID']
                elif how == 'ambiguous':
                    msgs.append(f"{label}: 품목코드 후보가 여러 개라 건너뜀 ('{c['name']}' {c['size']})"); continue
                else:
                    variants = get_product_variants(p_df, c['name'])
                    cat = str(variants.iloc[0]['카테고리']) if not variants.empty and pd.notna(variants.iloc[0]['카테고리']) else None
                    un = str(variants.iloc[0]['단위']) if not variants.empty and pd.notna(variants.iloc[0]['단위']) else None
                    ok_np, new_code, err_np = register_product_variant(c['name'], c['origin'], c['size'], cat, un)
                    if not ok_np:
                        msgs.append(f"{label}: 신규 품목 생성 실패 - {err_np}"); continue
                    p_df = get_products_df()
                    pid = p_df[p_df['품목코드'] == new_code].iloc[0]['ID']
                    msgs.append(f"{label}: 🆕 임시 품목 {new_code} 생성 ('{c['name']}')")
                arrived = c['actual_in_qty'] > 0
                data = dict(
                    product_id=pid, ck_code=c['ck'], global_code=c['gl'], doojin_code=c['dj'], supplier=c['supplier'], origin=c['origin'],
                    size=c['size'], packing=c['packing'], quantity=c['open_qty'], open_qty=c['open_qty'], doc_qty=c['doc_qty'], unit=c['unit'],
                    unit_price=c['unit_price'], unit2=c['unit2'], open_amount=c['open_amount'], doc_amount=c['doc_amount'], tt_check=c['tt_check'],
                    bank=c['bank'], usance=c['usance'], open_date=c['open_date'], lc_no=c['lc_no'], invoice_no=c['invoice_no'], bl_no=c['bl_no'],
                    insurance=c['insurance'], etd=c['etd'], expected_date=c['eta'] or (s_['eta'] if s_ else None) or get_kst_today().strftime('%Y-%m-%d'),
                    eta_tbd=not (c['eta'] or (s_ and s_['eta'])), destination=c['destination'], actual_in_qty=c['actual_in_qty'], note=c['note'],
                    doc_acceptance=c['doc_acceptance'], acceptance_rate=c['acceptance_rate'], maturity_date=c['maturity_date'],
                    ext_maturity_date=c['ext_maturity_date'], acceptance_fee=c['acceptance_fee'], discount_fee=c['discount_fee'],
                    payment_date=c['payment_date'], payment_amount=c['payment_amount'], exchange_rate=c['exchange_rate'], balance=c['balance'],
                    arrival_exchange_rate=c['arrival_exchange_rate'], warehouse=c['warehouse'],
                    status='ARRIVED' if arrived else 'PENDING', no_stock_sync=True, clearance_info=[], declaration_info=[])
                st.session_state.pop('_last_saved_id', None)
                ok, msg = save_schedule(data)
                if not ok:
                    msgs.append(f"{label}: 수입 건 저장 실패 - {msg}"); continue
                imp_id = st.session_state.get('_last_saved_id')
            if s_ is not None and imp_id is not None:
                pays = [{'date': s_['payment_date'], 'amount': s_['payment_amount'], 'rate': s_['exchange_rate']}] if (s_['payment_date'] or s_['payment_amount']) else []
                ok, msg = save_triangular_trade(dict(
                    import_id=imp_id, ck_code=(c['ck'] or c['gl'] or c['dj']) if c else s_['code'], origin=(c or s_)['origin'], product_name=(c or s_)['name'],
                    importer=s_['supplier'], size=s_['size'], packing=s_['packing'], open_qty=s_['open_qty'], unit=s_['unit'],
                    open_amount=s_['open_amount'], invoice_no=s_['invoice_no'] or s_['code'], eta=s_['eta'], payments=pays, note=s_['note']), None)
                if not ok:
                    msgs.append(f"{label}: 삼각 태그 저장 실패 - {msg}"); continue
            done += 1
        except Exception as e:
            msgs.append(f"{label}: 오류 - {e}")
    return done, msgs

def plan_export(items, exp_df):
    keys = set()
    if exp_df is not None and not exp_df.empty:
        for r in exp_df.itertuples():
            keys.add((_norm_code(r.ck_code), round(float(r.quantity or 0), 3), _norm_key(r.size), _norm_key(r.packing), _norm_code(r.invoice_no)))
    out = []
    for it in items:
        k = (_norm_code(it['ck_code'] or it['global_code'] or it['doojin_code']), round(it['quantity'], 3), _norm_key(it['size']), _norm_key(it['packing']), _norm_code(it['invoice_no']))
        out.append(dict(item=it, action='이미 등록됨 (건너뜀)' if k in keys else '신규 등록'))
    return out

def register_export_plan(plan):
    done, msgs = 0, []
    p_df = get_products_df()
    for pl in plan:
        if pl['action'] != '신규 등록': continue
        it = pl['item']
        label = it['ck_code'] or it['global_code'] or it['doojin_code']
        try:
            p_row, how, _ = resolve_product_full(p_df, '', it['name'], it['origin'], it['size'], it['packing'])
            pid = int(p_row['ID']) if p_row is not None else None
            note = it['note']
            if pid is None: note = (f"[품명: {it['name']}] " + note).strip()
            eta = it['expected_date']
            status = 'ARRIVED' if eta and datetime.strptime(eta, '%Y-%m-%d').date() <= get_kst_today() else 'PENDING'
            data = {k: it[k] for k in ('ck_code', 'global_code', 'doojin_code', 'supplier', 'origin', 'size', 'packing', 'quantity', 'unit', 'unit_price',
                                       'unit2', 'open_amount', 'tt_check', 'at_sight', 'open_date', 'lc_no', 'invoice_no', 'bl_no', 'etd', 'expected_date',
                                       'destination', 'payment_date', 'payment_amount', 'exchange_rate', 'balance', 'freight', 'insurance', 'declaration_info')}
            data.update(product_id=pid, open_qty=it['quantity'], note=note, status=status)
            if not data['expected_date']: data['expected_date'] = None
            ok, msg = save_schedule(data, None, 'export_schedules')
            if ok: done += 1
            else: msgs.append(f"{label}: 저장 실패 - {msg}")
        except Exception as e:
            msgs.append(f"{label}: 오류 - {e}")
    return done, msgs

def render_ledger_importer(kind):
    """수출 / 삼각무역 탭 공용: 수입장부 엑셀(25·26년)을 올려 해당 시트를 읽고, 미리보기 후 등록한다."""
    sheets = ['수출'] if kind == '수출' else ['삼각', '두진']
    with st.expander(f"📥 수입장부 엑셀에서 {kind} 건 가져오기 (25년 · 26년 수입장부)", expanded=False):
        st.caption(f"수입장부 파일의 {' / '.join(repr(x) for x in sheets)} 시트를 읽어 등록합니다. 먼저 미리보기를 확인한 뒤 '등록 실행'을 누르세요. "
                   "이미 등록된 건은 자동으로 건너뜁니다." + ("" if kind == '수출' else
                   " 삼각 건은 원가(L/C 매입) 줄 → 수입 건, 해태 판매 줄 → 삼각무역 부가정보(Tag)로 들어갑니다."))
        files = st.file_uploader("수입장부 파일 (여러 개 선택 가능)", type=['xlsx'], accept_multiple_files=True, key=f"li_{kind}_files")
        pk = f"li_{kind}_plan"
        if files and st.button("📑 파일 분석 / 미리보기", key=f"li_{kind}_scan"):
            items, notes = [], []
            for f in files:
                try:
                    wb = _load_ledger_workbook(f.getvalue())
                    for sn in sheets:
                        if sn not in wb.sheetnames: continue
                        src = f"{f.name} · {sn}"
                        if kind == '수출': items += parse_export_sheet(wb[sn], src)
                        else: items += parse_triangular_sheet(wb[sn], src)
                except Exception as e:
                    notes.append(f"{f.name}: 읽기 오류 - {e}")
            if kind == '수출': st.session_state[pk] = plan_export(items, get_schedule_data('export_schedules', 'ALL'))
            else: st.session_state[pk] = plan_triangular(items, get_schedule_data('import_schedules', 'ALL'), get_all_triangular_trades())
            for n in notes: st.error(n)
        plan = st.session_state.get(pk)
        if not plan: return
        if kind == '수출':
            prev = pd.DataFrame([{'처리': p['action'], '출처': p['item']['source'], '관리번호': p['item']['ck_code'] or p['item']['global_code'] or p['item']['doojin_code'],
                                  '수입자': p['item']['supplier'], '품명': p['item']['name'], '원산지': p['item']['origin'], '사이즈': p['item']['size'],
                                  '수량': p['item']['quantity'], '금액': p['item']['open_amount'], 'Invoice': p['item']['invoice_no'], '선적일': p['item']['etd'],
                                  'ETA': p['item']['expected_date'], '결제일': p['item']['payment_date'], '결제금액': p['item']['payment_amount']} for p in plan])
            n_new = int((prev['처리'] == '신규 등록').sum()) if not prev.empty else 0
        else:
            rows = []
            for p in plan:
                c, s_ = p['pair']['cost'], p['pair']['sale']
                rows.append({'처리': p['action'], '출처': (c or s_)['source'], '원가 관리번호': (c['code'] if c else ''), '공급자': (c['supplier'] if c else ''),
                             '품명': (c or s_)['name'], '사이즈': (c or s_)['size'], '원가 금액': (c['open_amount'] if c else None), '은행': (c['bank'] if c else ''),
                             '만기일': (c['maturity_date'] if c else None), '판매 번호': (s_['code'] if s_ else ''), '수입자(판매처)': (s_['supplier'] if s_ else ''),
                             '판매 금액': (s_['open_amount'] if s_ else None), '판매 결제일': (s_['payment_date'] if s_ else None),
                             '판매 결제금액': (s_['payment_amount'] if s_ else None)})
            prev = pd.DataFrame(rows)
            n_new = int((~prev['처리'].str.startswith(('이미', '⚠️'))).sum()) if not prev.empty else 0
        st.markdown(f"**{len(prev)}건 중 신규 등록 대상 {n_new}건**")
        st.dataframe(prev, use_container_width=True, hide_index=True, height=360)
        if n_new == 0:
            st.info("새로 등록할 건이 없습니다.")
        elif st.button(f"✅ 등록 실행 ({n_new}건)", type="primary", key=f"li_{kind}_run"):
            with st.spinner("등록 중..."):
                done, msgs = register_export_plan(plan) if kind == '수출' else register_triangular_plan(plan)
            st.session_state.pop(pk, None)
            get_schedule_data.clear()
            st.success(f"{done}건 등록 완료")
            if msgs:
                with st.expander(f"안내 / 실패 {len(msgs)}건"):
                    for m in msgs: st.write(f"- {m}")

@st.cache_data(ttl=30)
def get_audit_log(d_from, d_to):
    cols = ['ts', 'log_date', 'user_name', 'area', 'action', 'target', 'record_id', 'changes', 'note']
    try:
        with conn.session as s:
            rows = s.execute(text(f"SELECT {', '.join(cols)} FROM audit_log WHERE log_date BETWEEN :a AND :b ORDER BY ts DESC LIMIT 20000"),
                             {"a": d_from, "b": d_to}).fetchall()
        return pd.DataFrame([tuple(r) for r in rows], columns=cols)
    except Exception:
        return pd.DataFrame(columns=cols)

def audit_change_text(ch, note=None):
    """변경 내용을 '필드: 이전 → 이후' 문장으로"""
    parts = []
    for k, v in (parse_json_field(ch) if not isinstance(ch, dict) else ch).items():
        label = FIELD_KR.get(k, k)
        if isinstance(v, list) and len(v) == 2 and all(isinstance(x, str) for x in v):
            o, n = v
            parts.append(f"{label}: {o or '(없음)'} → {n or '(삭제)'}" if o else f"{label}: {n}")
        elif isinstance(v, dict) and 'rows' in v:
            parts.append(f"{label}: " + ' ; '.join(v['rows']))
    if note: parts.append(str(note))
    return ' / '.join(parts)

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
    st.title("🚢 해마팀 업무관리")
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

st.title("🚢 해마팀 업무관리")

# 탭 메뉴 정의
MENU_OPTIONS = [
    "수입진행상황",
    "수입장부 (상세)",
    "수출",
    "삼각무역",
    "수입 등록/관리",
    "결제달력",
    "해태 정산",
    "변경이력",
    "품목 관리"
]
# 품목 관리는 관리자(최승두)에게만 보인다
IS_ADMIN = str(st.session_state['import_user'].get('name', '')).strip() == '최승두'
VISIBLE_MENU = [m for m in MENU_OPTIONS if m != "품목 관리" or IS_ADMIN]

# [핵심] 네비게이션 상태 분리 (active_tab: 논리적 탭 / nav_pills: 위젯 키)
if 'active_tab' not in st.session_state:
    st.session_state['active_tab'] = VISIBLE_MENU[0]

# 탭 변경 콜백 (위젯 -> 상태 동기화). 선택된 알약을 다시 눌러 해제(None)해도 현재 탭을 유지한다.
def on_tab_change():
    v = st.session_state.get('nav_pills')
    if v in VISIBLE_MENU:
        st.session_state['active_tab'] = v

# 다른 탭에서 프로그램으로 이동 요청이 온 경우(예: 장부에서 행 선택): 위젯 생성 전에 선택값까지 함께 바꾼다.
if 'nav_goto' in st.session_state:
    _goto = st.session_state.pop('nav_goto')
    if _goto in VISIBLE_MENU:
        st.session_state['active_tab'] = _goto
        st.session_state['nav_pills'] = _goto
        request_scroll_top()
if st.session_state['active_tab'] not in VISIBLE_MENU:
    st.session_state['active_tab'] = VISIBLE_MENU[0]
if st.session_state.get('nav_pills') not in VISIBLE_MENU:   # 최초 진입 또는 선택 해제(None) 시 현재 탭으로 복원
    st.session_state['nav_pills'] = st.session_state['active_tab']

# [중요] 데이터프레임 선택 초기화용 키
if 'df_key_tracker' not in st.session_state:
    st.session_state['df_key_tracker'] = 0

# 네비게이션 (알약 버튼)
st.pills(
    "메뉴 이동",
    VISIBLE_MENU,
    selection_mode="single",
    label_visibility="collapsed",
    key="nav_pills",
    on_change=on_tab_change,
)

apply_scroll_top()

# 실제 뷰는 논리적 상태(active_tab)를 따름
selected_tab = st.session_state['active_tab']
if selected_tab == "품목 관리" and not IS_ADMIN:
    selected_tab = st.session_state['active_tab'] = VISIBLE_MENU[0]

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

    render_ledger_importer('수출')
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
    render_ledger_importer('삼각')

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
                    'ck_code': target_row.get('ck_code') or target_row.get('global_code') or target_row.get('doojin_code'),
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
                        st.markdown("<div class='form-header'>통관 정보 (필요하면 행 추가)</div>", unsafe_allow_html=True)
                        clr_data = st.session_state['clearance_list']
                        clr_cnt_key = f"clr_cnt_{rec_key}"
                        if clr_cnt_key not in st.session_state: st.session_state[clr_cnt_key] = max(1, len(clr_data))
                        new_clr_list = []
                        for i in range(st.session_state[clr_cnt_key]):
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
                        cb1, cb2, _cb3 = st.columns([1, 1, 2])
                        clr_add = cb1.form_submit_button("➕ 통관 행 추가", key=f"clr_add_{rec_key}", use_container_width=True)
                        clr_del = cb2.form_submit_button("➖ 마지막 행 삭제", key=f"clr_del_{rec_key}", use_container_width=True) if st.session_state[clr_cnt_key] > 1 else False

                        st.markdown("<div class='form-header'>수입신고 정보 (필요하면 행 추가)</div>", unsafe_allow_html=True)
                        decl_data = st.session_state['declaration_list']
                        decl_cnt_key = f"decl_cnt_{rec_key}"
                        if decl_cnt_key not in st.session_state: st.session_state[decl_cnt_key] = max(1, len(decl_data))
                        new_decl_list = []
                        for i in range(st.session_state[decl_cnt_key]):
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
                        db1, db2, _db3 = st.columns([1, 1, 2])
                        decl_add = db1.form_submit_button("➕ 신고 행 추가", key=f"decl_add_{rec_key}", use_container_width=True)
                        decl_del = db2.form_submit_button("➖ 마지막 행 삭제", key=f"decl_del_{rec_key}", use_container_width=True) if st.session_state[decl_cnt_key] > 1 else False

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

                # 통관/신고 행 추가·삭제 (폼 제출로 현재 입력값은 유지된 채 행 수만 바뀐다)
                if clr_add or clr_del or decl_add or decl_del:
                    if clr_add: st.session_state[clr_cnt_key] += 1
                    if clr_del:
                        _n = st.session_state[clr_cnt_key] - 1
                        for _p in ('clr_d', 'clr_q', 'clr_r'): st.session_state.pop(f"{_p}_{rec_key}_{_n}", None)
                        st.session_state[clr_cnt_key] = _n
                    if decl_add: st.session_state[decl_cnt_key] += 1
                    if decl_del:
                        _n = st.session_state[decl_cnt_key] - 1
                        for _p in ('decl_d', 'decl_n'): st.session_state.pop(f"{_p}_{rec_key}_{_n}", None)
                        st.session_state[decl_cnt_key] = _n
                    st.rerun()

# --- TAB 6: 결제달력 (신용장 / Usance 결제현황) ---
elif selected_tab == MENU_OPTIONS[5]:
    st.markdown("### 🗓️ 결제현황 달력 (신용장 / Usance)")
    st.caption("수입 등록/관리의 개설은행·만기일(연장 만기일이 있으면 그 날짜)을 기준으로 자동 집계합니다. "
               "결제일이 입력된 건은 회색 취소선(결제완료)으로 표시됩니다. 결제금액은 서류금액(없으면 오픈금액), 계 = 결제잔액 + 인수할인료입니다.")
    # ---- 은행별 한도 · 수수료 현황 (수입장부 자동 집계) ----
    lim_df, fee_df = get_bank_limits(), get_bank_fees()
    summ = bank_limit_summary(lim_df, lc_usage_df(get_schedule_data('import_schedules', 'ALL')), fee_df)
    st.markdown("#### 🏦 은행별 한도 · 수수료 현황")
    st.caption("남은한도 = 총한도 − 사용중. 사용중은 수입장부에서 '결제일이 입력되지 않은 L/C'(Usance / At Sight 구분, 취소 건 제외)의 서류금액(없으면 오픈금액)이며, "
               "수입장부가 바뀌면 자동으로 다시 계산됩니다. 총한도와 수수료율은 '한도 · 수수료 설정'에 입력한 값입니다.")
    if summ.empty:
        st.info("등록된 은행 한도가 없습니다. " + "아래 '⚙️ 한도 · 수수료 설정'에서 은행별 총한도와 수수료율을 입력하세요.")
    else:
        tot = summ.groupby(['company', 'kind']).agg(총한도=('총한도', 'sum'), 사용=('used', 'sum')).reset_index()
        tot = tot[tot['총한도'] > 0]
        tot['_o'] = tot['company'].map({'CK': 0, '글로벌': 1, '두진': 2}).fillna(9)
        tot = tot.sort_values(['_o', 'kind'], ascending=[True, True])
        mcols = st.columns(max(1, min(4, len(tot))))
        for i, r in enumerate(tot.itertuples()):
            mcols[i % len(mcols)].metric(f"{r.company} {r.kind} 남은한도", f"{r.총한도 - r.사용:,.0f}",
                                         f"총 {r.총한도:,.0f} · 사용 {r.사용:,.0f}", delta_color="off")
        lim_show = summ.rename(columns={'company': '업체', '구분명': '은행', 'kind': '구분', 'used': '사용중', 'n': '사용 건수'})[
            ['업체', '은행', '구분', '총한도', '사용중', '남은한도', '사용률', '사용 건수', '개설수수료(%)', '인수할인료(%)', '인수수수료(%)', '유산스이자', '선결제 환출', '비고']]
        st.dataframe(lim_show, use_container_width=True, hide_index=True, column_config={
            '총한도': st.column_config.NumberColumn('총한도', format="%.0f"), '사용중': st.column_config.NumberColumn('사용중', format="%.0f"),
            '남은한도': st.column_config.NumberColumn('남은한도', format="%.0f"),
            '사용률': st.column_config.ProgressColumn('사용률', format="%.0f%%", min_value=0, max_value=100)})
        over = summ[(summ['남은한도'] < 0) & (summ['총한도'] > 0)]
        if not over.empty:
            st.warning("⚠️ 한도를 초과한 은행이 있습니다: " + ", ".join(f"{r.company} {r.bank_key}({r.kind}) {r.남은한도:,.0f}" for r in over.itertuples()))
        if (summ['총한도'] <= 0).any():
            st.caption("총한도가 0인 행은 아직 한도가 입력되지 않은 은행입니다.")
    if True:   # 로그인한 모든 담당자가 수정 가능
        with st.expander("⚙️ 한도 · 수수료 설정", expanded=lim_df.empty):
            st.caption("은행키는 장부의 은행명을 통일하는 기준입니다(기업 / 국민 / 신한 / 우리 / 하나 / 수협 / 부산 / 농협송내 / 농협테크노). 같은 업체·은행·구분 행은 한도가 합산됩니다.")
            ed_lim = st.data_editor(lim_df.rename(columns={'limit_amt': 'limit_amt'}), num_rows="dynamic", use_container_width=True, key="bank_limit_editor", column_config={
                'company': st.column_config.SelectboxColumn('업체', options=['CK', '글로벌', '두진'], required=True),
                'bank_key': st.column_config.TextColumn('은행키', required=True), 'label': st.column_config.TextColumn('표시명'),
                'kind': st.column_config.SelectboxColumn('구분', options=['USANCE', 'AT SIGHT'], required=True),
                'limit_amt': st.column_config.NumberColumn('총한도', format="%.0f"), 'note': st.column_config.TextColumn('비고')})
            if st.button("한도 저장", key="bank_limit_save"):
                ok_b, err_b = save_bank_table('bank_limits', ed_lim, LIMIT_COLS)
                if ok_b: st.success("저장했습니다."); st.rerun()
                else: st.error(err_b)
            ed_fee = st.data_editor(fee_df, num_rows="dynamic", use_container_width=True, key="bank_fee_editor", column_config={
                'company': st.column_config.SelectboxColumn('업체', options=['CK', '글로벌', '두진'], required=True),
                'bank_key': st.column_config.TextColumn('은행키', required=True), 'label': st.column_config.TextColumn('표시명'),
                'open_fee': '개설수수료(%)', 'discount_txt': '인수할인료(%) 약', 'discount_eff': '인수할인료(%) ≒', 'accept_fee': '인수수수료(%)',
                'interest': '유산스이자(%)', 'refund_note': '선결제 환출'})
            if st.button("수수료 저장", key="bank_fee_save"):
                ok_b, err_b = save_bank_table('bank_fees', ed_fee, FEE_COLS)
                if ok_b: st.success("저장했습니다."); st.rerun()
                else: st.error(err_b)
    st.markdown("---")

    cal_all = build_pay_calendar_df(get_schedule_data('import_schedules', 'ALL'))
    if cal_all.empty:
        st.info("만기일이 입력된 수입 건이 없습니다. [수입 등록/관리]의 '결제/L/C' 탭에서 개설은행과 만기일을 입력하면 이곳에 표시됩니다.")
    else:
        today_ = get_kst_today()
        lo = min(cal_all['due'].min().to_period('M'), pd.Period(today_, 'M'))
        hi = max(cal_all['due'].max().to_period('M'), pd.Period(today_, 'M') + 12)   # 결제 예정이 없는 앞으로의 달도 선택 가능 (오늘 기준 12개월 뒤까지)
        periods = list(pd.period_range(lo, hi, freq='M'))
        cur_idx = periods.index(pd.Period(today_, 'M'))
        f1, f2, f3 = st.columns([2, 2, 2])
        sel_p = f1.selectbox("월", periods, index=cur_idx, format_func=lambda p: f"{p.year}년 {p.month:02d}월", key="paycal_month")
        sel_co = f2.radio("업체", ['전체', 'CK', '글로벌', '두진'], horizontal=True, key="paycal_co")
        incl_done = f3.checkbox("결제완료 건 포함", value=True, key="paycal_done")
        banks_all = sorted(cal_all['은행'].unique())
        sel_banks = st.multiselect("은행 (비우면 전체)", banks_all, key="paycal_banks")

        view = cal_all
        if sel_co != '전체': view = view[view['업체'] == sel_co]
        if sel_banks: view = view[view['은행'].isin(sel_banks)]
        if not incl_done: view = view[~view['완료']]
        mv = view[(view['due'].dt.year == sel_p.year) & (view['due'].dt.month == sel_p.month)]

        k1, k2, k3, k4 = st.columns(4)
        k1.metric("결제 건수", f"{len(mv)}건")
        k2.metric("결제금액", f"{mv['결제금액'].sum():,.0f}")
        k3.metric("인수할인료", f"{mv['인수할인료'].sum():,.0f}")
        k4.metric("계 (결제잔액+인수할인료)", f"{mv['계'].sum():,.0f}")

        # 은행 × 일자 결제 현황
        st.markdown("#### 🏦 은행별 일자별 결제현황 (계)")
        last_day = calendar.monthrange(sel_p.year, sel_p.month)[1]
        if mv.empty:
            st.info("해당 월에 결제 예정 건이 없습니다.")
        else:
            piv = mv.pivot_table(index='은행', columns=mv['due'].dt.day, values='계', aggfunc='sum', fill_value=0.0)
            piv = piv.reindex(columns=range(1, last_day + 1), fill_value=0.0)
            piv['합계'] = piv.sum(axis=1)
            piv.loc['합계'] = piv.sum(axis=0)
            piv.columns = [f"{c}일" if isinstance(c, (int, np.integer)) else c for c in piv.columns]
            piv = piv.replace(0, np.nan)
            st.dataframe(piv, use_container_width=True, column_config={c: st.column_config.NumberColumn(c, format="%.0f") for c in piv.columns})

        mode = st.radio("보기", ["달력 (Excel 양식)", "은행별 달력"], horizontal=True, key="paycal_mode")
        st.markdown(PAYCAL_CSS, unsafe_allow_html=True)
        bank_txt = f" · 은행: {', '.join(sel_banks)}" if sel_banks else ""
        co_txt = f" · 업체: {sel_co}" if sel_co != '전체' else ""
        if mode.startswith("달력"):
            st.markdown(pay_calendar_html(view, sel_p.year, sel_p.month, False, bank_txt + co_txt), unsafe_allow_html=True)
        else:
            if mv.empty:
                st.info("해당 월에 결제 예정 건이 없습니다.")
            for bk in sorted(mv['은행'].unique()):
                sub = mv[mv['은행'] == bk]
                with st.expander(f"🏦 {bk} — {len(sub)}건 · 계 {sub['계'].sum():,.0f}", expanded=True):
                    st.markdown(pay_calendar_html(sub, sel_p.year, sel_p.month, True, f" · 은행: {bk}"), unsafe_allow_html=True)

        if not mv.empty:
            _buf = io.BytesIO()
            mv.assign(결제일=mv['due'].dt.date).drop(columns=['due']).to_excel(_buf, index=False)
            st.download_button("⬇️ 이 달 결제내역 엑셀 다운로드", _buf.getvalue(), file_name=f"결제달력_{sel_p.year}{sel_p.month:02d}.xlsx",
                               mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")

# --- TAB 7: 해태 정산 (미정산분 전체 구역 + 수입장부 자동 크로스체크) ---
elif selected_tab == MENU_OPTIONS[6]:
    st.markdown("### 🤝 해태 정산 현황")
    st.caption("엑셀 '해태와 미정산분'의 '미정산분' 시트를 구역별로 그대로 보여주고, 수입장부(수입 · 수출 · 삼각)와 관리번호로 자동 크로스체크합니다. "
               "'앱 금액 / 앱 결제 / 앱 미결제'와 '크로스체크'는 수입장부를 수정하면 바로 다시 계산됩니다.")
    ht = get_haitai_df()
    ht_secs = get_haitai_sections()
    with st.expander("📥 정산 장부 업로드 (해태와 미정산분.xls / .xlsx)", expanded=ht.empty):
        st.caption("'미정산분' 시트의 모든 구역(★/◎ 제목)을 읽습니다. 업로드하면 기존에 올려둔 정산 장부는 전체 교체됩니다.")
        ht_file = st.file_uploader("파일 선택", type=['xls', 'xlsx'], key="haitai_upload")
        if ht_file and st.button("정산 장부 반영", type="primary", key="haitai_apply"):
            try:
                ht_rows, ht_sections = parse_haitai_ledger(ht_file.getvalue(), ht_file.name)
                ok_ht, err_ht = replace_haitai(ht_rows, ht_sections)
                if ok_ht:
                    st.success(f"{len(ht_sections)}개 구역 · {len(ht_rows)}줄 반영 완료")
                    time.sleep(1)
                    st.rerun()
                else: st.error(f"반영 실패: {err_ht}")
            except Exception as e:
                st.error(f"파일 처리 오류: {e}")

    if ht.empty or ht_secs.empty:
        st.info("정산 장부가 아직 업로드되지 않았습니다. 위에서 '해태와 미정산분' 파일을 올려주세요.")
    else:
        maps_ht = haitai_app_maps(get_schedule_data('import_schedules', 'ALL'), get_schedule_data('export_schedules', 'ALL'), get_all_triangular_trades())
        led_ht, app_only_ht = haitai_crosscheck(ht, maps_ht)

        def _short_sec(t):
            for a_, b_ in (('HAITAI SEAFOOD', '해태'), ('HAITAI SEA', '해태'), ('C.K. GLOBAL', 'CK'), ('GLOBAL SEAFOOD', '글로벌'), ('DOOJIN', '두진'),
                           ('TAE HAN COPR', '태한'), ('<-', '←'), ('->', '→')):
                t = t.replace(a_, b_)
            return re.sub(r'^[★◎]\s*', '', t).strip()[:30]

        sec_rows = ht_secs.to_dict('records')
        # 구역별 요약 (확인 필요 건수)
        summary = []
        for sec in sec_rows:
            part = led_ht[led_ht['sec_idx'] == sec['idx']]
            summary.append({'구역': _short_sec(sec['title']), '기준일': sec['asof'], '줄 수': len(part),
                            '결제금액($)': part['amount'].sum(), '수금(송금)액($)': part['received'].sum(),
                            '미수(미송금)액($)': part['receivable'].sum(),
                            '확인 필요': int((~part['크로스체크'].isin(['✅ 일치', '— 관리번호 없음'])).sum())})
        st.dataframe(pd.DataFrame(summary), use_container_width=True, hide_index=True,
                     column_config={c: st.column_config.NumberColumn(c, format="%.0f") for c in ['결제금액($)', '수금(송금)액($)', '미수(미송금)액($)']})
        pick = st.radio("구역 선택", [s_['idx'] for s_ in sec_rows], horizontal=True, key="ht_sec_pick",
                        format_func=lambda i: _short_sec(next(s_['title'] for s_ in sec_rows if s_['idx'] == i)))
        cur = next(s_ for s_ in sec_rows if s_['idx'] == pick)
        st.markdown(f"##### {cur['title']}  <span style='font-weight:400;opacity:.7'>{cur['asof']}</span>", unsafe_allow_html=True)
        render_haitai_section(cur['title'], parse_json_field(cur['headers']), led_ht[led_ht['sec_idx'] == pick], f"ht{pick}")

        st.markdown("#### 🧾 앱에는 있으나 정산 장부에 없는 해태 건")
        st.caption("수입장부의 수출자 / 수출 바이어 / 삼각 수입자에 '해태'가 들어간 건 중, 관리번호가 정산 장부 어느 구역에도 없는 건입니다.")
        if app_only_ht.empty:
            st.success("해당하는 건이 없습니다.")
        else:
            st.dataframe(app_only_ht, use_container_width=True, hide_index=True,
                         column_config={c: st.column_config.NumberColumn(c, format="%.2f") for c in ['앱 금액($)', '앱 결제($)']})

# --- TAB 8: 변경이력 (일별) ---
elif selected_tab == MENU_OPTIONS[7]:
    st.markdown("### 🧾 변경 이력 (일별)")
    st.caption("앱에서 등록 · 수정 · 삭제 · 업로드한 내용이 자동으로 기록됩니다. 누가, 언제, 무엇을 어떻게 바꿨는지(수정은 이전 → 이후 값)를 일별로 확인할 수 있습니다. "
               "이 기능이 켜진 이후의 변경부터 기록됩니다.")
    today_a = get_kst_today()
    fa, fb = st.columns([2, 3])
    rng = fa.date_input("기간", value=(today_a - timedelta(days=6), today_a), key="audit_range")
    d_from, d_to = (rng[0], rng[-1]) if isinstance(rng, (tuple, list)) and len(rng) >= 1 else (rng, rng)
    log = get_audit_log(d_from, d_to)
    if log.empty:
        st.info("해당 기간에 기록된 변경 내역이 없습니다.")
    else:
        log['시각'] = pd.to_datetime(log['ts'], utc=True).dt.tz_convert('Asia/Seoul').dt.strftime('%H:%M:%S')
        log['변경 내용'] = [audit_change_text(c, n) for c, n in zip(log['changes'], log['note'])]
        log['log_date'] = pd.to_datetime(log['log_date']).dt.date
        f1, f2, f3 = st.columns(3)
        sel_u = f1.multiselect("사용자", sorted(log['user_name'].fillna('').unique()), key="audit_users", placeholder="전체")
        sel_a = f2.multiselect("영역", sorted(log['area'].fillna('').unique()), key="audit_areas", placeholder="전체")
        sel_t = f3.multiselect("구분", sorted(log['action'].fillna('').unique()), key="audit_acts", placeholder="전체")
        kw_a = st.text_input("🔍 검색 (관리번호, 필드, 값 등)", key="audit_kw")
        v = log
        if sel_u: v = v[v['user_name'].isin(sel_u)]
        if sel_a: v = v[v['area'].isin(sel_a)]
        if sel_t: v = v[v['action'].isin(sel_t)]
        if str(kw_a or '').strip(): v = v[keyword_mask(v[['target', '변경 내용', 'user_name', 'area']], kw_a)]

        # 일별 요약: 일자 × 사용자 건수
        st.markdown("#### 📅 일별 요약")
        piv = v.pivot_table(index='log_date', columns='user_name', values='action', aggfunc='count', fill_value=0)
        piv['합계'] = piv.sum(axis=1)
        piv = piv.sort_index(ascending=False)
        piv.index = [d.strftime('%Y-%m-%d (%a)') for d in piv.index]
        piv.index.name = '일자'
        st.dataframe(piv, use_container_width=True)
        st.caption(f"기간 합계 {len(v)}건")

        out_cols = {'시각': '시각', 'user_name': '사용자', 'area': '영역', 'action': '구분', 'target': '대상', '변경 내용': '변경 내용'}
        st.markdown("#### 🗂️ 일자별 상세")
        for i, (d, part) in enumerate(sorted(v.groupby('log_date'), key=lambda x: x[0], reverse=True)):
            with st.expander(f"{d.strftime('%Y-%m-%d')} — {len(part)}건 ({', '.join(sorted(part['user_name'].fillna('').unique()))})", expanded=(i == 0)):
                st.dataframe(part[list(out_cols)].rename(columns=out_cols), use_container_width=True, hide_index=True,
                             column_config={'변경 내용': st.column_config.TextColumn('변경 내용', width='large')})

        _buf = io.BytesIO()
        with pd.ExcelWriter(_buf, engine='openpyxl') as xw:
            piv.reset_index().to_excel(xw, sheet_name='일별요약', index=False)
            v.assign(일자=v['log_date'].astype(str))[['일자'] + list(out_cols)].rename(columns=out_cols).to_excel(xw, sheet_name='상세', index=False)
        st.download_button("⬇️ 이력 엑셀 다운로드", _buf.getvalue(), file_name=f"변경이력_{d_from}_{d_to}.xlsx",
                           mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")

# --- TAB 9: 품목 관리 (관리자 전용) ---
elif selected_tab == MENU_OPTIONS[8]:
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