"""Render(또는 Docker) 시작 스크립트.

환경변수 DATABASE_URL(Supabase 접속 문자열)로 .streamlit/secrets.toml 을 만든 뒤 Streamlit 을 실행한다.
앱 코드는 로컬/Streamlit Cloud 와 같은 방식(st.connection("supabase"))을 그대로 쓰므로 수정할 필요가 없다.
비밀값은 호스팅 서비스의 환경변수에만 두고 깃에 올리지 않는다.
"""
import json
import os
import sys
from pathlib import Path


def normalize(url: str) -> str:
    """SQLAlchemy 가 인식하도록 드라이버를 psycopg2 로 고정한다 (postgres:// 도 처리)."""
    for old in ("postgresql://", "postgres://"):
        if url.startswith(old):
            return "postgresql+psycopg2://" + url[len(old):]
    return url


def write_secrets(url: str, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    # json.dumps 는 TOML 기본 문자열과 호환되는 따옴표/이스케이프를 만든다
    path.write_text(f'[connections.supabase]\ndialect = "postgresql"\nurl = {json.dumps(normalize(url))}\n', encoding="utf-8")


def main() -> None:
    url = os.environ.get("DATABASE_URL", "").strip()
    if not url:
        sys.exit("DATABASE_URL 환경변수가 없습니다. Render > Environment 에서 Supabase 접속 문자열을 설정하세요.")
    write_secrets(url, Path(__file__).resolve().parent / ".streamlit" / "secrets.toml")
    port = os.environ.get("PORT", "8501")
    os.execvp("streamlit", [
        "streamlit", "run", "impot_app.py",
        "--server.port", port, "--server.address", "0.0.0.0", "--server.headless", "true",
        "--browser.gatherUsageStats", "false",
    ])


if __name__ == "__main__":
    main()
