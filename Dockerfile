FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY impot_app.py render_start.py ./
ENV PYTHONUNBUFFERED=1 TZ=Asia/Seoul
# Render 는 PORT 환경변수를 넣어준다 (없으면 8501). DATABASE_URL 은 Render 환경변수로 설정.
CMD ["python", "render_start.py"]
