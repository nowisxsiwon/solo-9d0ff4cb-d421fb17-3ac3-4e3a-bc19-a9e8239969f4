FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY app ./app

EXPOSE 8000

# 容器内以模块方式启动，/docs 可直接试跑。
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
