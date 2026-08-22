FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
RUN groupadd -r caia && useradd -r -g caia -u 10130 caia
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
USER caia
EXPOSE 9130
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:9130/healthz',timeout=3).status==200 else 1)"
CMD ["uvicorn","app.main:app","--host","0.0.0.0","--port","9130","--workers","1"]
