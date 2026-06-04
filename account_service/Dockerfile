# Same multi-stage layout as the gateway image. A separate image is intentional
# so each service can be deployed and scaled independently.
FROM python:3.11-slim AS builder
WORKDIR /build
COPY requirements.txt .
RUN pip install --user --no-cache-dir -r requirements.txt

FROM python:3.11-slim
WORKDIR /app
ENV PATH=/root/.local/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app
COPY --from=builder /root/.local /root/.local
COPY . /app/account_service/
RUN mkdir -p /data
EXPOSE 8001
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD python -c "import httpx,sys; sys.exit(0 if httpx.get('http://localhost:8001/health',timeout=2).status_code==200 else 1)"
CMD ["uvicorn", "account_service.main:app", "--host", "0.0.0.0", "--port", "8001"]
