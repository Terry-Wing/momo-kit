FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    fastapi==0.115.6 \
    uvicorn==0.34.0 \
    telethon==1.38.1 \
    python-socks[asyncio]==2.6.1 \
    httpx[socks]==0.28.1 \
    qrcode[pil]==8.0 \
    python-multipart==0.0.20

COPY app.py index.html /app/

ENV PYTHONUNBUFFERED=1
EXPOSE 8000

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
