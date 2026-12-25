FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY proto/ proto/
COPY scripts/generate_proto.py scripts/generate_proto.py
RUN python scripts/generate_proto.py

COPY node/ node/

EXPOSE 5000
CMD ["python", "-m", "node.server"]
