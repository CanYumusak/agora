FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml ./
COPY agora_gateway ./agora_gateway

RUN pip install --no-cache-dir .

EXPOSE 8000

CMD ["uvicorn", "agora_gateway.main:app", "--host", "0.0.0.0", "--port", "8000"]
