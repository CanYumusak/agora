FROM python:3.12-slim

WORKDIR /app

COPY gateway/pyproject.toml ./
COPY gateway/agora_gateway ./agora_gateway
COPY mcp/agora_mcp.py ./assets/agora_mcp.py
COPY clients/agora_listen.py ./assets/agora_listen.py
COPY skills/agora-agent/SKILL.md ./assets/SKILL.md

RUN pip install --no-cache-dir .

EXPOSE 8000

CMD ["uvicorn", "agora_gateway.main:app", "--host", "0.0.0.0", "--port", "8000"]
