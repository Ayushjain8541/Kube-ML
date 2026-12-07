# Build from the repository root: docker build -f examples/lora/Dockerfile -t kubeml-lora:1.0.0 .
FROM python:3.11-slim

WORKDIR /app
COPY python/pyproject.toml /app/sdk/pyproject.toml
COPY python/kubeml /app/sdk/kubeml
RUN pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu torch==2.8.0 \
    && pip install --no-cache-dir '/app/sdk[lora]'
COPY examples/lora/train.py /app/train.py
ENV PYTHONUNBUFFERED=1 OMP_NUM_THREADS=1 HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1
ENTRYPOINT ["python", "/app/train.py"]
