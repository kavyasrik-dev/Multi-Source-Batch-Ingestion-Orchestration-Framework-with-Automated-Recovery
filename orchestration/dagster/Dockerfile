FROM python:3.12.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /workspace

COPY pyproject.toml README.md ./
COPY app ./app
COPY orchestration ./orchestration

RUN python -m pip install --no-cache-dir \
    -r orchestration/dagster/requirements.txt \
    -e .

ENTRYPOINT ["python", "-m", "orchestration.dagster.cli"]
