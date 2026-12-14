# ContextForge app image: CLI for loading Olist data and running the simulator.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install . \
    && useradd --create-home --uid 1000 forge \
    && mkdir -p /app/data && chown forge /app/data

USER forge
ENV CONTEXTFORGE_DATA_DIR=/app/data
ENTRYPOINT ["contextforge"]
CMD ["--help"]
