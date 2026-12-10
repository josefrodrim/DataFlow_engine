# DataFlow Engine runtime image (CLI + REST API + dashboard).
FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

WORKDIR /app
COPY pyproject.toml uv.lock README.md LICENSE ./
RUN uv sync --frozen --no-dev --all-extras --no-install-project
COPY src ./src
COPY dashboard ./dashboard
COPY examples ./examples
RUN uv sync --frozen --no-dev --all-extras

RUN useradd --create-home --uid 1000 dataflow && mkdir -p /workspace && chown dataflow /workspace
USER dataflow
ENV PATH="/app/.venv/bin:$PATH"
WORKDIR /workspace

EXPOSE 8000 8501
ENTRYPOINT ["dataflow"]
CMD ["--help"]
