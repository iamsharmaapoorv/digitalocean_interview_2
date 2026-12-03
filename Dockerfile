# One image, three entrypoints: jobq-api, jobq-worker, jobq-migrate.
# Dependencies come from uv.lock, so every build installs the same versions.

FROM python:3.12-slim AS base
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH="/opt/venv/bin:$PATH"
COPY --from=ghcr.io/astral-sh/uv:0.13.12 /uv /usr/local/bin/uv
WORKDIR /app

# Dev image: runtime and dev dependencies plus the source tree. Used for tests and linting.
FROM base AS dev
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-install-project
COPY . .
RUN uv sync --frozen
CMD ["pytest"]

# Build the runtime virtualenv without dev dependencies.
FROM base AS build
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
RUN uv sync --frozen --no-dev --no-editable

# Runtime image: virtualenv and migrations only, running as a non-root user.
FROM python:3.12-slim AS runtime
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:$PATH"
RUN useradd --system --uid 10001 --no-create-home jobq
WORKDIR /app
COPY --from=build /opt/venv /opt/venv
COPY migrations ./migrations
USER jobq
EXPOSE 8080
CMD ["jobq-api"]
