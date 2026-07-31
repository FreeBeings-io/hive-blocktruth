# hive-blocktruth — Hive block-truth sync service.
# Single-stage slim image: psycopg[binary] + httpx ship their own wheels, so no
# system build/runtime libraries are needed.
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Install the package (deps resolved from pyproject). schema.sql ships as
# package-data, so the image is self-contained.
COPY pyproject.toml ./
COPY src ./src
RUN pip install .

COPY docker-entrypoint.sh /usr/local/bin/blocktruth-entrypoint
RUN chmod +x /usr/local/bin/blocktruth-entrypoint \
 && useradd --system --no-create-home app
USER app

# Long-running follower; config comes from the environment (see the entrypoint).
ENTRYPOINT ["blocktruth-entrypoint"]
