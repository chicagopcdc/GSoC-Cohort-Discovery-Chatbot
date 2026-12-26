# syntax=docker/dockerfile:1
#
# Two images from one file: --target backend and --target frontend.
# Dependencies are installed in builder stages, so build tools and download
# caches never reach the final images. The two apps keep separate environments
# because their dependency constraints are incompatible.

FROM python:3.11-slim AS builder
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
RUN python -m venv --without-pip /venv

FROM builder AS backend-deps
# Packages the chat pipeline does not import, left out to keep the image small.
# gen3 is only needed for GUPPY_USE_CREDENTIALS=1 and the legacy /query route;
# include it with: --build-arg SKIP_PACKAGES="psycopg2|asyncpg|requests"
ARG SKIP_PACKAGES="gen3|psycopg2|asyncpg|requests"
COPY backend_requirements.txt .
RUN grep -vE "^(${SKIP_PACKAGES})==" backend_requirements.txt > /tmp/requirements.txt \
    && pip --python /venv/bin/python install -r /tmp/requirements.txt

FROM builder AS frontend-deps
COPY frontend_requirements.txt .
RUN pip --python /venv/bin/python install -r frontend_requirements.txt

FROM python:3.11-slim AS runtime
ENV PATH=/venv/bin:$PATH PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN useradd --create-home app

FROM runtime AS backend
COPY --from=backend-deps /venv /venv
COPY schema /app/schema
COPY assets/queries.js /app/assets/queries.js
# The legacy endpoints write chat_history/ next to the code.
COPY --chown=app src/backend /app/src/backend
WORKDIR /app/src/backend
USER app
EXPOSE 8000
CMD ["python", "-m", "uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]

FROM runtime AS frontend
COPY --from=frontend-deps /venv /venv
# Chainlit writes .files/ and missing translations next to the app.
COPY --chown=app src/frontend /app/src/frontend
WORKDIR /app/src/frontend
USER app
EXPOSE 8082
CMD ["python", "-m", "chainlit", "run", "chainlit_app.py", "--headless", "--host", "0.0.0.0", "--port", "8082"]
