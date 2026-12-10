FROM python:3.12-slim-bookworm
ARG VERSION=dev
ENV VERSION=${VERSION} PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY current current
COPY web web
COPY drill drill
COPY rollout rollout
CMD ["python", "-m", "current.main"]
