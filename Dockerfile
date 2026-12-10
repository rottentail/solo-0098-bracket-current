FROM python:3.12-slim-bookworm
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY current current
COPY web web
COPY drill drill
COPY audit audit
CMD ["python", "-m", "current.main"]
