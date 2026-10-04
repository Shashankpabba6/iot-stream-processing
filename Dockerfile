FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY stream ./stream
COPY sql ./sql
COPY tests ./tests
RUN useradd --create-home app
USER app
CMD ["python", "-m", "stream.processor"]
