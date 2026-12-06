FROM python:3.12-slim

WORKDIR /srv/app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

ENV DATA_DIR=/data \
    IMPORT_DIR=/imports \
    PORT=8000
RUN mkdir -p /imports
VOLUME ["/data", "/imports"]
EXPOSE 8000

CMD ["python", "-m", "app.main"]
