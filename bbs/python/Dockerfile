FROM python:3.13.7-alpine3.21

WORKDIR /app

RUN pip install --no-cache-dir pyzmq msgpack

COPY server.py /app/server.py
COPY client.py /app/client.py
