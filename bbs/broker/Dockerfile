FROM python:3.13.7-alpine3.21

WORKDIR /app

RUN pip install --no-cache-dir pyzmq msgpack

COPY broker.py /app/broker.py
COPY pubsub_proxy.py /app/pubsub_proxy.py
COPY reference_service.py /app/reference_service.py

CMD ["python", "/app/broker.py"]
