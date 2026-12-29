FROM python:3.12-slim

WORKDIR /app

COPY simulator/requirements.txt /tmp/simulator-requirements.txt
COPY kafka/requirements.txt /tmp/kafka-requirements.txt

RUN pip install --no-cache-dir \
    -r /tmp/simulator-requirements.txt \
    -r /tmp/kafka-requirements.txt

COPY simulator/ ./simulator/
COPY kafka/ ./kafka/
COPY debezium/ ./debezium/
COPY scripts/ ./scripts/

RUN mkdir -p /app/data

ENV PYTHONUNBUFFERED=1

CMD ["python", "simulator/simulate.py"]