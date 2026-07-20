FROM python:3.11-slim

WORKDIR /app

RUN pip install confluent-kafka
RUN pip install redis

COPY . .

CMD ["python", "-u", "approver.py"]