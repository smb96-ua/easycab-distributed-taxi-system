FROM python:3.8-slim
WORKDIR /app
COPY EC_S.py .
RUN pip install kafka-python
ENV KAFKA_BROKER=""
ENV TAXI_ID=""
CMD ["python", "EC_S.py"]
