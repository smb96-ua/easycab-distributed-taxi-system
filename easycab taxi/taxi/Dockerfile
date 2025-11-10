FROM python:3.9-slim

RUN apt-get update && apt-get install -y \
    python3-pip \
    python3-dev \
    libsdl2-dev \
    libsdl2-image-dev \
    libsdl2-mixer-dev \
    libsdl2-ttf-dev \
    x11-apps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && pip list

COPY . .

ENV KAFKA_BROKER=""
ENV TAXI_ID=""
ENV CENTRAL_HOST=""
ENV CENTRAL_PORT=""

CMD ["python", "EC_DE.py"]
