#!/bin/bash

# Validar entrada
if [ -z "$1" ]; then
  echo "Uso: $0 <TAXI_ID>"
  exit 1
fi

TAXI_ID=$1

# Si TAXI_ID es 0, eliminar orphans y salir
if [ "$TAXI_ID" -eq 0 ]; then
  echo "Eliminando contenedores huérfanos..."

  # Establecer variables de entorno por defecto para evitar errores
  export KAFKA_BROKER="localhost:9092"
  export TAXI_ID="0"
  export CENTRAL_HOST="localhost"
  export CENTRAL_PORT="5000"
  export TAXI_PORT="5000"
  export SENSOR_PORT="6000"

  # Ejecutar el comando para eliminar contenedores huérfanos
  docker-compose down --remove-orphans
  exit 0
fi

# Limitar el número de Taxis y Sensores
if [ "$TAXI_ID" -lt 1 ] || [ "$TAXI_ID" -gt 10 ]; then
  echo "Error: El ID del taxi debe estar entre 1 y 10."
  exit 1
fi


# Variables dinámicas para Taxi y Sensor
KAFKA_BROKER="192.168.210.206:29092"
CENTRAL_HOST="192.168.210.206"
CENTRAL_PORT="5000"
TAXI_PORT=$((5000 + TAXI_ID))
SENSOR_PORT=$((6000 + TAXI_ID))
REGISTRY_HOST="192.168.210.206"
REGISTRY_PORT="4000"
BASE_DIR="$(dirname "$(realpath "$0")")"
CERT_PATH="$BASE_DIR/taxi/server_cert.pem"
KEY_PATH="$BASE_DIR/taxi/server_key.pem"

# Exportar variables de entorno
export KAFKA_BROKER CENTRAL_HOST CENTRAL_PORT TAXI_ID TAXI_PORT SENSOR_PORT REGISTRY_HOST REGISTRY_PORT CERT_PATH KEY_PATH

# Detener y eliminar contenedores existentes si existen
docker rm -f taxi_${TAXI_ID} 2>/dev/null
docker-compose -p "taxi${TAXI_ID}" down 2>/dev/null

# Crear un nombre de proyecto único basado en el ID del taxi
PROJECT_NAME="taxi${TAXI_ID}"

# Iniciar Taxi con un nombre de proyecto único
echo "Iniciando Taxi $TAXI_ID en puerto $TAXI_PORT..."
docker-compose -p $PROJECT_NAME build taxi
docker-compose -p $PROJECT_NAME up --no-deps taxi
