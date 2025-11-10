# 🛠 Guía Detallada de Instalación y Configuración

Esta guía proporciona instrucciones paso a paso para configurar y ejecutar el proyecto EasyCab.

## 📋 Requisitos del Sistema

### Software Requerido

| Software | Versión Mínima | Notas |
|----------|----------------|-------|
| Docker | 20.10+ | Incluye Docker Compose |
| Python | 3.9+ | Para desarrollo local |
| Node.js | 14+ | Para componentes Node.js |
| Apache Kafka | 2.8+ | Sistema de mensajería |
| Git | 2.30+ | Control de versiones |

### Hardware Recomendado

- **CPU**: 4 cores o más
- **RAM**: 8 GB mínimo (16 GB recomendado)
- **Disco**: 10 GB de espacio libre
- **Red**: Conexión a internet para descargar dependencias

## 🔧 Configuración Inicial

### 1. Instalación de Apache Kafka

#### Opción A: Docker (Recomendado)

```bash
# Crear archivo docker-compose.yml para Kafka
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.4.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
      - "29092:29092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,PLAINTEXT_HOST://192.168.210.206:29092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

# Iniciar Kafka
docker-compose up -d
```

#### Opción B: Instalación Local

Consulta la [documentación oficial de Kafka](https://kafka.apache.org/quickstart).

### 2. Configuración de Red

#### Actualizar IPs en archivos Docker Compose

Encuentra tu IP local:

```bash
# Windows
ipconfig

# Linux/Mac
ifconfig
```

Actualiza la IP de Kafka en todos los archivos `docker-compose.yml`:
- `easycab central/docker-compose.yml`
- `easycab customer/docker-compose.yml`
- `easycab registry/docker-compose.yml`
- `easycab taxi/docker-compose.yml`

Reemplaza `192.168.210.206:29092` con tu IP real.

### 3. Configuración de API Keys

#### OpenWeather API

1. Regístrate en [OpenWeather](https://openweathermap.org/api)
2. Obtén tu API key
3. Crea `EC_CTC/api_key.env`:

```env
OPENWEATHER_API_KEY=tu_api_key_real_aqui
DEFAULT_CITY=Madrid
PORT=3001
```

### 4. Configuración de Certificados SSL

Los certificados ya están incluidos. Para regenerarlos:

```bash
cd "easycab registry/registry"

# Generar certificado y clave privada
openssl req -x509 -newkey rsa:4096 \
  -keyout server_key.pem \
  -out server_cert.pem \
  -days 365 \
  -nodes \
  -config server_cert.cnf

# Copiar certificados al directorio del taxi
cp server_cert.pem ../../"easycab taxi"/taxi/
cp server_key.pem ../../"easycab taxi"/taxi/
```

## 🚀 Orden de Inicio de Componentes

### 1️⃣ Kafka (debe estar corriendo primero)

```bash
# Verificar que Kafka esté corriendo
docker ps | grep kafka
```

### 2️⃣ Registry (Registro de Taxis)

```bash
cd "easycab registry"
docker-compose up --build
```

**Verificación**: Deberías ver "Server running on https://0.0.0.0:3002"

### 3️⃣ Central (Central de Control)

```bash
cd "easycab central"
docker-compose up --build
```

**Verificación**: 
- Se abre ventana de Pygame con el mapa
- Log muestra "Central escuchando en 0.0.0.0:5000"
- Visualizador web disponible en http://localhost:3000

### 4️⃣ CTC (Consultor de Tráfico)

```bash
cd EC_CTC
npm install
node app.js
```

**Verificación**: "Servidor EC_CTC corriendo en http://localhost:3001"

### 5️⃣ Taxis

```bash
cd "easycab taxi"
docker-compose up --build --scale taxi=3
```

**Nota**: Ajusta `--scale taxi=N` para configurar el número de taxis.

**Verificación**: 
- Logs muestran "Taxi X registrado con éxito"
- Los taxis aparecen en el mapa de la Central (verde)

### 6️⃣ Customers

```bash
cd "easycab customer"
docker-compose up --build
```

**Verificación**: 
- Logs muestran solicitudes de servicio enviadas
- Los clientes aparecen en el mapa (azul)

## 🧪 Verificación del Sistema

### Prueba de Conectividad

```bash
# Verificar Kafka topics
docker exec -it <kafka_container_id> kafka-topics --list --bootstrap-server localhost:9092

# Probar API de tráfico
curl http://localhost:3001/traffic-status

# Verificar Registry
curl -k https://localhost:3002/taxis
```

### Monitoreo de Logs

```bash
# Ver logs de un servicio específico
docker-compose logs -f central
docker-compose logs -f taxi
docker-compose logs -f customer
```

### Dashboard de Kafka (Opcional)

Usar Kafka UI para monitorear topics:

```yaml
# Agregar a tu docker-compose.yml de Kafka
kafka-ui:
  image: provectuslabs/kafka-ui:latest
  ports:
    - "8080:8080"
  environment:
    KAFKA_CLUSTERS_0_NAME: local
    KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:29092
```

Acceder en: http://localhost:8080

## 🐛 Solución de Problemas

### Problema: Kafka no se conecta

**Solución**:
- Verifica que Kafka esté corriendo: `docker ps | grep kafka`
- Verifica la IP en los docker-compose.yml
- Asegúrate de que el puerto 29092 no esté bloqueado por el firewall

### Problema: Certificados SSL inválidos

**Solución**:
- Regenera los certificados con el comando OpenSSL
- Asegúrate de copiarlos a ambos directorios (registry y taxi)
- Verifica permisos de lectura

### Problema: Taxis no aparecen en el mapa

**Solución**:
- Verifica que Registry esté corriendo
- Revisa logs del taxi: `docker-compose logs taxi`
- Confirma que la IP de Kafka sea correcta

### Problema: "Display not found" en Pygame

**Solución Linux**:
```bash
# Permitir conexiones X11
xhost +local:docker

# Exportar variable
export DISPLAY=:0
```

### Problema: OpenWeather API retorna error

**Solución**:
- Verifica tu API key en `api_key.env`
- Confirma que la ciudad sea válida
- Revisa límites de llamadas de tu plan gratuito

## 📊 Configuración Avanzada

### Cambiar Tamaño del Mapa

Edita `EC_Central.py`:

```python
NUM_FILAS, NUM_COLUMNAS = 30, 30  # Cambiar de 20x20 a 30x30
```

### Ajustar Velocidad de Taxis

Edita `EC_DE.py`:

```python
time.sleep(1)  # Cambiar delay entre movimientos
```

### Configurar Múltiples Clientes

Duplica y modifica archivos en `easycab customer/customer/`:
- `EC_Requests6.json`
- `EC_Requests7.json`
- etc.

Actualiza `docker-compose.yml` para incluir los nuevos archivos.

## 📚 Recursos Adicionales

- [Documentación de Kafka](https://kafka.apache.org/documentation/)
- [Pygame Documentation](https://www.pygame.org/docs/)
- [Docker Compose Reference](https://docs.docker.com/compose/)
- [OpenWeather API Docs](https://openweathermap.org/api)

## 💡 Consejos de Rendimiento

1. **Limita el número de taxis**: Más de 10 taxis pueden saturar el sistema
2. **Usa SSD**: Docker es más rápido en SSD
3. **Asigna recursos**: Aumenta memoria de Docker en configuración
4. **Monitorea Kafka**: Limpia topics antiguos regularmente

## ✅ Checklist de Inicio

- [ ] Kafka instalado y corriendo
- [ ] IPs actualizadas en docker-compose.yml
- [ ] API key de OpenWeather configurada
- [ ] Certificados SSL generados
- [ ] Registry iniciado y respondiendo
- [ ] Central iniciado con mapa visible
- [ ] CTC respondiendo a peticiones
- [ ] Taxis registrados y visibles
- [ ] Customers enviando solicitudes
- [ ] Servicios completándose correctamente

---

¿Problemas? Abre un issue en GitHub con los detalles.
