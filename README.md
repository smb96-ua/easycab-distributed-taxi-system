# 🚕 EasyCab - Sistema Distribuido de Gestión de Taxis

![Project Status](https://img.shields.io/badge/status-completed-success)
![Python](https://img.shields.io/badge/python-3.9+-blue.svg)
![Node.js](https://img.shields.io/badge/node.js-14+-green.svg)
![Docker](https://img.shields.io/badge/docker-enabled-blue.svg)
![License](https://img.shields.io/badge/license-MIT-blue.svg)

> Sistema distribuido de gestión de taxis en tiempo real desarrollado como proyecto universitario (Diciembre 2024)

## 📋 Tabla de Contenidos

- [Descripción](#-descripción)
- [Arquitectura](#-arquitectura)
- [Características](#-características)
- [Tecnologías](#-tecnologías)
- [Requisitos Previos](#-requisitos-previos)
- [Instalación](#-instalación)
- [Uso](#-uso)
- [Componentes del Sistema](#-componentes-del-sistema)
- [Comunicación](#-comunicación)
- [Capturas de Pantalla](#-capturas-de-pantalla)
- [Estructura del Proyecto](#-estructura-del-proyecto)

## 🎯 Descripción

EasyCab es un sistema distribuido completo para la gestión de servicios de taxi que simula un entorno real de operaciones. El proyecto implementa comunicación entre múltiples componentes mediante diferentes protocolos y patrones de arquitectura distribuida.

El sistema permite:
- Registro y gestión de taxis en tiempo real
- Solicitud de servicios por parte de clientes
- Asignación automática de taxis a clientes
- Monitorización del estado del tráfico mediante API externa
- Visualización del mapa en tiempo real
- Gestión de sensores para pausar taxis

## 🏗 Arquitectura

El proyecto sigue una arquitectura de microservicios con los siguientes componentes:

```
┌─────────────┐     ┌──────────────┐     ┌─────────────┐
│   Customer  │────▶│   Central    │◀────│    Taxi     │
│   (Python)  │     │   (Python)   │     │  (Python)   │
└─────────────┘     └──────────────┘     └─────────────┘
                           │                      │
                           ▼                      ▼
                    ┌─────────────┐        ┌──────────┐
                    │   Kafka     │        │ Registry │
                    │  (Mensajes) │        │ (Node.js)│
                    └─────────────┘        └──────────┘
                           │
                           ▼
                    ┌─────────────┐
                    │   Sensor    │
                    │  (Python)   │
                    └─────────────┘
```

### Patrones de Comunicación

- **REST API**: Registro de taxis (HTTPS con certificados)
- **Sockets TCP**: Comunicación Central-Taxi para órdenes
- **Apache Kafka**: Sistema de mensajería para eventos y posiciones
- **HTTP REST**: Consulta de estado de tráfico (OpenWeather API)

## ✨ Características

### 🚖 Gestión de Taxis
- Registro automático de taxis con autenticación mediante certificados
- Estados: LIBRE, OCUPADO, PARADO (por sensor)
- Movimiento autónomo en mapa 20x20
- Recálculo de rutas dinámico

### 👥 Gestión de Clientes
- Múltiples clientes simultáneos
- Solicitudes de servicio con origen y destino
- Confirmación de servicios completados

### 🎛 Central de Control
- Interfaz gráfica con Pygame
- Asignación inteligente de taxis
- Visualización en tiempo real del mapa
- Gestión de solicitudes pendientes
- Cambio de destino durante el servicio

### 🌡 Monitorización del Tráfico
- Integración con OpenWeather API
- Estado del tráfico basado en temperatura
- Pausa automática de taxis cuando tráfico = KO (temp < 0°C)

### 📊 Visualización Web
- Mapa interactivo en tiempo real
- Servidor Express.js con WebSocket
- JSON actualizado automáticamente

## 🛠 Tecnologías

### Backend
- **Python 3.9+**: Lógica principal (Central, Taxi, Customer, Sensor)
- **Node.js**: Registry API y visualizador web
- **Apache Kafka**: Sistema de mensajería distribuida
- **Express.js**: Servidor web para visualización

### Frontend
- **Pygame**: Interfaz gráfica de la Central
- **HTML/CSS/JavaScript**: Visualizador web del mapa

### Infraestructura
- **Docker & Docker Compose**: Contenedorización de servicios
- **OpenSSL**: Certificados SSL/TLS para comunicación segura
- **HTTPS**: Protocolo seguro para API REST

### APIs Externas
- **OpenWeather API**: Consulta de temperatura para estado del tráfico

## 📦 Requisitos Previos

- Docker y Docker Compose
- Python 3.9 o superior
- Node.js 14 o superior
- Apache Kafka (configurado en el host)
- Servidor X11 (para visualización en Linux)
- API Key de OpenWeather (para EC_CTC)

## 🚀 Instalación

### 1. Clonar el repositorio

```bash
git clone https://github.com/tu-usuario/easycab.git
cd easycab
```

### 2. Configurar Apache Kafka

Asegúrate de tener Kafka corriendo en `192.168.210.206:29092` o actualiza la IP en los archivos `docker-compose.yml`.

### 3. Configurar API Key de OpenWeather

Crea el archivo `EC_CTC/api_key.env`:

```env
OPENWEATHER_API_KEY=tu_api_key_aqui
DEFAULT_CITY=Madrid
PORT=3001
```

### 4. Generar Certificados SSL (si es necesario)

Los certificados ya están incluidos en el repositorio. Si necesitas regenerarlos:

```bash
cd "easycab registry/registry"
openssl req -x509 -newkey rsa:4096 -keyout server_key.pem -out server_cert.pem -days 365 -nodes -config server_cert.cnf
```

## 🎮 Uso

### Iniciar los Componentes

#### 1. Iniciar EC_Registry (Registro de Taxis)

```bash
cd "easycab registry"
docker-compose up --build
```

#### 2. Iniciar EC_Central (Central de Control)

```bash
cd "easycab central"
docker-compose up --build
```

Esto inicia:
- Central de control en el puerto 5000
- Servicio de cambio de destino
- Visualizador de mapa (puerto 3000)

#### 3. Iniciar EC_CTC (Consultor de Tráfico)

```bash
cd EC_CTC
npm install
node app.js
```

#### 4. Iniciar Taxis

```bash
cd "easycab taxi"
# Edita docker-compose.yml para configurar el número de taxis
docker-compose up --build
```

#### 5. Iniciar Customers

```bash
cd "easycab customer"
docker-compose up --build
```

### Acceder a la Visualización

- **Central Pygame**: Se abre automáticamente al iniciar la central
- **Mapa Web**: http://localhost:3000
- **Estado del Tráfico**: http://localhost:3001/traffic-status

## 🔧 Componentes del Sistema

### EC_Central (Central de Control)
- **Lenguaje**: Python
- **Puerto**: 5000
- **Funcionalidad**: 
  - Gestiona taxis y clientes
  - Asigna servicios
  - Visualiza mapa con Pygame
  - Produce/consume eventos de Kafka

### EC_Registry (Registro de Taxis)
- **Lenguaje**: Node.js
- **Puerto**: 3002 (HTTPS)
- **Funcionalidad**:
  - API REST para registro/baja de taxis
  - Autenticación con certificados SSL
  - Base de datos JSON local

### EC_DE (Digital Engine - Taxi)
- **Lenguaje**: Python
- **Funcionalidad**:
  - Registro automático en Registry
  - Movimiento autónomo
  - Recepción de órdenes de la Central
  - Comunicación con sensores

### EC_Customer (Cliente)
- **Lenguaje**: Python
- **Funcionalidad**:
  - Lee solicitudes desde archivos JSON
  - Envía peticiones a la Central vía Kafka
  - Recibe confirmaciones de servicios

### EC_S (Sensor)
- **Lenguaje**: Python
- **Funcionalidad**:
  - Consulta estado del tráfico (EC_CTC)
  - Publica estado en Kafka
  - Pausa/reanuda taxis según condiciones

### EC_CTC (Consultor de Tráfico y Clima)
- **Lenguaje**: Node.js
- **Puerto**: 3001
- **Funcionalidad**:
  - API REST para consultar estado del tráfico
  - Integración con OpenWeather API
  - Determina tráfico: OK (temp >= 0°C), KO (temp < 0°C)

### Mapa Visualizador
- **Lenguaje**: Node.js + HTML/JS
- **Puerto**: 3000
- **Funcionalidad**:
  - Servidor Express para servir mapa
  - Lee JSON actualizado por la Central
  - Visualización web del estado del sistema

## 📡 Comunicación

### Topics de Kafka

- `taxi_positions`: Posiciones de taxis
- `customer_requests`: Solicitudes de clientes
- `customer_{id}_responses`: Respuestas a clientes específicos
- `sensor_status`: Estado del tráfico desde sensores
- `central_updates`: Actualizaciones de la central al mapa

### Estructura de Mensajes

#### Solicitud de Servicio
```json
{
  "type": "service_request",
  "customer_id": "1",
  "start": {"x": 5, "y": 10},
  "destination": {"x": 15, "y": 18},
  "destination_id": "B"
}
```

#### Posición de Taxi
```json
{
  "taxi_id": "1",
  "position": [8, 12],
  "status": "OCUPADO"
}
```

## 📸 Capturas de Pantalla

### Central de Control (Pygame)
- Mapa 20x20 con calles (gris) y edificios (negro)
- Taxis: Verde (LIBRE), Amarillo (OCUPADO), Rojo (PARADO)
- Clientes: Azul
- Destinos: Púrpura
- Tabla inferior con estado de taxis

### Visualizador Web
- Mapa interactivo con estado actualizado en tiempo real
- Representación JSON del estado del sistema

## 📁 Estructura del Proyecto

```
easycab/
├── README.md
├── easycab central/
│   ├── docker-compose.yml
│   ├── central/
│   │   ├── EC_Central.py          # Central de control
│   │   ├── cambiar_destino.py     # Cambio de destino
│   │   ├── database.py            # Gestión de BD
│   │   ├── Dockerfile
│   │   └── requirements.txt
│   └── mapa-visualizador/
│       ├── server.js              # Servidor Express
│       ├── central.js
│       ├── mapas/
│       │   └── mapa_actual.json
│       └── public/
│           └── index.html
├── easycab customer/
│   ├── docker-compose.yml
│   └── customer/
│       ├── EC_Customer.py         # Cliente
│       ├── EC_Requests*.json      # Solicitudes
│       ├── EC_locations.json      # Ubicaciones
│       ├── Dockerfile
│       └── requirements.txt
├── easycab registry/
│   ├── docker-compose.yml
│   └── registry/
│       ├── EC_Registry.js         # API de registro
│       ├── server_cert.pem        # Certificado SSL
│       ├── server_key.pem         # Clave privada
│       ├── taxis_db.json          # Base de datos
│       ├── Dockerfile
│       └── package.json
├── easycab taxi/
│   ├── docker-compose.yml
│   ├── taxi/
│   │   ├── EC_DE.py               # Digital Engine
│   │   ├── EC_locations.json
│   │   ├── Dockerfile
│   │   └── requirements.txt
│   └── sensor/
│       ├── EC_S.py                # Sensor
│       ├── sensor_interface.py
│       ├── Dockerfile
│       └── requirements.txt
└── EC_CTC/
    ├── app.js                     # Consultor de tráfico
    ├── api_key.env
    └── package.json
```

## 🎓 Contexto Académico

Este proyecto fue desarrollado como proyecto final de la asignatura de Sistemas Distribuidos en diciembre de 2024. Implementa conceptos clave de:

- Arquitectura de microservicios
- Comunicación entre procesos (sockets, REST, mensajería)
- Sistemas de mensajería (Apache Kafka)
- Contenedorización con Docker
- Seguridad con certificados SSL/TLS
- Integración con APIs externas
- Procesamiento en tiempo real

## 🤝 Contribuciones

Este es un proyecto educativo completado. Si encuentras algún bug o quieres proponer mejoras, siéntete libre de abrir un issue.

## 📄 Licencia

Este proyecto está bajo la Licencia MIT. Ver el archivo `LICENSE` para más detalles.


---

⭐ Si te gusta este proyecto, ¡dale una estrella en GitHub!

**Fecha de Finalización**: Diciembre 2024
