# EasyCab

EasyCab es un sistema completo de gestión y despacho de taxis desarrollado en diciembre de 2024. Simula un servicio de taxi del mundo real con diferentes componentes que se comunican entre sí.

## Características

*   **Servidor Central:** Gestiona los taxis y los clientes, asignando viajes y rastreando ubicaciones.
*   **Aplicación para Clientes:** Permite a los clientes solicitar taxis.
*   **Aplicación para Taxis:** Permite a los taxistas aceptar viajes y actualizar su estado.
*   **Servicio de Registro:** Gestiona el registro de nuevos taxis.
*   **Visualizador de Mapa:** Muestra la ubicación en tiempo real de los taxis en un mapa.
*   **Contenerizado:** Todos los servicios están contenerizados usando Docker para un fácil despliegue y escalabilidad.

## Estructura del Proyecto

El proyecto está dividido en varios microservicios:

*   `easycab central/`: El servidor central que orquesta el sistema.
*   `easycab customer/`: La aplicación orientada al cliente.
*   `easycab registry/`: El servicio para el registro de taxis.
*   `easycab taxi/`: La aplicación para los taxistas.
*   `EC_CTC/`: Un componente de comando y control.

## Tecnologías Utilizadas

*   Python
*   Node.js
*   Docker
*   WebSockets (para actualizaciones en tiempo real)

## Instalación

Cada servicio está contenerizado y puede ser construido y ejecutado usando `docker-compose`.

```bash
# Para cada servicio (central, customer, registry, taxi)
cd easycab <nombre_del_servicio>
docker-compose up --build
```

## Uso

Una vez que los servicios están en funcionamiento, puedes interactuar con ellos a través de sus respectivas interfaces. El `map-visualizer` proporciona una interfaz web para ver los taxis en un mapa.
