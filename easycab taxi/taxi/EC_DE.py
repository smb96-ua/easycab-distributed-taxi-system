import socket
import argparse
import os
import json
import threading
import time
import logging
import pygame
import requests
from kafka import KafkaProducer, KafkaConsumer

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


class EC_DE:
    def __init__(self, central_host, central_port, kafka_server, taxi_id, registry_url, cert_path, key_path):
        self.central_host = central_host
        self.central_port = int(central_port)
        self.kafka_server = kafka_server
        self.taxi_id = taxi_id
        self.registry_url = registry_url
        self.cert_path = cert_path
        self.key_path = key_path
        self.position = [1, 1]
        self.status = 'LIBRE'
        self.paused = False
        self.has_customer = False
        self.current_destination = None
        self.original_destination = None

        self.producer = KafkaProducer(
            bootstrap_servers=[kafka_server],
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )

        threading.Thread(target=self.receive_orders, daemon=True).start()
        threading.Thread(target=self.listen_sensor_status, daemon=True).start()


    def register_taxi(self):
        try:
            response = requests.post(
                f"{self.registry_url}/taxis",
                json={"id": self.taxi_id},
                cert=("/app/server_cert.pem", "/app/server_key.pem"),
                verify="/app/server_cert.pem"  # Validar el servidor con el certificado
            )

            if response.status_code == 201:
                logging.info(f"Taxi {self.taxi_id} registrado con éxito.")
                return True
            else:
                logging.error(f"Error al registrar taxi: {response.json()}")
                return False
        except Exception as e:
            logging.error(f"Error de conexión al registro: {e}", exc_info=True)
            return False

    def deregister_taxi(self):
        try:
            response = requests.delete(
                f"{self.registry_url}/taxis/{self.taxi_id}",
                json={"id": self.taxi_id},
                cert=("/app/server_cert.pem", "/app/server_key.pem"),
                verify="/app/server_cert.pem"  # Validar el servidor con el certificado
            )

            if response.status_code == 200:
                logging.info(f"Taxi {self.taxi_id} dado de baja con éxito.")
                return True
            else:
                try:
                    error_data = response.json()
                except ValueError:
                    error_data = response.text
                logging.error(f"Error al dar de baja el taxi: {error_data}")
                return False
        except Exception as e:
            logging.error(f"Error de conexión al registro: {e}", exc_info=True)
            return False

    def check_registration(self):
        try:
            response = requests.get(
                f"{self.registry_url}/taxis/{self.taxi_id}",
                cert=("/app/server_cert.pem", "/app/server_key.pem"),
                verify="/app/server_cert.pem"  # Validar el servidor con el certificado
            )

            if response.status_code == 200:
                logging.info(f"Taxi {self.taxi_id} ya registrado.")
                return True
            elif response.status_code == 404:
                logging.info(f"Taxi {self.taxi_id} no registrado.")
                return False
            else:
                logging.error(f"Error al verificar el registro: {response.json()}")
                return False
        except Exception as e:
            logging.error(f"Error de conexión al registro: {e}", exc_info=True)
            return False

    def show_menu(self):
        pygame.init()
        screen = pygame.display.set_mode((600, 400))
        pygame.display.set_caption(f"Menu EC_DE- Taxi {self.taxi_id}")
        font = pygame.font.Font(None, 36)

        menu_options = ["1. Registrar Taxi", "2. Dar de Baja Taxi", "3. Autenticar Taxi", "4. Salir"]
        selected_option = 0

        running = True
        while running:
            screen.fill((0, 0, 0))
            for i, option in enumerate(menu_options):
                color = (255, 255, 255) if i == selected_option else (100, 100, 100)
                text = font.render(option, True, color)
                screen.blit(text, (50, 100 + i * 50))

            pygame.display.flip()

            for event in pygame.event.get():
                if event.type == pygame.QUIT:
                    pygame.quit()
                    exit()

                if event.type == pygame.KEYDOWN:
                    if event.key == pygame.K_UP:
                        selected_option = (selected_option - 1) % len(menu_options)
                    elif event.key == pygame.K_DOWN:
                        selected_option = (selected_option + 1) % len(menu_options)
                    elif event.key == pygame.K_RETURN:
                        if selected_option == 0:  # Registrar Taxi
                            self.register_taxi()
                        elif selected_option == 1:  # Dar de Baja Taxi
                            self.deregister_taxi()
                        elif selected_option == 2:  # Autenticar
                            if self.check_registration():
                                self.authenticate()
                                time.sleep(1)
                            else:
                                logging.error("El taxi no se encuentra registrado. No se puede autenticar.")
                        elif selected_option == 3:  # Salir
                            running = False
                        #Añadir otra opcion que sea para autenticar, si no esta registrado, no puede autenticar
    def authenticate(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.connect((self.central_host, self.central_port))
            auth_message = json.dumps({'type': 'taxi_auth', 'taxi_id': self.taxi_id})
            s.send(auth_message.encode('utf-8'))
            response = json.loads(s.recv(1024).decode('utf-8'))
            if response.get('status') == 'OK':
                self.token = response['token']  # Almacena el token
                logging.info(f"Taxi {self.taxi_id} autenticado con token {self.token}.")
            else:
                logging.error(f"Fallo en la autenticación para taxi {self.taxi_id}.")

    def get_coordinates_from_id(self, destination_id):
        coordinates_map = {
            'A': [1, 10],
            'B': [10, 10],
            'C': [20, 10],
            'D': [20, 15],
            'E': [10, 15],
            'F': [1, 15],
            'G': [1, 20],
            'H': [10, 20],
            'I': [20, 20],
        }
        return coordinates_map.get(destination_id)

    def receive_orders(self):
        consumer = KafkaConsumer(
            f'taxi_{self.taxi_id}_orders',
            bootstrap_servers=[self.kafka_server],
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            group_id=f'taxi_{self.taxi_id}_group'
        )

        for message in consumer:
            order = message.value
            if order['type'] == 'toggle_status':
                self.toggle_status()
            elif order['type'] == 'return_to_central':
                if not self.has_customer:
                    self.status = 'VOLVIENDO_A_CENTRAL'
                    threading.Thread(target=self.move_to, args=([1, 1], None), daemon=True).start()
                    self.token = None
                    logging.info(f"Taxi {self.taxi_id} regresando a la central")
                else:
                    logging.info(f"Taxi {self.taxi_id} no puede regresar a la central porque está asignado a un cliente.")
            elif order['type'] == 'move_to' and not self.paused and self.status != 'VOLVIENDO_A_CENTRAL':
                self.has_customer = True
                pickup = order['pickup']
                destination = order['destination']
                self.current_destination = destination
                logging.info(f"Taxi {self.taxi_id} moviéndose a recoger cliente en {pickup} y luego a destino {destination}")
                threading.Thread(target=self.move_to, args=(pickup, destination), daemon=True).start()
            elif order['type'] == 'cambiar_destino' and not self.paused:
                if self.has_customer:
                    rejection_message = {
                        'type': 'cambiar_destino_response',
                        'taxi_id': self.taxi_id,
                        'status': 'RECHAZADO',
                        'motivo': 'Taxi ocupado con cliente asignado'
                    }
                    self.producer.send('cambiar_destino_responses', rejection_message)
                    logging.info(f"Taxi {self.taxi_id} no puede cambiar destino: cliente asignado.")
                    continue
                
                temp_destination = self.get_coordinates_from_id(order['destino_temporal'])
                if temp_destination:
                    if not self.original_destination:
                        self.original_destination = self.current_destination
                    self.current_destination = temp_destination
                    logging.info(f"Taxi {self.taxi_id} desviándose temporalmente al destino {temp_destination}")
                    threading.Thread(target=self.move_to, args=(None, temp_destination), daemon=True).start()
                else:
                    logging.error(f"Destino temporal {order['destino_temporal']} no válido.")

    def move_to(self, pickup, destination):
        if pickup:
            self.status = 'EN_RUTA'
            self.update_position(pickup)
            if self.status == 'INACTIVO':
                return
            logging.info(f"Taxi {self.taxi_id} ha llegado al cliente en {pickup}")
        
        if destination:
            if isinstance(destination, list) and len(destination) == 2:
                self.status = 'EN_RUTA'
                self.update_position(destination)
                if self.status == 'INACTIVO':
                    return
                logging.info(f"Taxi {self.taxi_id} ha llegado al destino {destination}")
            else:
                logging.error(f"Destino no válido: {destination}")
                return
        
        if destination == self.current_destination and self.original_destination:
            logging.info(f"Taxi {self.taxi_id} retomando el camino al destino original {self.original_destination}")
            self.current_destination = self.original_destination
            self.original_destination = None
            threading.Thread(target=self.move_to, args=(None, self.current_destination), daemon=True).start()
        else:
            self.status = 'FINALIZADO'
            self.send_position_update()
            time.sleep(2)
            self.status = 'LIBRE'
            self.has_customer = False
            self.current_destination = None
            self.send_position_update()
            logging.info(f"Taxi {self.taxi_id} ahora está libre para nuevas solicitudes")

    def toggle_status(self):
        self.paused = not self.paused
        if self.paused:
            self.previous_status = self.status
            self.status = 'INACTIVO'
        else:
            self.status = self.previous_status if hasattr(self, 'previous_status') else 'LIBRE'
        self.send_position_update()
        logging.info(f"Estado de taxi {self.taxi_id} cambiado a {self.status}")

    def listen_sensor_status(self):
        consumer = KafkaConsumer(
            'sensor_status',
            bootstrap_servers=[self.kafka_server],
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            group_id=f'taxi_sensor_group_{self.taxi_id}'
        )

        for message in consumer:
            data = message.value
            if data['taxi_id'] == self.taxi_id:
                sensor_status = data['status']
                if sensor_status == 'KO' and not self.paused:
                    self.previous_status = self.status
                    self.toggle_status()
                    logging.info(f"Taxi {self.taxi_id} recibió KO del sensor: cambiado a INACTIVO")
                elif sensor_status == 'OK' and self.paused:
                    self.status = self.previous_status
                    self.paused = False
                    self.send_position_update()
                    logging.info(f"Taxi {self.taxi_id} reanudado a {self.status} tras recibir OK del sensor.")

    def update_position(self, target_position):
        grid_size = 20
        x, y = self.position
        target_x, target_y = target_position
        
        while (x, y) != (target_x, target_y):
            if self.paused:
                logging.info(f"Taxi {self.taxi_id} en pausa en {self.position}. Esperando reanudación.")
                while self.paused:
                    time.sleep(1)

            if x != target_x:
                if (target_x - x) % grid_size > (x - target_x) % grid_size:
                    x = x - 1 if x > 1 else grid_size
                else:
                    x = x + 1 if x < grid_size else 1
            
            if y != target_y:
                if (target_y - y) % grid_size > (y - target_y) % grid_size:
                    y = y - 1 if y > 1 else grid_size
                else:
                    y = y + 1 if y < grid_size else 1

            self.position = [x, y]
            self.send_position_update()
            time.sleep(1)

    def send_position_update(self):
        if self.token:
            position_update = {
                'type': 'taxi_position',
                'taxi_id': self.taxi_id,
                'position': self.position,
                'status': self.status,
                'token': self.token
            }
            self.producer.send('taxi_positions', position_update)
            logging.info(f"Posición actualizada: Taxi {self.taxi_id}, {self.position}, Estado: {self.status}")
        else:
            logging.warning(f"No se puede enviar la posición: Taxi {self.taxi_id} no autenticado.")

    def start(self):
        self.show_menu()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--central_host", required=True, help="Dirección de la central")
    parser.add_argument("--central_port", required=True, help="Puerto de la central")
    parser.add_argument("--kafka_server", required=True, help="Servidor Kafka")
    parser.add_argument("--taxi_id", required=True, help="ID del taxi")
    parser.add_argument("--registry_url", required=True, help="URL de EC_Registry")
    parser.add_argument("--cert_path", required=True, help="Ruta al certificado del cliente")
    parser.add_argument("--key_path", required=True, help="Ruta a la clave privada del cliente")
    args = parser.parse_args()

    ec_de = EC_DE(
        args.central_host,
        args.central_port,
        args.kafka_server,
        args.taxi_id,
        args.registry_url,
        args.cert_path,
        args.key_path
    )

    ec_de.start()

