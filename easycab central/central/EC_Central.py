import os
import socket
import threading
import json
import pygame
from kafka import KafkaProducer, KafkaConsumer
import logging
import time
import uuid

os.environ['SDL_AUDIODRIVER'] = 'dummy'

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

ANCHO_VENTANA, ALTO_VENTANA = 800, 800
NUM_FILAS, NUM_COLUMNAS = 20, 20  
MARGEN = 2 
TAM = 23
NEGRO, BLANCO, VERDE, ROJO, AZUL, AMARILLO, PURPURA = (0, 0, 0), (255, 255, 255), (0, 255, 0), (255, 0, 0), (0, 0, 255), (255, 255, 0), (128, 0, 128)
ALTURA_TABLA = 200  

class EC_Central:
    def __init__(self, host, port, kafka_server):
        self.host = host
        self.port = port
        self.kafka_server = kafka_server
        self.taxis = {}
        self.customers = {}
        self.pending_requests = []
        self.lock = threading.Lock()
        self.needs_update = threading.Event()
        self.needs_update.set()
        self.start_periodic_status_check()

        
        self.producer = KafkaProducer(
            bootstrap_servers=[kafka_server],
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )
        
        self.producer = KafkaProducer(bootstrap_servers=[kafka_server], value_serializer=lambda x: json.dumps(x).encode('utf-8'))
        threading.Thread(target=self.taxi_position_consumer, daemon=True).start()
        threading.Thread(target=self.customer_request_consumer, daemon=True).start()
        threading.Thread(target=self.sensor_status_consumer, daemon=True).start()
        
        threading.Thread(target=self.send_central_update, daemon=True).start()
        pygame.init()
        os.environ['SDL_VIDEO_X11_NO_MITSHM'] = '1'
        self.screen = pygame.display.set_mode((ANCHO_VENTANA, ALTO_VENTANA))
        pygame.display.set_caption("Central de Taxis")

        threading.Thread(target=self.run_pygame_loop, daemon=True).start()
   
    def send_central_update(self):
        while True:
            with self.lock:
                update_data = {
                    'taxis': self.taxis,
                    'customers': self.customers
                }
                
                # Guarda el archivo en /app/mapas dentro del contenedor
                with open('/app/mapas/mapa_actual.json', 'w') as mapa_file:
                    json.dump(update_data, mapa_file, indent=4)
                    logging.info("Mapa actualizado guardado en /app/mapas/mapa_actual.json")

            self.producer.send('central_update', update_data)
            time.sleep(1)
    
    def run_pygame_loop(self):
        running = True
        while running:
            if self.needs_update.is_set():
                self.draw_map()
                self.draw_table()
                self.needs_update.clear()
            
            for event in pygame.event.get():
                if event.type == pygame.QUIT:
                    running = False
                elif event.type == pygame.MOUSEBUTTONDOWN:
                    self.handle_taxi_click(event.pos)

            pygame.display.flip()
            pygame.time.Clock().tick(60)

        pygame.quit()

    def start_taxi_threads(self):
        for taxi_id in self.taxis.keys():
            threading.Thread(target=self.manage_taxi_state, args=(taxi_id,), daemon=True).start()
    
    def manage_taxi_state(self, taxi_id):
        while True:
            with self.lock:
                taxi_data = self.taxis.get(taxi_id, None)
                if taxi_data:
                    status = taxi_data['status']
                    if status == 'EN_RUTA' and not taxi_data.get('carrying_customer'):
                        logging.warning(f"Taxi {taxi_id} está en un estado inconsistente. Actualizando a LIBRE.")
                        taxi_data['status'] = 'LIBRE'
                    elif status == 'LIBRE' and taxi_data.get('carrying_customer'):
                        logging.info(f"Taxi {taxi_id} ha recogido un cliente, actualizando a EN_RUTA.")
                        taxi_data['status'] = 'EN_RUTA'
            time.sleep(1)

    def start(self):
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.bind((self.host, self.port))
        server_socket.listen(5)
        logging.info(f"Central escuchando en {self.host}:{self.port}")
        self.start_taxi_threads()
        threading.Thread(target=self.server_loop, args=(server_socket,), daemon=True).start()

        while True:
            time.sleep(1)

    def sensor_status_consumer(self):
        consumer = KafkaConsumer(
            'sensor_status',
            bootstrap_servers=[self.kafka_server],
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            group_id='central_sensor_group'
        )

        for msg in consumer:
            data = msg.value
            taxi_id = data['taxi_id']
            sensor_status = data['status']
            
            with self.lock:
                if taxi_id in self.taxis:
                    if sensor_status == "KO":
                        self.taxis[taxi_id]['status'] = "INACTIVO"
                        logging.info(f"Estado de taxi {taxi_id} cambiado a INACTIVO por KO del sensor.")
                    elif sensor_status == "OK" and self.taxis[taxi_id]['status'] == "INACTIVO":
                        self.taxis[taxi_id]['status'] = "LIBRE"
                        logging.info(f"Estado de taxi {taxi_id} reanudado a LIBRE tras recibir OK del sensor.")
                    
                    self.needs_update.set()

    def server_loop(self, server_socket):
        while True:
            client_socket, address = server_socket.accept()
            threading.Thread(target=self.handle_client, args=(client_socket, address), daemon=True).start()

    def handle_client(self, client_socket, address):
        try:
            data = client_socket.recv(1024).decode('utf-8')
            message = json.loads(data)
            if message['type'] == 'taxi_auth':
                self.authenticate_taxi(client_socket, message)
            elif message['type'] == 'sensor_data':
                self.update_taxi_status(message)
        except Exception as e:
            logging.error(f"Error al manejar cliente: {e}")
        finally:
            client_socket.close()
    
    def handle_taxi_click(self, mouse_pos):
        with self.lock:
            for taxi_id, taxi_data in self.taxis.items():
                position = taxi_data['position']
                rect = pygame.Rect((TAM + MARGEN) * (position[1] - 1) + MARGEN,
                                   (TAM + MARGEN) * (position[0] - 1) + MARGEN,
                                   TAM, TAM)

                if rect.collidepoint(mouse_pos):
                    if pygame.mouse.get_pressed()[2]: 
                        if taxi_data['status'] != 'EN_RUTA' and taxi_data.get('carrying_customer') is None:
                            return_to_central_msg = {'type': 'return_to_central', 'token': taxi_data['token']}
                            self.producer.send(f'taxi_{taxi_id}_orders', return_to_central_msg)
                            taxi_data['status'] = 'VOLVIENDO_A_CENTRAL'
                            taxi_data['token'] = None  # Invalida el token
                            logging.info(f"Taxi {taxi_id} recibió la orden de volver a la central")
                            self.needs_update.set()
                        else:
                            logging.info(f"Taxi {taxi_id} no puede volver a la central porque está en ruta con un cliente.")
                    
                    elif pygame.mouse.get_pressed()[0]:
                        toggle_message = {'type': 'toggle_status'}
                        self.producer.send(f'taxi_{taxi_id}_orders', toggle_message)
                        
                        if taxi_data['status'] != 'INACTIVO':
                            taxi_data['previous_status'] = taxi_data['status']
                            taxi_data['status'] = 'INACTIVO'
                        else:
                            taxi_data['status'] = taxi_data.get('previous_status', 'LIBRE')
                        
                        logging.info(f"Estado de taxi {taxi_id} cambiado a {taxi_data['status']}")
                        self.needs_update.set()


    def authenticate_taxi(self, client_socket, message):
        taxi_id = message['taxi_id']
        with self.lock:
            token = str(uuid.uuid4())  # Genera un token único
            self.taxis[taxi_id] = {'position': [1, 1], 'status': 'LIBRE', 'token': token}
        response = {'status': 'OK', 'message': 'Autenticado', 'token': token}
        client_socket.send(json.dumps(response).encode('utf-8'))
        logging.info(f"Taxi {taxi_id} autenticado con token {token}.")
        self.needs_update.set()
    
    def update_taxi_status(self, message):
        taxi_id = message['taxi_id']
        status = message['status']
        
        with self.lock:
            if taxi_id in self.taxis:
                if status == 'KO':
                    self.taxis[taxi_id]['status'] = 'INACTIVO'
                    logging.info(f"Estado de taxi {taxi_id} cambiado a INACTIVO debido a KO del sensor.")
                elif status == 'OK':
                    if self.taxis[taxi_id]['status'] == 'INACTIVO':
                        self.taxis[taxi_id]['status'] = 'LIBRE'
                        logging.info(f"Estado de taxi {taxi_id} reanudado a LIBRE tras recibir OK del sensor.")
                else:
                    self.taxis[taxi_id]['status'] = status if self.taxis[taxi_id]['status'] != 'INACTIVO' else self.taxis[taxi_id]['status']
            
            self.needs_update.set()
    
    def draw_map(self):
        self.screen.fill(NEGRO)
        
        for row in range(1, NUM_FILAS + 1):
            for col in range(1, NUM_COLUMNAS + 1):
                pygame.draw.rect(self.screen, BLANCO, [
                    (TAM + MARGEN) * (col - 1) + MARGEN,
                    (TAM + MARGEN) * (row - 1) + MARGEN,
                    TAM, TAM
                ])

        with self.lock:
            for taxi_id, taxi_data in self.taxis.items():
                position = taxi_data['position']
                status = taxi_data['status']

                color = VERDE if status == 'EN_RUTA' else ROJO if status == 'LIBRE' else PURPURA
                pygame.draw.rect(self.screen, color, [
                    (TAM + MARGEN) * (position[1] - 1) + MARGEN,
                    (TAM + MARGEN) * (position[0] - 1) + MARGEN,
                    TAM, TAM
                ])

                font = pygame.font.Font(None, 24)
                if 'carrying_customer' in taxi_data:
                    customer_letter = chr(96 + int(taxi_data['carrying_customer']))
                    taxi_text = f"{taxi_id}{customer_letter}"
                else:
                    taxi_text = str(taxi_id) if status != 'INACTIVO' else f"{taxi_id}!"

                text = font.render(taxi_text, True, NEGRO)
                text_rect = text.get_rect(center=((TAM + MARGEN) * (position[1] - 1) + MARGEN + TAM // 2,
                                                  (TAM + MARGEN) * (position[0] - 1) + MARGEN + TAM // 2))
                self.screen.blit(text, text_rect)

            for customer_id, customer_data in self.customers.items():
                start_pos = customer_data.get('start_pos')
                destination = customer_data['destination']
                destination_id = customer_data['destination_id']

                if start_pos:
                    pygame.draw.rect(self.screen, AMARILLO, [
                        (TAM + MARGEN) * (start_pos[1] - 1) + MARGEN,
                        (TAM + MARGEN) * (start_pos[0] - 1) + MARGEN,
                        TAM, TAM
                    ])
                    start_text = font.render(chr(96 + int(customer_id)), True, NEGRO)
                    start_text_rect = start_text.get_rect(center=((TAM + MARGEN) * (start_pos[1] - 1) + MARGEN + TAM // 2,
                                                                  (TAM + MARGEN) * (start_pos[0] - 1) + MARGEN + TAM // 2))
                    self.screen.blit(start_text, start_text_rect)
                
                pygame.draw.rect(self.screen, AZUL, [
                    (TAM + MARGEN) * (destination[1] - 1) + MARGEN,
                    (TAM + MARGEN) * (destination[0] - 1) + MARGEN,
                    TAM, TAM
                ])
                dest_text = font.render(destination_id, True, NEGRO)
                dest_text_rect = dest_text.get_rect(center=((TAM + MARGEN) * (destination[1] - 1) + MARGEN + TAM // 2,
                                                            (TAM + MARGEN) * (destination[0] - 1) + MARGEN + TAM // 2))
                self.screen.blit(dest_text, dest_text_rect)

        pygame.display.flip()

    def taxi_position_consumer(self):
        consumer = KafkaConsumer(
            'taxi_positions',
            bootstrap_servers=[self.kafka_server],
            group_id='central_group',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )

        for msg in consumer:
            data = msg.value
            taxi_id, position, status, token = data['taxi_id'], data['position'], data['status'], data['token']
            
            with self.lock:
                if taxi_id in self.taxis and self.taxis[taxi_id]['token'] == token:
                    taxi_data = self.taxis[taxi_id]
                    taxi_data['position'] = position

                    if status == 'VOLVIENDO_A_CENTRAL' and position == [1, 1]:
                        taxi_data['status'] = 'LIBRE'
                        logging.info(f"Taxi {taxi_id} ha regresado a la central y está ahora LIBRE.")
                    elif status == 'FINALIZADO':
                        self.handle_trip_completion(taxi_id, position)
                    else:
                        taxi_data['status'] = status if status != 'LIBRE' else taxi_data['status']

                    logging.info(f"Actualizada posición y estado para taxi {taxi_id}: {position}, {taxi_data['status']}")
                else:
                    logging.warning(f"Token inválido o taxi no registrado: {taxi_id}")

                self.needs_update.set()

    def handle_trip_completion(self, taxi_id, position):
        taxi_data = self.taxis[taxi_id]
        taxi_data['status'] = 'LIBRE'
        customer_id = taxi_data.pop('carrying_customer', None)

        if customer_id:
            customer_data = self.customers.get(customer_id)
            if customer_data and position == customer_data['destination']:
                del self.customers[customer_id]
                logging.info(f"Cliente {customer_id} completó el viaje y se elimina del mapa.")
                
                completion_message = {'customer_id': customer_id, 'status': 'COMPLETED'}
                self.producer.send(f'customer_{customer_id}_responses', completion_message)


    def draw_table(self):
        font = pygame.font.Font(None, 24)
        header_font = pygame.font.Font(None, 22)

        y_offset = ALTO_VENTANA - 285
        x_offset = (ANCHO_VENTANA - 600) // 2 

        title_text = font.render("Easy cab release 1", True, BLANCO)
        self.screen.blit(title_text, (x_offset, y_offset))
        y_offset += 20

        taxis_header = header_font.render("Taxis", True, BLANCO)
        self.screen.blit(taxis_header, (x_offset, y_offset))
        clientes_header = header_font.render("Clientes", True, BLANCO)
        self.screen.blit(clientes_header, (x_offset + 400, y_offset))
        y_offset += 20

        taxi_col1 = header_font.render("id", True, BLANCO)
        taxi_col2 = header_font.render("destino", True, BLANCO)
        taxi_col3 = header_font.render("estado", True, BLANCO)
        self.screen.blit(taxi_col1, (x_offset, y_offset))
        self.screen.blit(taxi_col2, (x_offset + 100, y_offset))
        self.screen.blit(taxi_col3, (x_offset + 200, y_offset))

        client_col1 = header_font.render("id", True, BLANCO)
        client_col2 = header_font.render("destino", True, BLANCO)
        client_col3 = header_font.render("estado", True, BLANCO)
        self.screen.blit(client_col1, (x_offset + 400, y_offset))
        self.screen.blit(client_col2, (x_offset + 500, y_offset))
        self.screen.blit(client_col3, (x_offset + 600, y_offset))

        y_offset += 20 
        y_offset_clientes = y_offset
        y_offset_taxi = y_offset

        with self.lock:
            for taxi_id, taxi_data in self.taxis.items():
                status = taxi_data['status']
                carrying_customer = taxi_data.get('carrying_customer', None)
                taxi_destino = "-"

                if status == "EN_RUTA" and carrying_customer is not None:
                    customer_data = self.customers.get(carrying_customer, {})
                    taxi_destino = customer_data.get('destination_id', "-") 
                elif status == "VOLVIENDO_A_CENTRAL":
                    taxi_destino = "CENTRAL"

                color = BLANCO if status != "INACTIVO" else ROJO
                estado_text = "OK. Servicio" if status == "EN_RUTA" else "OK. Parado"

                taxi_text = font.render(f"{taxi_id}", True, color)
                destino_text = font.render(f"{taxi_destino}", True, color)
                estado_text_rendered = font.render(f"{estado_text}", True, color)

                self.screen.blit(taxi_text, (x_offset, y_offset_taxi))
                self.screen.blit(destino_text, (x_offset + 100, y_offset_taxi))
                self.screen.blit(estado_text_rendered, (x_offset + 200, y_offset_taxi))

                y_offset_taxi += 20

            for cliente_id, cliente_data in self.customers.items():
                cliente_id_int = int(cliente_id)
                cliente_id_text = chr(96 + cliente_id_int) 
                cliente_destino = cliente_data.get('destination_id', '-')

                status = cliente_data['status']
                cliente_estado = "OK." if status == 'ASIGNADO' else "OK. Sin taxi"

                cliente_text = font.render(cliente_id_text, True, BLANCO)
                destino_text = font.render(cliente_destino, True, BLANCO)
                estado_text_rendered = font.render(cliente_estado, True, BLANCO)
                self.screen.blit(cliente_text, (x_offset + 400, y_offset_clientes))
                self.screen.blit(destino_text, (x_offset + 500, y_offset_clientes))
                self.screen.blit(estado_text_rendered, (x_offset + 600, y_offset_clientes))

                y_offset_clientes += 20

            
    def assign_taxi(self, customer_id):
        with self.lock:
            if self.customers[customer_id].get('status') == 'WAITING':
                for taxi_id, taxi_data in self.taxis.items():
                    if taxi_data['status'] == 'LIBRE':
                        logging.info(f"Asignando taxi {taxi_id} al cliente {customer_id}")
                        
                        self.taxis[taxi_id]['status'] = 'EN_RUTA'
                        self.taxis[taxi_id]['carrying_customer'] = customer_id

                        self.customers[customer_id]['status'] = 'ASIGNADO'

                        assignment = {
                            'type': 'move_to',
                            'pickup': self.customers[customer_id]['start_pos'],
                            'destination': self.customers[customer_id]['destination']
                        }

                        self.producer.send(f'taxi_{taxi_id}_orders', assignment)
                        
                        confirmation = {'customer_id': customer_id, 'status': 'OK'}
                        self.producer.send(f'customer_{customer_id}_responses', confirmation)
                        logging.info(f"Taxi {taxi_id} asignado y confirmación enviada al cliente {customer_id}")
                        return taxi_id
            else:
                logging.info(f"Cliente {customer_id} ya tiene un taxi asignado.")
        return None


    def customer_request_consumer(self):
        consumer = KafkaConsumer(
            'customer_requests',
            bootstrap_servers=[self.kafka_server],
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            group_id='central_group'
        )
        
        for message in consumer:
            data = message.value
            try:
                customer_id = data['customer_id']
                start_pos = [data['start_x'], data['start_y']]
                destination = [data['dest_x'], data['dest_y']]
                destination_id = data['destination_id']

                with self.lock:
                    if customer_id in self.customers:
                        if self.customers[customer_id].get('status') == 'ASIGNADO':
                            logging.info(f"Solicitud ignorada para cliente {customer_id} porque ya tiene taxi asignado.")
                            continue

                    self.customers[customer_id] = {
                        'start_pos': start_pos,
                        'destination': destination,
                        'status': 'WAITING',
                        'destination_id': destination_id
                    }

                logging.info(f"Solicitud recibida de cliente {customer_id} desde {start_pos} hacia {destination} (ID destino: {destination_id})")
                
                assigned_taxi = self.assign_taxi(customer_id)
                if not assigned_taxi:
                    logging.info(f"No hay taxis disponibles para el cliente {customer_id}. El cliente seguirá esperando.")
                
                self.needs_update.set()
            except KeyError as e:
                logging.error(f"Error en el formato de datos del mensaje de solicitud: {e}")

    def start_periodic_status_check(self):
        def check_status():
            while True:
                with self.lock:
                    for taxi_id, taxi_data in self.taxis.items():
                        if taxi_data['status'] == 'LIBRE' and 'carrying_customer' in taxi_data:
                            logging.warning(f"Corrigiendo estado de taxi {taxi_id} a EN_RUTA.")
                            taxi_data['status'] = 'EN_RUTA'
                            self.needs_update.set()
                time.sleep(1)

        threading.Thread(target=check_status, daemon=True).start()



if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--host', default='0.0.0.0')
    parser.add_argument('--port', type=int, default=5000)
    parser.add_argument('--kafka', default='kafka:9092')
    args = parser.parse_args()
    central = EC_Central(args.host, args.port, args.kafka)
    central.start()
