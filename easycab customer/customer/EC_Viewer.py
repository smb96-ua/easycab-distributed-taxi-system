import os
import socket
import threading
import json
import pygame
from kafka import KafkaProducer, KafkaConsumer
import logging
import time
import argparse
from kafka.errors import KafkaError  

os.environ['SDL_AUDIODRIVER'] = 'dummy'

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

ANCHO_VENTANA, ALTO_VENTANA = 800, 800
NUM_FILAS, NUM_COLUMNAS = 20, 20
MARGEN, TAM = 2, 23
NEGRO, BLANCO, VERDE, ROJO, AZUL, AMARILLO, PURPURA = (0, 0, 0), (255, 255, 255), (0, 255, 0), (255, 0, 0), (0, 0, 255), (255, 255, 0), (128, 0, 128)

class EC_Viewer:
    def __init__(self, kafka_server, group_id):
        self.kafka_server = kafka_server
        self.taxis = {}
        self.customers = {}
        self.lock = threading.Lock()

        self.consumer = KafkaConsumer(
            'central_update',
            bootstrap_servers=[kafka_server],
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            group_id=group_id
        )

        pygame.init()
        self.screen = pygame.display.set_mode((ANCHO_VENTANA, ALTO_VENTANA))
        pygame.display.set_caption("Visor de la Central de Taxis")

        threading.Thread(target=self.listen_for_updates, daemon=True).start()

    def listen_for_updates(self):
        while True:
            try:
                message = self.consumer.poll(timeout_ms=5000)

                if not message:
                    self.show_disconnection_warning()  
                    continue

                for _, records in message.items():
                    for record in records:
                        data = record.value
                        self.taxis = data.get('taxis', {})
                        self.customers = data.get('customers', {})
                        self.update_display()  

            except KafkaError as e:
                logging.error("Error de conexión con Kafka: ", e)
                self.show_disconnection_warning() 
                time.sleep(5)  

    def show_disconnection_warning(self):
        self.screen.fill(NEGRO)
        font = pygame.font.Font(None, 36)
        text = font.render("IMPOSIBLE CONECTAR CON CENTRAL", True, ROJO)
        text_rect = text.get_rect(center=(ANCHO_VENTANA // 2, ALTO_VENTANA // 2))
        self.screen.blit(text, text_rect)
        pygame.display.flip()

    def update_display(self):
        self.screen.fill(NEGRO)

        for row in range(1, NUM_FILAS + 1):
            for col in range(1, NUM_COLUMNAS + 1):
                pygame.draw.rect(self.screen, BLANCO, [
                    (TAM + MARGEN) * (col - 1) + MARGEN,
                    (TAM + MARGEN) * (row - 1) + MARGEN,
                    TAM, TAM
                ])

        self.draw_taxis_and_customers()

        self.draw_table()

        pygame.display.flip()

    def draw_taxis_and_customers(self):
        font = pygame.font.Font(None, 24)
        for taxi_id, taxi_data in self.taxis.items():
            position = taxi_data['position']
            status = taxi_data['status']
            color = VERDE if status == 'EN_RUTA' else ROJO if status == 'LIBRE' else PURPURA
            pygame.draw.rect(self.screen, color, [
                (TAM + MARGEN) * (position[1] - 1) + MARGEN,
                (TAM + MARGEN) * (position[0] - 1) + MARGEN,
                TAM, TAM
            ])
            taxi_text = str(taxi_id)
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
if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument('--kafka', default='kafka:9092')
    parser.add_argument('--group_id', default='viewer_group') 
    args = parser.parse_args()
    
    viewer = EC_Viewer(args.kafka, args.group_id)
    running = True
    while running:
        for event in pygame.event.get():
            if event.type == pygame.QUIT:
                running = False

