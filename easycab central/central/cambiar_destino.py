import pygame
import json
from kafka import KafkaProducer, KafkaConsumer
import threading
import logging
import os

os.environ['SDL_AUDIODRIVER'] = 'dummy'

ANCHO_VENTANA, ALTO_VENTANA = 450, 220
TAXIS = ['Taxi 1', 'Taxi 2', 'Taxi 3', 'Taxi 4', 'Taxi 5']
DESTINOS = ['A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I']
KAFKA_SERVER = os.getenv('KAFKA_BROKER', 'localhost:9092')

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class CambiarDestino:
    def __init__(self):
        pygame.init()
        self.screen = pygame.display.set_mode((ANCHO_VENTANA, ALTO_VENTANA))
        pygame.display.set_caption("Cambiar Destino Temporal")
        self.producer = KafkaProducer(bootstrap_servers=[KAFKA_SERVER], value_serializer=lambda x: json.dumps(x).encode('utf-8'))
        self.consumer = KafkaConsumer(
            'cambiar_destino_responses',
            bootstrap_servers=[KAFKA_SERVER],
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            group_id='cambiar_destino_group'
        )
        self.selected_taxi = None
        self.selected_destino = None

        threading.Thread(target=self.listen_for_responses, daemon=True).start()

    def run(self):
        running = True
        while running:
            self.screen.fill((255, 255, 255))
            self.draw_interface()

            for event in pygame.event.get():
                if event.type == pygame.QUIT:
                    running = False
                elif event.type == pygame.MOUSEBUTTONDOWN:
                    self.handle_click(event.pos)

            pygame.display.flip()
            pygame.time.Clock().tick(60)

        pygame.quit()

    def draw_interface(self):
        font = pygame.font.Font(None, 24)
        for idx, taxi in enumerate(TAXIS):
            taxi_text = font.render(taxi, True, (0, 0, 0))
            taxi_rect = taxi_text.get_rect(center=(ANCHO_VENTANA // 2, 30 * (idx + 1)))
            self.screen.blit(taxi_text, taxi_rect)
            if self.selected_taxi == idx:
                pygame.draw.rect(self.screen, (0, 255, 0), taxi_rect.inflate(10, 10), 2)

        for idx, destino in enumerate(DESTINOS):
            destino_text = font.render(destino, True, (0, 0, 0))
            destino_rect = destino_text.get_rect(center=(45 * (idx + 1), ALTO_VENTANA - 30))
            self.screen.blit(destino_text, destino_rect)
            if self.selected_destino == destino:
                pygame.draw.rect(self.screen, (0, 255, 0), destino_rect.inflate(10, 10), 2)

    def handle_click(self, pos):
        font = pygame.font.Font(None, 24)
        for idx, _ in enumerate(TAXIS):
            if font.render(TAXIS[idx], True, (0, 0, 0)).get_rect(center=(ANCHO_VENTANA // 2, 30 * (idx + 1))).collidepoint(pos):
                self.selected_taxi = idx
                return

        for idx, destino in enumerate(DESTINOS):
            if font.render(destino, True, (0, 0, 0)).get_rect(center=(45 * (idx + 1), ALTO_VENTANA - 30)).collidepoint(pos):
                self.selected_destino = destino
                if self.selected_taxi is not None:
                    self.enviar_destino_temporal(self.selected_taxi, destino)

    def enviar_destino_temporal(self, taxi_id, destino_id):
        mensaje = {'type': 'cambiar_destino', 'taxi_id': taxi_id + 1, 'destino_temporal': destino_id}
        self.producer.send(f'taxi_{taxi_id + 1}_orders', mensaje)
        logging.info(f"Enviando destino temporal {destino_id} al taxi {taxi_id + 1}")

    def listen_for_responses(self):
        for message in self.consumer:
            response = message.value
            if response.get('status') == 'RECHAZADO':
                taxi_id = response.get('taxi_id')
                motivo = response.get('motivo', 'Desconocido')
                logging.info(f"Cambio de destino rechazado para taxi {taxi_id}: {motivo}")

if __name__ == "__main__":
    CambiarDestino().run()
