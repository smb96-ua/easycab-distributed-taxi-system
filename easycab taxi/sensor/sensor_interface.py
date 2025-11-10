import pygame
import socket
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

ANCHO, ALTO = 300, 400
BLANCO, VERDE, ROJO, NEGRO = (255, 255, 255), (0, 255, 0), (255, 0, 0), (0, 0, 0)
pygame.init()
pantalla = pygame.display.set_mode((ANCHO, ALTO))
pygame.display.set_caption("Control del Sensor")

def enviar_estado(estado, puerto):
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.connect(('localhost', puerto))
            s.sendall(estado.encode())
        logging.info(f"Estado '{estado}' enviado al sensor en puerto {puerto}")
    except Exception as e:
        logging.error(f"No se pudo enviar el estado al sensor en puerto {puerto}: {e}")

def ejecutar_interfaz():
    corriendo = True
    while corriendo:
        pantalla.fill(BLANCO)
        
        fuente = pygame.font.Font(None, 28)
        
        botones = {
            'sensor1_OK': (50, 50, VERDE, 'OK', 6001),
            'sensor1_KO': (150, 50, ROJO, 'KO', 6001),
            'sensor2_OK': (50, 100, VERDE, 'OK', 6002),
            'sensor2_KO': (150, 100, ROJO, 'KO', 6002),
            'sensor3_OK': (50, 150, VERDE, 'OK', 6003),
            'sensor3_KO': (150, 150, ROJO, 'KO', 6003),
            'sensor4_OK': (50, 200, VERDE, 'OK', 6004),
            'sensor4_KO': (150, 200, ROJO, 'KO', 6004),
            'sensor5_OK': (50, 250, VERDE, 'OK', 6005),
            'sensor5_KO': (150, 250, ROJO, 'KO', 6005)
        }

        for boton_id, (x, y, color, texto, puerto) in botones.items():
            boton_rect = pygame.Rect(x, y, 80, 40)
            pygame.draw.rect(pantalla, color, boton_rect)
            texto_render = fuente.render(texto, True, NEGRO)
            pantalla.blit(texto_render, (x + 15, y + 10))
            botones[boton_id] = (boton_rect, texto, puerto)
        
        for evento in pygame.event.get():
            if evento.type == pygame.QUIT:
                corriendo = False
            elif evento.type == pygame.MOUSEBUTTONDOWN:
                for boton_id, (boton_rect, texto, puerto) in botones.items():
                    if boton_rect.collidepoint(evento.pos):
                        enviar_estado(texto, puerto)
        
        pygame.display.flip()

    pygame.quit()

if __name__ == "__main__":
    ejecutar_interfaz()

