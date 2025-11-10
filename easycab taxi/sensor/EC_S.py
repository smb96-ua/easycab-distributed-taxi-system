import os
import argparse
import socket
import json
import threading
import time
import logging
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class Sensor:
    def __init__(self, kafka_server, taxi_id):
        self.kafka_server = kafka_server
        self.taxi_id = taxi_id
        self.status = "OK"
        self.running = True
        
        self.producer = KafkaProducer(
            bootstrap_servers=[kafka_server],
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )

        threading.Thread(target=self.listen_for_commands, daemon=True).start()
    
    def send_status(self):
        message = {
            'taxi_id': self.taxi_id,
            'status': self.status
        }
        try:
            self.producer.send('sensor_status', message)
            logging.info(f"Estado enviado al taxi {self.taxi_id}: {self.status}")
        except Exception as e:
            logging.error(f"No se pudo enviar el estado al taxi {self.taxi_id}: {e}")
    
    def listen_for_commands(self):
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.bind(('0.0.0.0', 6000))
        server_socket.listen(5)
        logging.info("Sensor escuchando comandos en el puerto 6000")
        
        while True:
            client_socket, address = server_socket.accept()
            command = client_socket.recv(1024).decode().strip().upper()
            logging.info(f"Comando recibido: {command}")
            
            if command == "KO":
                self.status = "KO"
                logging.info("Estado del sensor cambiado a KO")
            elif command == "OK":
                self.status = "OK"
                logging.info("Estado del sensor cambiado a OK")
            else:
                logging.warning(f"Comando no reconocido: {command}")
            
            self.send_status()
            client_socket.close()

    def start(self):
        while self.running:
            self.send_status()
            time.sleep(86400)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument('--kafka', default=os.getenv('KAFKA_BROKER', 'localhost:9092'))
    parser.add_argument('--taxi_id', default=os.getenv('TAXI_ID', '1'))
    args = parser.parse_args()

    sensor = Sensor(args.kafka, args.taxi_id)
    sensor.start()
