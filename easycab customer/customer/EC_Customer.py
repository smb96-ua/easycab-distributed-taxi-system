import json
import time
import threading
import logging
from kafka import KafkaProducer, KafkaConsumer

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class EC_Customer:
    def __init__(self, kafka_server, customer_id, requests_file, locations_file):
        self.kafka_server = kafka_server
        self.customer_id = customer_id
        self.requests_file = requests_file
        self.locations_file = locations_file
        self.producer = KafkaProducer(
            bootstrap_servers=[kafka_server],
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )
        self.consumer = KafkaConsumer(
            f'customer_{customer_id}_responses',
            bootstrap_servers=[kafka_server],
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            group_id=f'customer_{customer_id}_group'
        )
        self.service_completed = threading.Event()

    def read_requests(self):
        with open(self.requests_file, 'r') as file:
            data = json.load(file)
            return data['Requests']

    def get_customer_id_as_letter(self):
        return chr(64 + int(self.customer_id))

    def read_initial_location(self):
        customer_id_letter = self.get_customer_id_as_letter()
        with open(self.locations_file, 'r') as file:
            data = json.load(file)
            for location in data['locations']:
                if location['Id'] == customer_id_letter:
                    pos = location['POS'].split(',')
                    return {'x': int(pos[0]), 'y': int(pos[1])}
            logging.error(f"No se encontró una posición inicial para el cliente {customer_id_letter}")
            return None

    def send_request(self, start, destination_id):
        destination_coordinates = self.get_coordinates_from_id(destination_id)
        if destination_coordinates:
            request = {
                'type': 'service_request',
                'customer_id': self.customer_id,
                'start_x': start['x'],
                'start_y': start['y'],
                'dest_x': destination_coordinates['x'],
                'dest_y': destination_coordinates['y'],
                'destination_id': destination_id
            }
            self.producer.send('customer_requests', request)
            logging.info(f"Solicitud enviada: {request}")
        else:
            logging.error(f"Destino '{destination_id}' no reconocido.")


    def get_coordinates_from_id(self, destination_id):
        coordinates_map = {
            'A': {'x': 1, 'y': 10},
            'B': {'x': 10, 'y': 10},
            'C': {'x': 20, 'y': 10},
            'D': {'x': 20, 'y': 15},
            'E': {'x': 10, 'y': 15},
            'F': {'x': 1, 'y': 15},
            'G': {'x': 1, 'y': 20},
            'H': {'x': 10, 'y': 20},
            'I': {'x': 20, 'y': 20},
        }
        return coordinates_map.get(destination_id)

    def listen_for_responses(self):
        for message in self.consumer:
            response = message.value
            if response['status'] == 'COMPLETED':
                logging.info(f"Viaje completado para cliente {self.customer_id}.")
                self.service_completed.set()


    def start_customer_thread(self):
        customer_thread = threading.Thread(target=self.manage_customer_requests, daemon=True)
        customer_thread.start()

    def manage_customer_requests(self):
        initial_location = self.read_initial_location()
        if not initial_location:
            logging.error("No se pudo determinar la posición inicial del cliente.")
            return

        requests = self.read_requests()
        current_position = initial_location

        for request in requests:
            self.service_completed.clear()
            destination_id = request['Id']
            self.send_request(current_position, destination_id)

            if not self.service_completed.wait(timeout=30):
                logging.info(f"Cliente {self.customer_id} no completó la solicitud. Reintentando.")
                continue

            current_position = self.get_coordinates_from_id(destination_id)
            time.sleep(4)
        logging.info(f"Cliente {self.customer_id} ha completado todas sus solicitudes.")


    def start(self):
        self.start_customer_thread()
        response_thread = threading.Thread(target=self.listen_for_responses, daemon=True)
        response_thread.start()

        initial_location = self.read_initial_location()
        if not initial_location:
            logging.error("No se pudo determinar la posición inicial del cliente.")
            return

        requests = self.read_requests()
        current_position = initial_location

        for request in requests:
            self.service_completed.clear()
            destination_id = request['Id']
            self.send_request(current_position, destination_id)

            if not self.service_completed.wait(timeout=30):
                logging.info(f"Cliente {self.customer_id} no completó la solicitud. Reintentando.")
                continue

            current_position = self.get_coordinates_from_id(destination_id)
            time.sleep(4)

        logging.info(f"Cliente {self.customer_id} ha completado todas sus solicitudes.")

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--kafka', default='kafka:9092')
    parser.add_argument('--customer_id', required=True, help="ID único del cliente")
    parser.add_argument('--requests_file', required=True, help="Archivo de solicitudes de destino (JSON)")
    parser.add_argument('--locations_file', required=True, help="Archivo de posiciones iniciales (JSON)")
    args = parser.parse_args()
    
    customer = EC_Customer(args.kafka, args.customer_id, args.requests_file, args.locations_file)
    customer.start()

