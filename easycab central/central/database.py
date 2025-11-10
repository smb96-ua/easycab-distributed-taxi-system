import json
import os

class Database:
    def __init__(self, db_file='taxis_db.txt'):
        self.db_file = db_file
        if not os.path.exists(self.db_file):
            open(self.db_file, 'w').close()

    def connect(self):
        pass

    def authenticate_taxi(self, taxi_id):
        taxis = self._read_all_taxis()
        for taxi in taxis:
            if taxi['taxi_id'] == taxi_id:
                return True
        return False

    def update_taxi_status(self, taxi_id, status):
        taxis = self._read_all_taxis()
        for taxi in taxis:
            if taxi['taxi_id'] == taxi_id:
                taxi['status'] = status
        self._write_all_taxis(taxis)

    def update_taxi_position(self, taxi_id, x, y):
        taxis = self._read_all_taxis()
        for taxi in taxis:
            if taxi['taxi_id'] == taxi_id:
                taxi['position'] = [x, y]
        self._write_all_taxis(taxis)

    def find_nearest_available_taxi(self, x, y):
        taxis = self._read_all_taxis()
        available_taxis = [taxi for taxi in taxis if taxi['status'] == "LIBRE"]
        if not available_taxis:
            return None

        nearest_taxi = min(available_taxis, key=lambda taxi: abs(taxi['position'][0] - x) + abs(taxi['position'][1] - y))
        return nearest_taxi

    def create_service(self, customer_id, taxi_id, start_x, start_y, dest_x, dest_y):
        service_id = f"{customer_id}-{taxi_id}-{start_x}-{start_y}-{dest_x}-{dest_y}"
        print(f"Service created with ID: {service_id}")
        return service_id

    def _read_all_taxis(self):
        taxis = []
        with open(self.db_file, 'r') as file:
            for line in file:
                if line.strip():
                    taxis.append(json.loads(line.strip()))
        return taxis

    def _write_all_taxis(self, taxis):
        with open(self.db_file, 'w') as file:
            for taxi in taxis:
                file.write(json.dumps(taxi) + '\n')

