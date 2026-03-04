# import json, os, random, time, argparse
# from datetime import datetime, timedelta
# from pathlib import Path

# SENSOR_TYPES = ["temperature", "vibration", "tilt"]

# def ts(dt): 
#     return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
# def ensure_dir(path): 
#     Path(path).mkdir(parents=True, exist_ok=True)

# def random_value(sensor):
#     if sensor == "temperature": 
#         return round(random.uniform(-10, 40), 2)
#     if sensor == "vibration":   
#         return round(random.uniform(0, 10), 3)
#     if sensor == "tilt":        
#         return round(random.uniform(0, 10), 3)

# def write_event(base, sensor, date, event):
#     folder = os.path.join(base, f"bridge_{sensor}", date)
#     ensure_dir(folder)
#     filename = os.path.join(folder, f"events_{int(time.time()*1000)}.json")
#     with open(filename, "w") as f: f.write(json.dumps(event) + "\n")

# def main(out_base, rate, duration, max_lag, bridges):
#     print(f"→ Generating {rate} events/sec for {duration or '∞'}s in '{out_base}'")
#     ensure_dir(out_base)
#     start = time.time()

#     try:
#         while not duration or time.time() - start < duration:
#             now = datetime.utcnow()
#             for _ in range(rate):
#                 bridge = random.choice(bridges)
#                 sensor = random.choice(SENSOR_TYPES)
#                 lag = random.randint(0, max_lag)
#                 et = now - timedelta(seconds=lag)
#                 event = {
#                     "event_time": ts(et),
#                     "bridge_id": bridge,
#                     "sensor_type": sensor,
#                     "value": random_value(sensor),
#                     "ingest_time": ts(datetime.utcnow())
#                 }
#                 write_event(out_base, sensor, et.strftime("%Y-%m-%d"), event)
#             time.sleep(2)
#     except KeyboardInterrupt:
#         print("\nStopped by user.")

# if __name__ == "__main__":
#     p = argparse.ArgumentParser(description="Simulate bridge IoT sensor data.")
#     p.add_argument("--out", default="streams", help="Base output directory")
#     p.add_argument("--rate", type=int, default=2, help="Messages per second")
#     p.add_argument("--duration", type=int, default=0, help="Duration in seconds (0=forever)")
#     p.add_argument("--lag", type=int, default=60, help="Max timestamp lag in seconds")
#     p.add_argument("--bridges", nargs="+", default=["bridge_1","bridge_2","bridge_3","bridge_4","bridge_5"])
#     args = p.parse_args()
#     main(args.out, args.rate, args.duration, args.lag, args.bridges)




import json
import random
import time
import argparse
from datetime import datetime, timedelta
from pathlib import Path
import os

class BridgeSensorGenerator:
    def __init__(self, output_dir='streams', num_bridges=5, rate=1):
        self.output_dir = Path(output_dir)
        self.num_bridges = num_bridges
        self.rate = rate
        self.bridge_ids = [f"BRIDGE_{str(i).zfill(3)}" for i in range(1, num_bridges + 1)]
        
        self.temp_dir = self.output_dir / 'bridge_temperature'
        self.vib_dir = self.output_dir / 'bridge_vibration'
        self.tilt_dir = self.output_dir / 'bridge_tilt'
        
        for directory in [self.temp_dir, self.vib_dir, self.tilt_dir]:
            directory.mkdir(parents=True, exist_ok=True)
    
    def generate_temperature(self, bridge_id, event_time):
        base_temp = random.uniform(15, 30)
        variation = random.gauss(0, 5)
        value = base_temp + variation
        
        return {
            'event_time': event_time.isoformat(),
            'bridge_id': bridge_id,
            'sensor_type': 'temperature',
            'value': round(value, 2),
            'ingest_time': datetime.now().isoformat()
        }
    
    def generate_vibration(self, bridge_id, event_time):
        if random.random() < 0.9:
            value = random.uniform(0, 2)
        else:
            value = random.uniform(2, 8)
        
        return {
            'event_time': event_time.isoformat(),
            'bridge_id': bridge_id,
            'sensor_type': 'vibration',
            'value': round(value, 3),
            'ingest_time': datetime.now().isoformat()
        }
    
    def generate_tilt(self, bridge_id, event_time):
        value = abs(random.gauss(1.5, 1.5))
        value = min(value, 10)  
        
        return {
            'event_time': event_time.isoformat(),
            'bridge_id': bridge_id,
            'sensor_type': 'tilt',
            'value': round(value, 3),
            'ingest_time': datetime.now().isoformat()
        }
    
    def introduce_late_arrival(self, event_time):
        delay_seconds = random.randint(0, 60)
        return event_time - timedelta(seconds=delay_seconds)
    
    def write_batch(self, data, directory, batch_id):
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        partition_date = datetime.now().strftime('%Y-%m-%d')
        
        partition_dir = directory / f"date={partition_date}"
        partition_dir.mkdir(parents=True, exist_ok=True)
        
        filename = partition_dir / f"batch_{batch_id}_{timestamp}.json"
        
        with open(filename, 'w') as f:
            for record in data:
                f.write(json.dumps(record) + '\n')
        
        print(f"Written {len(data)} records to {filename}")
    
    def run(self, duration_minutes=None, test_mode=False):
        
        if test_mode:
            random.seed(42)
        
        batch_id = 0
        start_time = datetime.now()
        
        print(f"Starting data generator for {self.num_bridges} bridges")
        print(f"Output directory: {self.output_dir}")
        print(f"Rate: {self.rate} events/second per sensor type")
        
        try:
            while True:
                if duration_minutes and (datetime.now() - start_time).seconds / 60 >= duration_minutes:
                    print(f"Completed {duration_minutes} minutes of generation")
                    break
                
                current_time = datetime.now()
                
                temp_events = []
                vib_events = []
                tilt_events = []
                
                for bridge_id in self.bridge_ids:
                    event_time = self.introduce_late_arrival(current_time)
                    
                    temp_events.append(self.generate_temperature(bridge_id, event_time))
                    vib_events.append(self.generate_vibration(bridge_id, event_time))
                    tilt_events.append(self.generate_tilt(bridge_id, event_time))
                
                self.write_batch(temp_events, self.temp_dir, batch_id)
                self.write_batch(vib_events, self.vib_dir, batch_id)
                self.write_batch(tilt_events, self.tilt_dir, batch_id)
                
                batch_id += 1
                
                sleep_time = 60 / self.rate if self.rate > 0 else 60
                time.sleep(sleep_time)
                
        except KeyboardInterrupt:
            print("\nGenerator stopped by user")
        except Exception as e:
            print(f"Error in generator: {e}")
            raise

def main():
    parser = argparse.ArgumentParser(description='Bridge Sensor Data Generator')
    parser.add_argument('--output-dir', default='streams', help='Output directory for streams')
    parser.add_argument('--num-bridges', type=int, default=5, help='Number of bridges to simulate')
    parser.add_argument('--rate', type=float, default=1, help='Events per second per sensor type')
    parser.add_argument('--duration', type=int, help='Duration in minutes (default: infinite)')
    parser.add_argument('--test-mode', action='store_true', help='Generate deterministic data for testing')
    
    args = parser.parse_args()
    
    generator = BridgeSensorGenerator(
        output_dir=args.output_dir,
        num_bridges=args.num_bridges,
        rate=args.rate
    )
    
    generator.run(duration_minutes=args.duration, test_mode=args.test_mode)

if __name__ == '__main__':
    main()