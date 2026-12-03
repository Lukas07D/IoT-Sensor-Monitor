"""
Sensor simulator - pretends to be an IoT device and publishes telemetry over MQTT.

Topics used:
  sensors/<sensor_id>/telemetry   JSON reading every N seconds
  sensors/<sensor_id>/status      "online" / "offline" (retained)

On connect the device publishes "online". The broker also stores a Last Will
message ("offline") - if the device disconnects unexpectedly (crash, lost
network, killed container) the broker publishes it on the device's behalf.
"""

import argparse
import json
import os
import random
import signal
import sys
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt


def parse_args():
    p = argparse.ArgumentParser(description="IoT sensor simulator (MQTT publisher)")
    p.add_argument("--sensor-id", default=os.getenv("SENSOR_ID", "livingroom-01"))
    p.add_argument("--broker", default=os.getenv("MQTT_HOST", "localhost"))
    p.add_argument("--port", type=int, default=int(os.getenv("MQTT_PORT", "1883")))
    p.add_argument("--interval", type=float, default=float(os.getenv("INTERVAL_SECONDS", "5")))
    p.add_argument("--base-temp", type=float, default=float(os.getenv("BASE_TEMP", "22.0")))
    p.add_argument("--spike-chance", type=float, default=float(os.getenv("SPIKE_CHANCE", "0.0")),
                   help="probability (0-1) of an abnormal reading, useful to test alerts")
    return p.parse_args()


class SensorSimulator:
    def __init__(self, args):
        self.args = args
        self.telemetry_topic = f"sensors/{args.sensor_id}/telemetry"
        self.status_topic = f"sensors/{args.sensor_id}/status"
        self.temperature = args.base_temp
        self.humidity = 45.0
        self.running = True

        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"sim-{args.sensor_id}")
        # Last Will: broker publishes this if we vanish without a clean disconnect
        self.client.will_set(self.status_topic, payload="offline", qos=1, retain=True)
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect

    def on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            print(f"[{self.args.sensor_id}] connected to {self.args.broker}:{self.args.port}")
            client.publish(self.status_topic, "online", qos=1, retain=True)
        else:
            print(f"[{self.args.sensor_id}] connection refused: {reason_code}")

    def on_disconnect(self, client, userdata, flags, reason_code, properties):
        if reason_code != 0:
            print(f"[{self.args.sensor_id}] lost connection ({reason_code}), paho will retry...")

    def next_reading(self):
        # random walk - values drift slowly like a real room
        self.temperature += random.uniform(-0.3, 0.3)
        self.temperature = max(self.args.base_temp - 4, min(self.args.base_temp + 4, self.temperature))
        self.humidity += random.uniform(-1.0, 1.0)
        self.humidity = max(30.0, min(60.0, self.humidity))

        temperature, humidity = self.temperature, self.humidity
        if random.random() < self.args.spike_chance:
            temperature += random.uniform(10, 15)   # e.g. heater left on
            humidity += random.uniform(20, 30)

        return {
            "sensorId": self.args.sensor_id,
            "temperature": round(temperature, 2),
            "humidity": round(humidity, 2),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    def stop(self, *_):
        self.running = False

    def run(self):
        signal.signal(signal.SIGINT, self.stop)
        signal.signal(signal.SIGTERM, self.stop)

        # retry until the broker is up (e.g. containers starting in parallel)
        while self.running:
            try:
                self.client.connect(self.args.broker, self.args.port, keepalive=30)
                break
            except OSError as e:
                print(f"[{self.args.sensor_id}] broker not reachable ({e}), retrying in 3s")
                time.sleep(3)

        self.client.loop_start()
        # wait for the CONNACK so "online" is published before the first reading
        for _ in range(50):
            if self.client.is_connected():
                break
            time.sleep(0.1)
        try:
            while self.running:
                reading = self.next_reading()
                self.client.publish(self.telemetry_topic, json.dumps(reading), qos=1)
                print(f"[{self.args.sensor_id}] -> {reading['temperature']} C, {reading['humidity']} %")
                time.sleep(self.args.interval)
        finally:
            # clean shutdown: we say "offline" ourselves (Last Will is NOT sent then)
            self.client.publish(self.status_topic, "offline", qos=1, retain=True).wait_for_publish(2)
            self.client.disconnect()
            self.client.loop_stop()
            print(f"[{self.args.sensor_id}] stopped")


if __name__ == "__main__":
    SensorSimulator(parse_args()).run()
    sys.exit(0)
