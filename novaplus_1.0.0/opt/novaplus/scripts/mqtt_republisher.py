from flask import Flask, request, jsonify
from flask_cors import CORS  
import threading
import requests
from datetime import datetime, timedelta
import time
import copy
import paho.mqtt.client as mqtt
import json

app = Flask(__name__)
CORS(app)

LARAVEL_API_BASE = "http://localhost:8000"
REPUSH_API_URL = f"{LARAVEL_API_BASE}/api/mqtt/repush-configs"
CONFIG_IDS_API = f"{LARAVEL_API_BASE}/api/mqtt/repush-config-ids"

FLASK_PORT = 5005
REPUTH_STATUS_API = f"http://localhost:{FLASK_PORT}/mqtt/repush"

POLL_INTERVAL = 10  # seconds between polls

# Shared repush status cache with locking for thread safety
repush_status_cache = {
    "status": "unknown",      # "unknown", "in_progress", "success", "failed"
    "config_id": None,
    "timestamp": None,        # String timestamp of last update or last success
    "last_update": None       # datetime object for TTL checks
}
repush_status_lock = threading.Lock()

# Store last successful publish timestamps per config_id
last_success_timestamps = {}
last_success_lock = threading.Lock()


@app.route("/mqtt/repush", methods=["POST"])
def mqtt_repush_status_post():
    data = request.get_json()
    status = data.get("status")
    config_id = data.get("config_id")

    if status not in ["in_progress", "success", "failed"]:
        return jsonify({"error": "Invalid status"}), 400

    with repush_status_lock:
        repush_status_cache.update({
            "status": status,
            "config_id": config_id,
            "timestamp": datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            "last_update": datetime.now()
        })

    print(f"[Flask] Repush status updated: {repush_status_cache}")
    return jsonify({"result": "ok"}), 200


@app.route("/mqtt/repush", methods=["GET"])
def mqtt_repush_status_get():
    with repush_status_lock:
        current_status = copy.deepcopy(repush_status_cache)

    # Invalidate cache if last update > 1 min ago
    if current_status["last_update"] and (datetime.now() - current_status["last_update"]) > timedelta(minutes=1):
        current_status.update({
            "status": "unknown",
            "error": "Status not updated recently",
            "config_id": None,
            "timestamp": None
        })
        current_status.pop("last_update", None)
        return jsonify(current_status)

    config_id = current_status.get("config_id")
    if current_status.get("status") == "success" and config_id:
        with last_success_lock:
            last_ts = last_success_timestamps.get(config_id)
        if last_ts:
            current_status["timestamp"] = last_ts

    current_status.pop("last_update", None)
    return jsonify(current_status)


def notify_frontend_repush_status(status: str, config_id=None):
    payload = {
        "status": status,
        "timestamp": datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
    }
    if config_id is not None:
        payload["config_id"] = config_id

    try:
        resp = requests.post(REPUTH_STATUS_API, json=payload, timeout=5)
        if resp.status_code == 200:
            print(f"[REPUSH STATUS] Frontend notified: {status} for config {config_id}")
        else:
            print(f"[REPUSH STATUS ERROR] Failed to notify frontend: HTTP {resp.status_code}")
    except Exception as e:
        print(f"[REPUSH STATUS ERROR] Exception notifying frontend: {e}")


active_republishes = set()
active_republishes_lock = threading.Lock()

def process_republish(config_id):
    try:
        print(f"[REPUBLISH] Starting republish for config {config_id}")

        notify_frontend_repush_status("in_progress", config_id)

        response = requests.get(f"{REPUSH_API_URL}/{config_id}", timeout=10)
        response.raise_for_status()
        repush_configs = response.json()

        if not repush_configs:
            print(f"[REPUBLISH] No data to republish for config {config_id}")
            with last_success_lock:
                last_success_timestamps[config_id] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            notify_frontend_repush_status("success", config_id)
            return

        # Extract MQTT connection details from first config entry
        first_cfg = repush_configs[0]

        mqtt_host = first_cfg.get("host", "localhost")
        mqtt_port = first_cfg.get("port", 1883)
        if isinstance(mqtt_port, str):
            try:
                mqtt_port = int(mqtt_port)
            except:
                mqtt_port = 1883

        mqtt_ssl = first_cfg.get("ssl", False)
        mqtt_ssl = bool(mqtt_ssl) if isinstance(mqtt_ssl, (bool, int)) else False

        mqtt_client_id = first_cfg.get("client_id")
        mqtt_username = first_cfg.get("username")
        mqtt_password = first_cfg.get("password")
        mqtt_ssl_cert_path = first_cfg.get("ssl_cert_path")

        # Setup MQTT client
        client = mqtt.Client(client_id=mqtt_client_id) if mqtt_client_id else mqtt.Client()

        if mqtt_username and mqtt_password:
            client.username_pw_set(mqtt_username, mqtt_password)

        if mqtt_ssl:
            if mqtt_ssl_cert_path:
                client.tls_set(ca_certs=mqtt_ssl_cert_path)
            else:
                client.tls_set()  # default SSL certs

        client.connect(mqtt_host, mqtt_port, 60)

        # Group configs by timestamp and create the new payload format
        timestamp_groups = {}
        for cfg in repush_configs:
            timestamp = cfg.get("repush_timestamp")
            if not timestamp:
                continue
                
            if timestamp not in timestamp_groups:
                timestamp_groups[timestamp] = {
                    "id": cfg.get("data_topic", "").split('/')[-1],  # Get last part of topic as ID
                    "dts": timestamp,
                    "bbb": None
                }
            
            # Update the bbb value (assuming you want the first value found for each timestamp)
            if cfg.get("value") is not None and timestamp_groups[timestamp]["bbb"] is None:
                try:
                    timestamp_groups[timestamp]["bbb"] = float(cfg.get("value"))
                except (ValueError, TypeError):
                    timestamp_groups[timestamp]["bbb"] = cfg.get("value")

        # Publish each grouped config
        for timestamp, payload in timestamp_groups.items():
            topic = first_cfg.get("data_topic")  # Use the original topic
            if topic and payload:
                json_payload = json.dumps(payload)
                result = client.publish(topic, json_payload)
                result.wait_for_publish()
                print(f"[REPUBLISH] Published to topic '{topic}' with payload '{json_payload}'")

        client.disconnect()

        with last_success_lock:
            last_success_timestamps[config_id] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        notify_frontend_repush_status("success", config_id)

        print(f"[REPUBLISH] Completed republish for config {config_id}")

    except Exception as e:
        print(f"[REPUBLISH ERROR] Failed processing republish for config {config_id}: {e}")
        notify_frontend_repush_status("failed", config_id)
    finally:
        with active_republishes_lock:
            active_republishes.discard(config_id)

def get_all_config_ids():
    try:
        response = requests.get(CONFIG_IDS_API, timeout=10)
        response.raise_for_status()
        config_ids = response.json()
        return config_ids if isinstance(config_ids, list) else []
    except Exception as e:
        print(f"[ERROR] Failed to get config IDs: {e}")
        return []


def poll_loop():
    while True:
        try:
            config_ids = get_all_config_ids()
            if not config_ids:
                print("[INFO] No config IDs to process")

            for config_id in config_ids:
                with active_republishes_lock:
                    if config_id in active_republishes:
                        continue
                    active_republishes.add(config_id)

                threading.Thread(target=process_republish, args=(config_id,), daemon=True).start()

        except Exception as e:
            print(f"[POLL ERROR] {e}")
            notify_frontend_repush_status("failed")

        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    def run_flask():
        app.run(host='0.0.0.0', port=FLASK_PORT)

    flask_thread = threading.Thread(target=run_flask, daemon=True)
    flask_thread.start()

    print(f"[INFO] Starting MQTT Republisher Polling Service on Flask port {FLASK_PORT}...")
    poll_loop()
