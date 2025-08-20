import time
import json
import datetime
import requests
import threading
from flask import Flask, jsonify
import paho.mqtt.client as mqtt
from flask_cors import CORS
import pymysql
from datetime import timedelta

app = Flask(__name__)
CORS(app)

# Laravel & Modbus API URLs
LARAVEL_API_BASE = "http://localhost:8000"
MODBUS_READ_API_URL = "http://localhost:5000/read_modbus"
CALC_TAG_API_URL = "http://localhost:5001/calc_tags"
DEVICE_TAG_API_URL = f"{LARAVEL_API_BASE}/device-connections"
MQTT_CONFIG_API_URL = f"{LARAVEL_API_BASE}/mqtt-config"

# Shared memory
shared_io_values = {}
shared_calc_values = {}
shared_data_lock = threading.Lock()

active_config_ids = set()
active_config_ids_lock = threading.Lock()

# MQTT status tracking
last_publish_time = None
last_publish_time_lock = threading.Lock()
last_disconnect_times = {}

offline_since = None
offline_since_lock = threading.Lock()
offline_missed_configs = {}
detailed_missed_configs = {}

@app.route("/mqtt/status", methods=["GET"])
def mqtt_status():
    global offline_since, offline_missed_configs, detailed_missed_configs, last_replay_payload

    configs = get_all_mqtt_configs()
    enabled_configs = [cfg for cfg in configs if cfg.get("enabled")]
    enabled_periods = [int(cfg.get("publish_period", 0)) for cfg in enabled_configs]
    shortest_period = min(enabled_periods) if enabled_periods else 15

    now = datetime.datetime.now()

    with last_publish_time_lock:
        if last_publish_time:
            delta = (now - last_publish_time).total_seconds()
            last_publish_str = last_publish_time.strftime("%Y-%m-%d %H:%M:%S")

            if delta < shortest_period:
                # ONLINE status
                with offline_since_lock:
                    if offline_since:
                        # We just came back online after being offline
                        offline_start = offline_since
                        offline_end = now
                        
                        # Prepare the payload for Laravel
                        replay_payload = {
                            "offline_start": offline_start.strftime("%Y-%m-%d %H:%M:%S"),
                            "offline_end": offline_end.strftime("%Y-%m-%d %H:%M:%S"),
                            "missed_configs": {
                                "config_ids": offline_missed_configs.copy(),
                                "detailed_configs": detailed_missed_configs.copy()
                            }
                        }

                        # Send to Laravel for storage
                        try:
                            headers = {'Content-Type': 'application/json', 'Accept': 'application/json'}
                            response = requests.post(
                                f"{LARAVEL_API_BASE}/mqtt/replay",
                                json=replay_payload,
                                headers=headers,
                                timeout=5
                            )
                            
                            if response.status_code != 201:
                                print(f"Laravel rejected the payload. Status: {response.status_code}, Response: {response.text}")
                            else:
                                print("Successfully sent replay data to Laravel")
                        except Exception as e:
                            print(f"Failed to send replay data to Laravel: {str(e)}")

                        # Prepare the response for the client
                        client_response = {
                            "status": "online",
                            "message": "MQTT connection is healthy",
                            "last_publish": last_publish_str,
                            "offline_start": replay_payload["offline_start"],
                            "offline_end": replay_payload["offline_end"],
                            "missed_configs": replay_payload["missed_configs"]
                        }

                        # Reset offline tracking
                        offline_since = None
                        offline_missed_configs.clear()
                        detailed_missed_configs.clear()

                        return jsonify(client_response)
                    
                # Normal online status (wasn't previously offline)
                return jsonify({
                    "status": "online",
                    "message": "MQTT connection is healthy",
                    "last_publish": last_publish_str
                })
            
            else:
                # OFFLINE status
                with offline_since_lock:
                    if not offline_since:
                        offline_since = now
                        offline_missed_configs.clear()
                        detailed_missed_configs.clear()

                    # Track missed timestamps for each config
                    for cfg in enabled_configs:
                        cfg_id = str(cfg.get("id"))
                        period = int(cfg.get("publish_period", 0)) or 5
                        
                        # Calculate expected timestamps that were missed
                        expected_timestamps = [
                            (offline_since + datetime.timedelta(seconds=i * period)).strftime("%Y-%m-%d %H:%M:%S")
                            for i in range(1, int(delta // period) + 1)
                        ]
                        
                        # Update missed configs
                        if cfg_id not in offline_missed_configs:
                            offline_missed_configs[cfg_id] = []
                        
                        # Add only new timestamps
                        for ts in expected_timestamps:
                            if ts not in offline_missed_configs[cfg_id]:
                                offline_missed_configs[cfg_id].append(ts)
                        
                        # Store detailed config info if not already present
                        if cfg_id not in detailed_missed_configs:
                            detailed_missed_configs[cfg_id] = {
                                "config_data": {
                                    "id": cfg.get("id"),
                                    "data_topic": cfg.get("data_topic"),
                                    "client_id": cfg.get("client_id"),
                                    "payload_tags": cfg.get("payload_tags", {})
                                },
                                "missed_timestamps": offline_missed_configs[cfg_id]
                            }

                return jsonify({
                    "status": "offline",
                    "error": f"No recent publish in {int(delta)} seconds",
                    "last_publish": last_publish_str,
                    "offline_since": offline_since.strftime("%Y-%m-%d %H:%M:%S"),
                    "missed_configs_count": len(offline_missed_configs)
                })
        
        else:
            # No publish has occurred yet
            return jsonify({
                "status": "offline",
                "error": "No MQTT publish has occurred yet.",
                "last_publish": None
            })

# Fetch IO values periodically
def fetch_io_values_periodically():
    while True:
        try:
            response = requests.get(DEVICE_TAG_API_URL, timeout=5)
            response.raise_for_status()
            io_tags = response.json()

            address_to_tag = {}
            modbus_payload = []

            for tag in io_tags:
                try:
                    name = tag.get("io_tag")
                    address = int(tag["address"])
                    data_type = tag.get("data_type")

                    if not name or not data_type:
                        continue

                    address_to_tag[address] = name
                    modbus_payload.append({
                        "address": address,
                        "data_type": data_type,
                        "decimal": tag.get("decimal", 0),
                        "plc_ip": tag.get("plc_ip", "192.168.2.11"),
                        "plc_port": tag.get("plc_port", 502)
                    })
                except Exception:
                    continue  # Skip bad tags

            if not modbus_payload:
                time.sleep(2)
                continue

            result = requests.post(MODBUS_READ_API_URL, json=modbus_payload, timeout=5)
            result.raise_for_status()
            values = {}

            for item in result.json():
                tag_name = address_to_tag.get(item.get("address"))
                if tag_name:
                    values[tag_name] = item.get("value")

            with shared_data_lock:
                shared_io_values.clear()
                shared_io_values.update(values)

        except Exception as e:
            print(f"[ERROR] IO fetch failed: {e}")
        time.sleep(2)

# Fetch calculated values
def fetch_calc_values_periodically():
    while True:
        try:
            response = requests.get(CALC_TAG_API_URL, timeout=5)
            response.raise_for_status()
            calc_data = response.json()

            if isinstance(calc_data, dict):
                with shared_data_lock:
                    shared_calc_values.clear()
                    shared_calc_values.update(calc_data)
        except Exception as e:
            print(f"[ERROR] Calc fetch failed: {e}")
        time.sleep(2)

# Get all MQTT configs
def get_all_mqtt_configs():
    try:
        response = requests.get(MQTT_CONFIG_API_URL, timeout=5)
        response.raise_for_status()
        return response.json()
    except Exception as e:
        print(f"[ERROR] Could not fetch MQTT configs: {e}")
        return []

# Build payload from IO and Calc values
def build_payload(payload_tags):
    with shared_data_lock:
        io_copy = shared_io_values.copy()
        calc_copy = shared_calc_values.copy()

    payload = {}
    for ch_key, tag in payload_tags.items():
        value = calc_copy.get(tag, io_copy.get(tag))
        try:
            payload[ch_key] = float(value)
        except (TypeError, ValueError):
            payload[ch_key] = None
    return payload

# Publish MQTT message
def publish_mqtt(config):
    global last_publish_time
    try:
        payload_tags_raw = config.get("payload_tags", {})
        if isinstance(payload_tags_raw, str):
            payload_tags = json.loads(payload_tags_raw)
        elif isinstance(payload_tags_raw, dict):
            payload_tags = payload_tags_raw
        else:
            return

        topic = config.get("data_topic", "mqtt/data")
        payload_data = build_payload(payload_tags)
        payload = {
            "id": topic.split("/")[-1],
            "dts": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            **payload_data
        }

        client_id = config.get("client_id", "client_" + str(config.get("id", "")))
        client = mqtt.Client(client_id=client_id, protocol=mqtt.MQTTv311)

        # Setup disconnect/reconnect callbacks
        client.on_disconnect = on_disconnect_factory(config.get("id"))
        client.on_connect = on_connect_factory(config, payload_tags)

        if config.get("username"):
            client.username_pw_set(config["username"], config.get("password"))

        if config.get("ssl"):
            import ssl
            client.tls_set(
                ca_certs=config.get("ssl_cert_path", None),
                cert_reqs=ssl.CERT_NONE
            )

        client.connect(config["host"], int(config["port"]), 60)
        client.publish(topic, json.dumps(payload))
        client.disconnect()

        with last_publish_time_lock:
            last_publish_time = datetime.datetime.now()

        print(f"[INFO] Published to {topic}: {payload}")

    except Exception as e:
        print(f"[ERROR] Failed to publish for config {config.get('id')}: {e}")

def on_disconnect_factory(config_id):
    def on_disconnect(client, userdata, rc):
        global last_disconnect_times
        last_disconnect_times[config_id] = datetime.datetime.utcnow()
        print(f"[MQTT] Disconnected for config {config_id} at {last_disconnect_times[config_id]}")
    return on_disconnect


def on_connect_factory(config, payload_tags):
    def on_connect(client, userdata, flags, rc):
        config_id = config.get("id")
        global last_disconnect_times
        if config_id in last_disconnect_times:
            reconnect_time = datetime.datetime.utcnow()
            disconnect_time = last_disconnect_times.pop(config_id)
            print(f"[MQTT] Reconnected for config {config_id}. Replaying data from {disconnect_time} to {reconnect_time}")
            resend_missed_data(config, payload_tags, disconnect_time, reconnect_time)
    return on_connect

def resend_missed_data(config, payload_tags, from_time, to_time):
    try:
        db = pymysql.connect(
            host='localhost',
            user='root',
            password='',
            database='iot_cloud'
        )
        cursor = db.cursor(pymysql.cursors.DictCursor)
        interval = int(config.get('publish_period', 5))
        topic = config.get("data_topic", "mqtt/data") + "/r"

        time_pointer = from_time
        while time_pointer < to_time:
            next_pointer = time_pointer + timedelta(seconds=interval)
            payload = {}

            for ch_key, tag in payload_tags.items():
                if tag.startswith("device:"):
                    tag_type = "device"
                    tag_id = int(tag.split(":")[1])
                elif tag.startswith("calc:"):
                    tag_type = "calc"
                    tag_id = int(tag.split(":")[1])
                else:
                    continue

                cursor.execute("""
                    SELECT value FROM data_logger_values
                    WHERE tag_type=%s AND tag_id=%s AND logged_at BETWEEN %s AND %s
                    ORDER BY logged_at DESC LIMIT 1
                """, (tag_type, tag_id, time_pointer, next_pointer))
                row = cursor.fetchone()
                payload[ch_key] = row["value"] if row else None

            payload_json = json.dumps({
                "id": topic.split("/")[-2],
                "dts": next_pointer.strftime("%Y-%m-%d %H:%M:%S"),
                **payload
            })

            client = mqtt.Client(protocol=mqtt.MQTTv311)
            if config.get("username"):
                client.username_pw_set(config["username"], config.get("password"))
            if config.get("ssl"):
                import ssl
                client.tls_set(ca_certs=config.get("ssl_cert_path", None), cert_reqs=ssl.CERT_NONE)
            client.connect(config["host"], int(config["port"]), 60)
            client.publish(topic, payload_json)
            client.disconnect()

            print(f"[REPLAY] Published to {topic}: {payload_json}")
            time_pointer = next_pointer

        cursor.close()
        db.close()
    except Exception as e:
        print(f"[ERROR] Failed to resend missed data: {e}")

# Start thread for individual config
def start_mqtt_loop_for_config(config):
    config_id = config.get("id")
    if not config_id:
        return

    with active_config_ids_lock:
        if config_id in active_config_ids:
            return
        active_config_ids.add(config_id)

    def loop():
        while True:
            configs = get_all_mqtt_configs()
            current_config = next((c for c in configs if c.get("id") == config_id), None)

            if not current_config:
                print(f"[INFO] Config ID {config_id} no longer exists. Stopping thread.")
                with active_config_ids_lock:
                    active_config_ids.discard(config_id)
                break

            state = current_config.get("state", "enable").lower()

            if state == "enable":
                publish_mqtt(current_config)
            else:
                print(f"[INFO] Config ID {config_id} is disabled. Stopping thread.")
                with active_config_ids_lock:
                    active_config_ids.discard(config_id)
                break

            time.sleep(int(current_config.get("publish_period", 5)))

    threading.Thread(target=loop, daemon=True).start()
    print(f"[INFO] Started MQTT thread for config ID: {config_id}")

# Continuously monitor configs
def monitor_mqtt_configs_continuously():
    while True:
        configs = get_all_mqtt_configs()
        for config in configs:
            start_mqtt_loop_for_config(config)
        time.sleep(5)

# Main loop
def mqtt_publisher_main():
    threading.Thread(target=fetch_io_values_periodically, daemon=True).start()
    threading.Thread(target=fetch_calc_values_periodically, daemon=True).start()
    threading.Thread(target=monitor_mqtt_configs_continuously, daemon=True).start()

# Run both MQTT and Flask server
if __name__ == "__main__":
    print("[INFO] Starting MQTT Publisher...")
    mqtt_publisher_main()

    # Run Flask server for status endpoint
    app.run(host="0.0.0.0", port=5050)
