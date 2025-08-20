import json
import time
import threading
import mysql.connector
import requests
from datetime import datetime, timedelta

# === CONFIG OF DB ===
DB_CONFIG = {
    'user': 'novaflow',
    'password': 'Nov@flow6889',
    'host': '127.0.0.1',
    'database': 'novaflow'
}

CALC_TAG_API_URL = "http://localhost:5001/calc_tags"
DEVICE_TAG_API_URL = "http://localhost:8000/device-connections"
MODBUS_READ_API_URL = "http://localhost:5000/read_modbus"

logger_threads = {}
lock = threading.Lock()

# Shared tag values
shared_io_values = {}
shared_calc_values = {}
shared_data_lock = threading.Lock()

# Caches for resolving tag details
device_address_cache = {}
calc_tag_name_cache = {}

def get_db_connection():
    return mysql.connector.connect(**DB_CONFIG)

def get_active_loggers():
    conn = get_db_connection()
    cursor = conn.cursor(dictionary=True)
    cursor.execute("SELECT * FROM data_loggers WHERE enabled = 1")
    loggers = cursor.fetchall()
    conn.close()
    return loggers

def save_logger_value(cursor, logger_id, tag_type, tag_id, value):
    # Always insert a new row (no overwrite)
    cursor.execute("""
        INSERT INTO data_logger_values (data_logger_id, tag_type, tag_id, value, logged_at)
        VALUES (%s, %s, %s, %s, NOW())
    """, (logger_id, tag_type, tag_id, value))

def fetch_io_values_periodically():
    while True:
        try:
            io_response = requests.get(DEVICE_TAG_API_URL, timeout=5)
            if io_response.status_code == 200:
                io_tags = io_response.json()
                response = requests.post(MODBUS_READ_API_URL, json=io_tags, timeout=5)
                if response.status_code == 200:
                    values = {str(item["address"]): item["value"] for item in response.json()}
                    with shared_data_lock:
                        shared_io_values.clear()
                        shared_io_values.update(values)
        except Exception as e:
            print("[ERROR] IO fetch exception:", e)
        time.sleep(2)

def fetch_calc_values_periodically():
    while True:
        try:
            response = requests.get(CALC_TAG_API_URL, timeout=5)
            if response.status_code == 200:
                data = response.json()
                print(f"[DEBUG] Fetched calc tags: {data}")
                with shared_data_lock:
                    shared_calc_values.clear()
                    shared_calc_values.update(data)
        except Exception as e:
            print("[ERROR] Calc fetch exception:", e)
        time.sleep(2)

def resolve_device_address(device_id):
    if device_id in device_address_cache:
        return device_address_cache[device_id]
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute("SELECT modbus_address FROM device_connections WHERE id = %s", (device_id,))
    row = cursor.fetchone()
    conn.close()
    if row:
        device_address_cache[device_id] = str(row[0])
        return str(row[0])
    return None

def resolve_calc_tag_name(calc_id):
    if calc_id in calc_tag_name_cache:
        return calc_tag_name_cache[calc_id]
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute("SELECT calc_tag FROM calc_tag_device_connections WHERE id = %s", (calc_id,))
    row = cursor.fetchone()
    conn.close()
    if row:
        calc_tag_name_cache[calc_id] = row[0]
        return row[0]
    return None

def parse_tag_id(tag_str):
    try:
        tag_type, tag_id = tag_str.split(":")
        return tag_type.strip(), int(tag_id)
    except:
        return None, None

def logger_worker(logger):
    logger_id = logger['id']
    interval = logger['interval']
    duration = logger['duration']
    enabled = logger['enabled']

    try:
        tag_ids = json.loads(logger['tag_ids'])
    except json.JSONDecodeError:
        print(f"[ERROR] Invalid tag_ids JSON for logger {logger_id}")
        return

    tag_map = {}
    for tag in tag_ids:
        tag_type, tag_id = parse_tag_id(tag)
        if tag_type == "device":
            tag_map[tag] = resolve_device_address(tag_id)
        elif tag_type == "calc":
            tag_map[tag] = resolve_calc_tag_name(tag_id)

    print(f"[INFO] Logger {logger_id} {'started' if enabled else 'paused'} (interval: {interval}s, store duration: {duration}d)")
    next_run = time.time()

    while True:
        # Check if logger is still enabled
        conn = get_db_connection()
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT enabled FROM data_loggers WHERE id = %s", (logger_id,))
        result = cursor.fetchone()
        conn.close()
        
        if not result or not result['enabled']:
            print(f"[INFO] Logger {logger_id} is disabled, stopping...")
            with lock:
                if logger_id in logger_threads:
                    del logger_threads[logger_id]
            return

        start_time = time.time()

        with shared_data_lock:
            io_values = shared_io_values.copy()
            calc_values = shared_calc_values.copy()

        try:
            conn = get_db_connection()
            cursor = conn.cursor()
            for tag in tag_ids:
                tag_type, tag_id = parse_tag_id(tag)
                if not tag_type or tag_id is None:
                    continue

                resolved = tag_map.get(tag)
                if resolved is None:
                    continue

                value = None

                if tag_type == "device" and resolved in io_values:
                    value = io_values[resolved]
                elif tag_type == "calc" and resolved in calc_values:
                    val_entry = calc_values[resolved]
                    if isinstance(val_entry, dict):
                        value = val_entry.get("value")
                    else:
                        value = val_entry

                    print(f"[DEBUG] Looking for calc tag '{resolved}' in shared_calc_values, found value: {value}")

                try:
                    value = float(value)
                except (TypeError, ValueError):
                    continue

                print(f"[INFO] Logger {logger_id} logging {tag_type}:{tag_id} = {value}")
                save_logger_value(cursor, logger_id, tag_type, tag_id, value)

            conn.commit()
            conn.close()
        except Exception as e:
            print(f"[ERROR] Logger {logger_id} DB error:", e)

        elapsed = time.time() - start_time
        next_run += interval
        sleep_time = max(0, next_run - time.time())

        if elapsed > interval:
            print(f"[WARN] Logger {logger_id} is running behind by {elapsed - interval:.2f}s")
            next_run = time.time()

        time.sleep(sleep_time)

def start_logger_threads():
    while True:
        active_loggers = get_active_loggers()
        current_logger_ids = {logger['id'] for logger in active_loggers}
        
        with lock:
            # Stop threads for loggers that are no longer active
            to_remove = [logger_id for logger_id in logger_threads if logger_id not in current_logger_ids]
            for logger_id in to_remove:
                logger_threads[logger_id].join()
                del logger_threads[logger_id]
            
            # Start threads for new active loggers
            for logger in active_loggers:
                logger_id = logger['id']
                if logger_id not in logger_threads:
                    t = threading.Thread(target=logger_worker, args=(logger,), daemon=True)
                    logger_threads[logger_id] = t
                    t.start()
        time.sleep(5)

def delete_expired_logs():
    while True:
        try:
            conn = get_db_connection()
            cursor = conn.cursor(dictionary=True)
            cursor.execute("SELECT id, duration FROM data_loggers WHERE enabled = 1")
            loggers = cursor.fetchall()

            for logger in loggers:
                logger_id = logger['id']
                duration_days = logger['duration']  # Now interpreted as days
                cutoff = datetime.now() - timedelta(days=duration_days)

                cursor.execute("""
                    DELETE FROM data_logger_values
                    WHERE data_logger_id = %s AND logged_at < %s
                """, (logger_id, cutoff))

            conn.commit()
            conn.close()
            print("[INFO] Old data cleaned up.")
        except Exception as e:
            print("[ERROR] Cleanup error:", e)

        time.sleep(3600)  # Run every hour in production

if __name__ == "__main__":
    print("[INFO] Starting Data Logger Manager...")

    threading.Thread(target=fetch_io_values_periodically, daemon=True).start()
    threading.Thread(target=fetch_calc_values_periodically, daemon=True).start()
    threading.Thread(target=start_logger_threads, daemon=True).start()
    threading.Thread(target=delete_expired_logs, daemon=True).start()

    try:
        while True:
            time.sleep(60)
    except KeyboardInterrupt:
        print("\n[INFO] Shutting down logger manager.")
