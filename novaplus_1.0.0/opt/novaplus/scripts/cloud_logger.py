import time
import threading
import requests
import mysql.connector
from datetime import datetime
import hashlib

API_ENDPOINT = "http://127.0.0.1:8000/cloud-database-config"

known_configs = {}  # key: (host, port, db, table), value: {'hash': ..., 'thread': ..., 'stop': ..., 'tags': [...]}
lock = threading.Lock()

def fetch_all_configs():
    try:
        response = requests.get(API_ENDPOINT, timeout=5)
        configs = response.json()
        return [cfg for cfg in configs if cfg.get('enabled')]
    except Exception as e:
        print(f"⚠️ Failed to fetch configs: {e}")
        return []

def config_hash(cfg):
    tag_part = ",".join(sorted(tag['id'] for tag in cfg['tags']))
    config_str = f"{cfg['host']}:{cfg['port']}/{cfg['database_name']}/{cfg['table_name']}|{tag_part}"
    return hashlib.md5(config_str.encode()).hexdigest()

def connect_mysql(cfg):
    temp_conn = mysql.connector.connect(
        host=cfg['host'],
        port=cfg['port'],
        user=cfg['username'],
        password=cfg['password']
    )
    temp_cursor = temp_conn.cursor()
    temp_cursor.execute(f"CREATE DATABASE IF NOT EXISTS `{cfg['database_name']}`")
    temp_conn.commit()
    temp_cursor.close()
    temp_conn.close()

    return mysql.connector.connect(
        host=cfg['host'],
        port=cfg['port'],
        user=cfg['username'],
        password=cfg['password'],
        database=cfg['database_name']
    )

def ensure_table_exists(conn, table_name, tag_columns):
    cursor = conn.cursor()
    columns_sql = ", ".join([f"`{col}` DOUBLE" for col in tag_columns])
    create_sql = f"""
        CREATE TABLE IF NOT EXISTS `{table_name}` (
            id INT AUTO_INCREMENT PRIMARY KEY,
            timestamp DATETIME,
            resolve_time DATETIME,
            {columns_sql}
        )
    """
    cursor.execute(create_sql)
    conn.commit()

    cursor.execute(f"SHOW COLUMNS FROM `{table_name}`")
    existing_columns = set(row[0] for row in cursor.fetchall())

    for col in tag_columns:
        if col not in existing_columns:
            cursor.execute(f"ALTER TABLE `{table_name}` ADD COLUMN `{col}` DOUBLE")
            print(f"🛠️ Added missing column `{col}` to table `{table_name}`")

    conn.commit()

def fetch_plc_value(tag_id):
    import random
    return round(random.uniform(0, 100), 2)

def log_data(cfg, stop_event, tag_ids, tag_columns):
    conn = connect_mysql(cfg)
    cursor = conn.cursor()

    print(f"▶️ Started logging for database: {cfg['database_name']}, table: {cfg['table_name']}")

    while not stop_event.is_set():
        ensure_table_exists(conn, cfg['table_name'], tag_columns)

        timestamp = datetime.now()
        values = [fetch_plc_value(tag_id) for tag_id in tag_ids]

        placeholders = ', '.join(['%s'] * (2 + len(values)))
        column_names = ', '.join(['`timestamp`', '`resolve_time`'] + [f"`{col}`" for col in tag_columns])
        sql = f"INSERT INTO `{cfg['table_name']}` ({column_names}) VALUES ({placeholders})"
        cursor.execute(sql, [timestamp, None] + values)
        conn.commit()

        print(f"[{timestamp}] Logged to {cfg['table_name']} → {dict(zip(tag_columns, values))}")
        time.sleep(cfg['interval'])

def config_watcher():
    global known_configs

    while True:
        configs = fetch_all_configs()

        # Build set of keys for new configs
        active_keys = set()
        new_config_map = {}

        for cfg in configs:
            key = (cfg['host'], cfg['port'], cfg['database_name'], cfg['table_name'])
            active_keys.add(key)
            new_config_map[key] = cfg

        with lock:
            # 🔁 Handle new or updated configs
            for key, cfg in new_config_map.items():
                new_hash = config_hash(cfg)
                tag_ids = [tag['id'] for tag in cfg['tags']]
                tag_columns = [tag['name'].replace(" ", "_").lower() for tag in cfg['tags']]

                if key not in known_configs:
                    print(f"🆕 New config detected: {key}")
                    stop_event = threading.Event()
                    thread = threading.Thread(target=log_data, args=(cfg, stop_event, tag_ids, tag_columns), daemon=True)
                    known_configs[key] = {
                        'hash': new_hash,
                        'thread': thread,
                        'stop': stop_event,
                        'tag_ids': tag_ids,
                        'tag_columns': tag_columns,
                    }
                    thread.start()

                elif known_configs[key]['hash'] != new_hash:
                    print(f"🔁 Updated config: Restarting thread for {key}")
                    # Stop old thread
                    known_configs[key]['stop'].set()

                    stop_event = threading.Event()
                    thread = threading.Thread(target=log_data, args=(cfg, stop_event, tag_ids, tag_columns), daemon=True)
                    known_configs[key] = {
                        'hash': new_hash,
                        'thread': thread,
                        'stop': stop_event,
                        'tag_ids': tag_ids,
                        'tag_columns': tag_columns,
                    }
                    thread.start()

            # ❌ Handle removed/disabled configs
            for key in list(known_configs.keys()):
                if key not in active_keys:
                    print(f"⛔ Disabling config: {key}")
                    known_configs[key]['stop'].set()
                    del known_configs[key]

        time.sleep(2)


if __name__ == "__main__":
    print("📡 Starting Cloud Logger...")
    threading.Thread(target=config_watcher, daemon=True).start()

    try:
        while True:
            time.sleep(5)
    except KeyboardInterrupt:
        print("🛑 Stopped by user.")
