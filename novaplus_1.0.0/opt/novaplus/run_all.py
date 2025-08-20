#!/usr/bin/env python3
import subprocess
import threading
import os
import signal
import sys
import time

# List of Python worker scripts
SCRIPTS = [
    "calc_processor.py",
    "cloud_logger.py",
    "data_logger.py",
    "modbus_reader.py",
    "mqtt_publisher.py",
    "mqtt_republisher.py",
]

PROCESSES = []

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SCRIPTS_DIR = os.path.join(BASE_DIR, "scripts")  # updated path

def run_script(script_name):
    script_path = os.path.join(SCRIPTS_DIR, script_name)
    while True:
        try:
            print(f"[INFO] Starting {script_name}...")
            proc = subprocess.Popen(
                ["/opt/novaplus/.venv/bin/python", script_path],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            PROCESSES.append(proc)

            # Stream logs
            for line in iter(proc.stdout.readline, b''):
                print(f"[{script_name} STDOUT] {line.decode().strip()}")
            for line in iter(proc.stderr.readline, b''):
                print(f"[{script_name} STDERR] {line.decode().strip()}")

            proc.wait()
        except Exception as e:
            print(f"[ERROR] {script_name} crashed: {e}")
        print(f"[INFO] Restarting {script_name} in 5s...")
        time.sleep(5)

def shutdown_handler(sig, frame):
    print("[INFO] Shutting down all worker scripts...")
    for proc in PROCESSES:
        try:
            proc.terminate()
        except Exception:
            pass
    sys.exit(0)

if __name__ == "__main__":
    signal.signal(signal.SIGINT, shutdown_handler)
    signal.signal(signal.SIGTERM, shutdown_handler)

    threads = []
    for script in SCRIPTS:
        t = threading.Thread(target=run_script, args=(script,), daemon=True)
        t.start()
        threads.append(t)

    # Keep supervisor alive
    for t in threads:
        t.join()
