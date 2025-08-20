import requests
import time
import threading
from flask import Flask, jsonify
from simpleeval import simple_eval

app = Flask(__name__)

# === USER CONFIGURATION ===
LARAVEL_BASE_URL = "http://localhost:8000"
CONFIG_REFRESH_INTERVAL = 0.5  # seconds
POLLING_INTERVAL = 0.5         # seconds

# === INTERNAL STATE ===
latest_values = {}
calc_values = {}
io_tag_configs = []
calc_formulas = {}
config_lock = threading.Lock()


def fetch_configs():
    global io_tag_configs, calc_formulas
    try:
        # Fetch IO Tag configs
        io_response = requests.get(f"{LARAVEL_BASE_URL}/device-connections", timeout=5)
        if io_response.status_code == 200:
            with config_lock:
                io_tag_configs.clear()
                io_tag_configs.extend(io_response.json())
        else:
            print("[ERROR] Failed to fetch device connections:", io_response.status_code)

        # Fetch Calc Formulas
        calc_response = requests.get(f"{LARAVEL_BASE_URL}/calc-tag-device-connections", timeout=5)
        if calc_response.status_code == 200:
            calc_tag_list = calc_response.json()
            with config_lock:
                calc_formulas.clear()
                for item in calc_tag_list:
                    calc_formulas[item["calc_tag"]] = item["formula"]
        else:
            print("[ERROR] Failed to fetch calc formulas:", calc_response.status_code)

    except Exception as e:
        print(f"[ERROR] Exception while fetching configs: {e}")
def fetch_io_values():
    global latest_values
    url = "http://localhost:5000/read_modbus"

    with config_lock:
        payload = [tag.copy() for tag in io_tag_configs]

    try:
        response = requests.post(url, json=payload, timeout=5)  # increase timeout
        if response.status_code == 200:
            data = response.json()
            with config_lock:
                for item in data:
                    tag_name = item.get("io_tag")
                    if tag_name and "value" in item:
                        old_value = latest_values.get(tag_name)
                        new_value = item["value"]
                        latest_values[tag_name] = new_value
                        print(f"[DEBUG] IO tag {tag_name} updated {old_value} -> {new_value}")
        else:
            print(f"[ERROR] Bad response from IO fetcher: {response.status_code}")
    except Exception as e:
        print(f"[ERROR] Exception fetching IO values: {e}")


import re

def evaluate_formulas():
    global calc_values
    results = {}

    with config_lock:
        for tag, formula in calc_formulas.items():
            try:
                var_map = {}
                safe_formula = formula

                # Extract all {tag} and bare tag patterns
                wrapped_tags = re.findall(r'\{([^{}]+)\}', formula)
                bare_tags = re.findall(r'\b(?!v\d+\b)([A-Za-z0-9 _:-]+)\b', formula)
                all_tags = set(wrapped_tags + bare_tags)

                for idx, tag_name in enumerate(all_tags):
                    value = latest_values.get(tag_name)

                    # Replace None with 0 to prevent eval errors
                    if value is None:
                        value = 0

                    safe_var = f"v{idx}"
                    var_map[safe_var] = value

                    # Replace wrapped and bare tags with safe_var
                    safe_formula = re.sub(rf'\{{{re.escape(tag_name)}\}}', safe_var, safe_formula)
                    safe_formula = re.sub(rf'\b{re.escape(tag_name)}\b', safe_var, safe_formula)

                print(f"[DEBUG] Tag: {tag}, Formula: {formula}, Safe Formula: {safe_formula}, Vars: {var_map}")

                # Evaluate safely
                result = simple_eval(safe_formula, names=var_map)

                results[tag] = {
                    "value": result,
                    "status": "success"
                }

            except Exception as e:
                print(f"[ERROR] Failed to evaluate formula for {tag}: {e}")
                results[tag] = {
                    "value": "N/A",
                    "status": "error"
                }

    calc_values = results


def io_polling_loop():
    while True:
        fetch_io_values()
        evaluate_formulas()
        print("[INFO] Updated calc values:", calc_values)
        time.sleep(POLLING_INTERVAL)


def config_refresh_loop():
    while True:
        fetch_configs()
        print("[INFO] Refreshed configs from Laravel")
        time.sleep(CONFIG_REFRESH_INTERVAL)


def calculate_tag(calc_tag_name):
    """
    Fetch a calculated value by tag name from the Python calc tag server (port 5001).
    """
    try:
        url = "http://localhost:5001/calc_tags"
        response = requests.get(url, timeout=3)

        if response.status_code == 200:
            calc_values = response.json()
            return calc_values.get(calc_tag_name, None)
        else:
            print(f"[ERROR] HTTP {response.status_code} from calc server for tag '{calc_tag_name}'")
            return None

    except Exception as e:
        print(f"[ERROR] Exception fetching calc tag '{calc_tag_name}': {e}")
        return None


# === FLASK ROUTE ===
@app.route('/calc_tags')
def get_calc_tags():
    return jsonify(calc_values)


# === MAIN ENTRY POINT ===
if __name__ == "__main__":
    print("[INFO] Starting background threads...")
    threading.Thread(target=config_refresh_loop, daemon=True).start()
    threading.Thread(target=io_polling_loop, daemon=True).start()

    print("[INFO] Starting Flask server for calc_tags on port 5001...")
    app.run(host="0.0.0.0", port=5001)
