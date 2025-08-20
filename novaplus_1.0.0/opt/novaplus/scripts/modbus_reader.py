from flask import Flask, request, jsonify
from pymodbus.client import ModbusTcpClient
import struct
from flask_cors import CORS
from collections import defaultdict

app = Flask(__name__)
CORS(app)

def decode_registers(registers, data_type):
    if not isinstance(registers, list) or not registers:
        return None
    if len(registers) < 2 and data_type in ["int32", "uint32", "float32", "char"]:
        return None

    try:
        if data_type == "int16":
            return registers[0] if registers[0] < 32768 else registers[0] - 65536
        elif data_type == "uint16":
            return registers[0]
        elif data_type == "int32":
            return (registers[1] << 16) | registers[0]
        elif data_type == "uint32":
            return (registers[1] << 16) | registers[0]
        elif data_type == "float32":
            raw_bytes = struct.pack(">HH", registers[1], registers[0])
            return struct.unpack(">f", raw_bytes)[0]
        elif data_type == "bool":
            return bool(registers[0] & 0x01)
        elif data_type == "char":
            return struct.pack(">HH", registers[1], registers[0]).decode('ascii', errors='ignore').strip()
        else:
            return None
    except Exception as e:
        print(f"[ERROR] decode_registers failed: {e}")
        return None

def get_modbus_type(address):
    if 1 <= address <= 99999:
        return "coils", address - 1
    elif 100001 <= address <= 199999:
        return "discrete_inputs", address - 100001
    elif 300001 <= address <= 399999:
        return "input_registers", address - 300001
    elif 400001 <= address <= 499999:
        return "holding_registers", address - 400001
    else:
        return None, None

@app.route('/read_modbus', methods=['POST'])
def read_modbus():
    if not request.is_json:
        return jsonify({"error": "Content-Type must be application/json"}), 415

    data = request.get_json()
    if not isinstance(data, list) or len(data) == 0:
        return jsonify({"error": "Expected a JSON list of read configurations"}), 400

    all_results = []
    device_groups = defaultdict(list)

    # Group tags by (ip, port)
    for entry in data:
        ip = entry.get("plc_ip")
        port = int(entry.get("plc_port", 502))
        if ip:
            device_groups[(ip, port)].append(entry)

    # Process each group (device)
    for (ip, port), entries in device_groups.items():
        print(f"[INFO] Connecting to {ip}:{port} for {len(entries)} tag(s)")
        client = ModbusTcpClient(ip, port=port)
        if not client.connect():
            print(f"[ERROR] Failed to connect to {ip}:{port}")
            for entry in entries:
                all_results.append({
                    "address": entry.get("address"),
                    "type": entry.get("data_type", "unknown"),
                    "decimal_places": entry.get("decimal", 0),
                    "value": None,
                    "status": "disconnected",
                    "io_tag": entry.get("io_tag", "Unknown"),
                    "unit": entry.get("unit", ""),
                    "plc_ip": ip,
                    "plc_port": port
                })
            continue

        for entry in entries:
            try:
                address = int(entry.get("address"))
                data_type = entry.get("data_type", "int16").lower()
                decimal_places = int(entry.get("decimal", 0))
                io_tag = entry.get("io_tag", "Unknown")
                unit = entry.get("unit", "")

                modbus_type, base_address = get_modbus_type(address)
                registers_needed = 2 if data_type in ["int32", "uint32", "float32", "char"] else 1

                print(f"[READ] {io_tag} @ {address} ({modbus_type}, {data_type})")

                value = None
                status = "connected"

                if modbus_type == "coils":
                    result = client.read_coils(base_address, count=1)
                    value = bool(result.bits[0]) if not result.isError() else None

                elif modbus_type == "discrete_inputs":
                    result = client.read_discrete_inputs(base_address, count=1)
                    value = bool(result.bits[0]) if not result.isError() else None

                elif modbus_type == "input_registers":
                    result = client.read_input_registers(base_address, count=registers_needed)
                    if not result.isError() and hasattr(result, "registers"):
                        value = decode_registers(result.registers, data_type)

                elif modbus_type == "holding_registers":
                    result = client.read_holding_registers(base_address, count=registers_needed)
                    if not result.isError() and hasattr(result, "registers"):
                        value = decode_registers(result.registers, data_type)

                if isinstance(value, (int, float)) and decimal_places > 0:
                    value = round(value / (10 ** decimal_places), decimal_places)

                all_results.append({
                    "address": address,
                    "type": data_type,
                    "decimal_places": decimal_places,
                    "value": value,
                    "status": status,
                    "io_tag": io_tag,
                    "unit": unit,
                    "plc_ip": ip,
                    "plc_port": port
                })

            except Exception as e:
                print(f"[ERROR] Failed to read tag '{entry.get('io_tag')}' from {ip}:{port} - {e}")
                all_results.append({
                    "address": entry.get("address"),
                    "type": entry.get("data_type", "unknown"),
                    "decimal_places": entry.get("decimal", 0),
                    "value": None,
                    "status": "error",
                    "io_tag": entry.get("io_tag", "Unknown"),
                    "unit": entry.get("unit", ""),
                    "plc_ip": ip,
                    "plc_port": port
                })

        client.close()

    return jsonify(all_results)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=False)
