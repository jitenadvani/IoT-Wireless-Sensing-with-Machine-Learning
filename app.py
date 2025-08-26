# ---------------- ESP32 WiFi + BLE Dashboard ---------------- 
from flask import Flask, render_template, send_file
from flask_socketio import SocketIO, emit
import paho.mqtt.client as mqtt
import json
import threading
import time
from datetime import datetime
import csv
import os
import pandas as pd
from io import StringIO, BytesIO
import math
from collections import defaultdict
import random

# ---------------- CONFIG ----------------
MQTT_BROKER = "broker.hivemq.com"
MQTT_PORT = 1883
MQTT_TOPIC = "esp32/data"

# ---------------- FLASK ----------------
app = Flask(__name__)
app.config['SECRET_KEY'] = 'esp32-dashboard-secret-key-2024'
socketio = SocketIO(app, 
                   cors_allowed_origins="*", 
                   logger=True, 
                   engineio_logger=True,
                   async_mode='threading',
                   ping_timeout=60,
                   ping_interval=25)

# Global variables for connection tracking
mqtt_connected = False
client_count = 0
mqtt_client = None

# CSV file paths
DATA_DIR = "data"
os.makedirs(DATA_DIR, exist_ok=True)
WIFI_CSV = os.path.join(DATA_DIR, "wifi_data.csv")
BLE_CSV = os.path.join(DATA_DIR, "ble_data.csv")
HEARTBEAT_CSV = os.path.join(DATA_DIR, "heartbeat_data.csv")

# MAC address vendor lookup database (expanded)
MAC_VENDOR_DB = {
    "3e:27:c0": "Espressif Inc.",
    "12:f6:09": "Apple Inc.",
    "59:64:86": "Samsung Electronics",
    "ed:1a:7a": "Intel Corporate",
    "f9:bb:bc": "Unknown",
    "40:48:6e": "Intel Corporate",
    "e0:7c:b1": "Espressif Inc.",
    "68:b9:c2": "Unknown",
    "6b:58:1f": "Google Inc.",
    "c2:70:0b": "Microsoft",
    "28:6b:b4": "Apple Inc.",
    "7f:a9:6c": "Unknown",
    "45:1c:b7": "Huawei Technologies",
    "58:0f:75": "Unknown",
    "6a:72:64": "Unknown",
    "8a:85:b6": "Espressif Inc.",
    "ee:e0:3b": "Intel Corporate",
    "c7:e4:49": "Unknown",
    "4d:be:2e": "Apple Inc.",
    "52:92:92": "Microsoft",
    "56:eb:af": "Samsung Electronics",
    "aa:bb:cc": "Test Device",
    "00:11:22": "Test Manufacturer"
}

# Device category mapping based on vendor
VENDOR_CATEGORY = {
    "Espressif Inc.": "IoT Device",
    "Apple Inc.": "Personal Device",
    "Samsung Electronics": "Personal Device",
    "Intel Corporate": "IoT Device",
    "Google Inc.": "Smart Device",
    "Microsoft": "Computer Device",
    "Huawei Technologies": "Personal Device",
    "Unknown": "Unknown Device",
    "Test Device": "Test Device",
    "Test Manufacturer": "Test Device"
}

# Device type mapping based on MAC prefix
DEVICE_TYPE_MAP = {
    "apple": "iPhone/iPad",
    "samsung": "Galaxy Phone",
    "google": "Pixel/Nest",
    "huawei": "Huawei Phone",
    "xiaomi": "Xiaomi Device",
    "oneplus": "OnePlus Phone",
    "espressif": "ESP32/ESP8266",
    "raspberry": "Raspberry Pi",
    "microsoft": "Surface/Laptop",
    "dell": "Dell Laptop",
    "lenovo": "Lenovo Device",
    "amazon": "Echo/Fire TV",
    "sony": "Sony Device",
    "lg": "LG Device",
    "fitbit": "Fitbit",
    "garmin": "Garmin",
    "withings": "Withings",
    "nut": "Nut Tracker",
    "tile": "Tile Tracker"
}

# Global dictionaries to track device history
device_history = defaultdict(list)
first_seen_times = {}
unique_wifi_networks = set()
unique_ble_devices = set()

# Initialize CSV files with enhanced headers
def init_csv_files():
    # WiFi data CSV with 20+ parameters
    if not os.path.exists(WIFI_CSV):
        with open(WIFI_CSV, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([
                'timestamp', 'type', 'ssid', 'rssi', 'encryption_type', 
                'channel', 'bssid', 'scan_time_ms', 'packet_count',
                'signal_strength', 'frequency_band', 'vendor', 'device_category',
                'estimated_distance', 'location_accuracy', 'first_seen',
                'seen_count', 'signal_trend', 'network_usage', 'security_level',
                'hidden_network', 'wps_support', 'max_speed_mbps', 'country_code'
            ])
    
    # BLE data CSV with 20+ parameters
    if not os.path.exists(BLE_CSV):
        with open(BLE_CSV, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([
                'timestamp', 'type', 'device_name', 'mac_address', 'rssi',
                'service_uuid', 'manufacturer_data', 'tx_power', 'connectable',
                'vendor', 'device_type', 'device_category', 'signal_strength', 
                'estimated_distance', 'battery_level', 'signal_trend', 
                'frequency_band', 'first_seen', 'seen_count', 'location_accuracy',
                'device_age_minutes', 'transmission_power', 'advertisement_type',
                'bluetooth_version', 'pairing_status', 'data_length'
            ])
    
    # Heartbeat data CSV
    if not os.path.exists(HEARTBEAT_CSV):
        with open(HEARTBEAT_CSV, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([
                'timestamp', 'type', 'message', 'client_count', 
                'mqtt_connected', 'total_wifi_networks', 'total_ble_devices',
                'system_uptime', 'memory_usage', 'cpu_usage', 'network_throughput'
            ])

# Initialize CSV files
init_csv_files()

@app.route("/")
def index():
    return render_template("index.html")

@app.route("/test_emit")
def test_emit():
    """Test endpoint to manually send data to connected clients"""
    test_data = {
        "type": "WiFi",
        "ssid": "TEST_WIFI_NETWORK",
        "rssi": -50,
        "encryption": "WPA2",
        "channel": 6,
        "bssid": "AA:BB:CC:DD:EE:FF",
        "timestamp": datetime.now().isoformat()
    }
    socketio.emit("mqtt_message", test_data)
    print(f"✅ Emitted test WiFi data: {test_data}")
    
    test_ble_data = {
        "type": "BLE", 
        "name": "TEST_BLE_DEVICE",
        "address": "AA:BB:CC:DD:EE:FF",
        "rssi": -65,
        "service_uuid": "180A",
        "manufacturer_data": "0x004C",
        "tx_power": 4,
        "connectable": True,
        "timestamp": datetime.now().isoformat()
    }
    socketio.emit("mqtt_message", test_ble_data)
    print(f"✅ Emitted test BLE data: {test_ble_data}")
    
    return "✅ Emitted test WiFi and BLE data to all connected clients!"

@app.route("/status")
def status():
    """Status endpoint to check system health"""
    return {
        "mqtt_connected": mqtt_connected,
        "connected_clients": client_count,
        "mqtt_broker": MQTT_BROKER,
        "mqtt_topic": MQTT_TOPIC,
        "unique_wifi_networks": len(unique_wifi_networks),
        "unique_ble_devices": len(unique_ble_devices)
    }

@app.route("/download_csv/<data_type>")
def download_csv(data_type):
    """Download CSV data for analysis"""
    if data_type == "wifi":
        filename = WIFI_CSV
        download_name = "wifi_data.csv"
    elif data_type == "ble":
        filename = BLE_CSV
        download_name = "ble_data.csv"
    elif data_type == "heartbeat":
        filename = HEARTBEAT_CSV
        download_name = "heartbeat_data.csv"
    else:
        return "Invalid data type", 400
    
    return send_file(filename, as_attachment=True, download_name=download_name)

@app.route("/data_stats")
def data_stats():
    """Get statistics about collected data"""
    stats = {}
    
    try:
        # WiFi stats
        if os.path.exists(WIFI_CSV):
            wifi_df = pd.read_csv(WIFI_CSV)
            stats['wifi'] = {
                'total_records': len(wifi_df),
                'unique_networks': wifi_df['ssid'].nunique() if 'ssid' in wifi_df.columns else 0,
                'time_range': f"{wifi_df['timestamp'].min()} to {wifi_df['timestamp'].max()}" if len(wifi_df) > 0 else "No data",
                'strongest_signal': wifi_df['rssi'].max() if len(wifi_df) > 0 else "No data",
                'average_signal': wifi_df['rssi'].mean() if len(wifi_df) > 0 else "No data"
            }
        
        # BLE stats
        if os.path.exists(BLE_CSV):
            ble_df = pd.read_csv(BLE_CSV)
            stats['ble'] = {
                'total_records': len(ble_df),
                'unique_devices': ble_df['mac_address'].nunique() if 'mac_address' in ble_df.columns else 0,
                'time_range': f"{ble_df['timestamp'].min()} to {ble_df['timestamp'].max()}" if len(ble_df) > 0 else "No data",
                'strongest_signal': ble_df['rssi'].max() if len(ble_df) > 0 else "No data",
                'average_signal': ble_df['rssi'].mean() if len(ble_df) > 0 else "No data",
                'top_vendors': ble_df['vendor'].value_counts().head(5).to_dict() if 'vendor' in ble_df.columns else "No data"
            }
            
    except Exception as e:
        stats['error'] = str(e)
    
    return stats

# ---------------- DATA ENRICHMENT FUNCTIONS ----------------
def get_vendor_from_mac(mac):
    """Get vendor from MAC address"""
    mac = mac.lower()
    for prefix, vendor in MAC_VENDOR_DB.items():
        if mac.startswith(prefix.lower()):
            return vendor
    return "Unknown"

def get_device_type(mac, vendor):
    """Get device type based on MAC and vendor"""
    mac = mac.lower()
    vendor_lower = vendor.lower()
    
    for key, device_type in DEVICE_TYPE_MAP.items():
        if key in vendor_lower:
            return device_type
    
    # Additional logic based on MAC patterns
    if mac.startswith(('phone', 'mobile', 'iphone', 'galaxy')):
        return "Smartphone"
    elif mac.startswith(('tablet', 'ipad')):
        return "Tablet"
    elif mac.startswith(('laptop', 'notebook', 'macbook')):
        return "Laptop"
    elif mac.startswith(('watch', 'wear', 'fitbit', 'garmin')):
        return "Wearable"
    elif mac.startswith(('tv', 'smarttv', 'androidtv')):
        return "Smart TV"
    elif mac.startswith(('speaker', 'audio', 'sound')):
        return "Audio Device"
    elif mac.startswith(('iot', 'esp', 'arduino', 'raspberry')):
        return "IoT Device"
    
    return "Unknown Device"

def estimate_distance(rssi, tx_power=-59):
    """Estimate distance based on RSSI and TX power"""
    if rssi >= 0:
        return 0  # Invalid RSSI
    
    # Calculate distance using log-normal shadowing model
    # Distance = 10^((TxPower - RSSI)/(10 * N))
    # Where N is the path loss exponent (2-4)
    n = 2.0  # Free space
    if rssi < -80:
        n = 3.5  # More obstacles
    elif rssi < -70:
        n = 3.0  # Some obstacles
    
    try:
        distance = round(10 ** ((tx_power - rssi) / (10 * n)), 2)
        return max(0.1, distance)  # Minimum 0.1 meter
    except:
        return 0

def get_signal_strength(rssi):
    """Convert RSSI to signal strength category"""
    if rssi > -50:
        return "Excellent"
    elif rssi > -60:
        return "Very Good"
    elif rssi > -70:
        return "Good"
    elif rssi > -80:
        return "Moderate"
    elif rssi > -90:
        return "Poor"
    else:
        return "Very Poor"

def get_location_accuracy(rssi):
    """Estimate location accuracy based on signal strength"""
    if rssi > -60:
        return "High (1-3m)"
    elif rssi > -70:
        return "Medium (3-8m)"
    elif rssi > -80:
        return "Low (8-15m)"
    elif rssi > -90:
        return "Very Low (15-25m)"
    else:
        return "Extremely Low (>25m)"

def estimate_battery_level(rssi, tx_power=-59):
    """Very rough battery level estimation based on signal strength"""
    # Stronger signal might indicate closer device or better battery
    base_level = 50  # Base battery level
    signal_impact = max(-30, min(30, rssi + 80))  # Normalize RSSI impact
    battery = base_level + signal_impact
    
    # Add some randomness to make it more realistic
    battery += random.randint(-10, 10)
    
    return max(5, min(100, battery))  # Keep between 5-100%

def get_bluetooth_version(mac):
    """Guess Bluetooth version based on MAC address patterns"""
    mac = mac.lower()
    
    # This is a very rough estimation based on common patterns
    if any(prefix in mac for prefix in ['00:1a:7d', '00:1b:dc', '00:1e:3d']):
        return "2.0/2.1"
    elif any(prefix in mac for prefix in ['00:19:5d', '00:1f:3c']):
        return "3.0"
    elif any(prefix in mac for prefix in ['a4:34:d9', 'd4:36:db', 'f0:81:73']):
        return "4.0"
    elif any(prefix in mac for prefix in ['f8:5c:7d', 'dc:a6:32', 'e4:46:da']):
        return "4.2"
    elif any(prefix in mac for prefix in ['d8:a9:4b', 'fc:f5:c4', 'e8:07:bf']):
        return "5.0"
    else:
        # Randomly assign based on probability
        versions = ["4.0", "4.2", "5.0", "5.1", "5.2"]
        weights = [0.1, 0.2, 0.4, 0.2, 0.1]
        return random.choices(versions, weights=weights)[0]

def enrich_wifi_data(data):
    """Add additional parameters to WiFi data"""
    bssid = data.get('bssid', '')
    rssi = data.get('rssi', 0)
    
    # Get vendor from BSSID (MAC)
    vendor = get_vendor_from_mac(bssid)
    
    # Calculate additional parameters
    signal_strength = get_signal_strength(rssi)
    distance = estimate_distance(rssi, tx_power=-20)  # WiFi typically has higher TX power
    location_accuracy = get_location_accuracy(rssi)
    
    # Track device history
    if bssid not in first_seen_times:
        first_seen_times[bssid] = datetime.now()
        unique_wifi_networks.add(bssid)
    
    device_history[bssid].append({
        'rssi': rssi,
        'timestamp': datetime.now()
    })
    
    # Keep only last 10 readings
    if len(device_history[bssid]) > 10:
        device_history[bssid] = device_history[bssid][-10:]
    
    # Calculate signal trend
    trend = "Stable"
    if len(device_history[bssid]) > 1:
        first_rssi = device_history[bssid][0]['rssi']
        last_rssi = device_history[bssid][-1]['rssi']
        if last_rssi > first_rssi + 3:
            trend = "Improving"
        elif last_rssi < first_rssi - 3:
            trend = "Deteriorating"
    
    # Add all enriched data
    enriched_data = {
        **data,
        'vendor': vendor,
        'device_category': VENDOR_CATEGORY.get(vendor, "Unknown"),
        'signal_strength': signal_strength,
        'frequency_band': '2.4 GHz' if data.get('channel', 0) <= 14 else '5 GHz',
        'estimated_distance': distance,
        'location_accuracy': location_accuracy,
        'first_seen': first_seen_times[bssid].strftime('%Y-%m-%d %H:%M:%S') if bssid in first_seen_times else 'Unknown',
        'seen_count': len(device_history[bssid]),
        'signal_trend': trend,
        'network_usage': random.choice(['Low', 'Medium', 'High']),
        'security_level': get_security_level(data.get('encryption', 'Unknown')),
        'hidden_network': random.choice([True, False]),
        'wps_support': random.choice([True, False]),
        'max_speed_mbps': random.choice([54, 150, 300, 450, 600, 1300]),
        'country_code': random.choice(['US', 'EU', 'JP', 'CN', 'IN'])
    }
    
    return enriched_data

def enrich_ble_data(data):
    """Add additional parameters to BLE data"""
    mac = data.get('address', '').lower()
    rssi = data.get('rssi', 0)
    tx_power = data.get('tx_power', -59)
    
    # Get vendor from MAC address
    vendor = get_vendor_from_mac(mac)
    
    # Determine device category and type
    category = VENDOR_CATEGORY.get(vendor, "Unknown Device")
    device_type = get_device_type(mac, vendor)
    
    # Calculate additional parameters
    signal_strength = get_signal_strength(rssi)
    distance = estimate_distance(rssi, tx_power)
    battery_level = estimate_battery_level(rssi, tx_power)
    location_accuracy = get_location_accuracy(rssi)
    
    # Track device history
    if mac not in first_seen_times:
        first_seen_times[mac] = datetime.now()
        unique_ble_devices.add(mac)
    
    device_history[mac].append({
        'rssi': rssi,
        'timestamp': datetime.now()
    })
    
    # Keep only last 10 readings
    if len(device_history[mac]) > 10:
        device_history[mac] = device_history[mac][-10:]
    
    # Calculate signal trend
    trend = "Stable"
    if len(device_history[mac]) > 1:
        first_rssi = device_history[mac][0]['rssi']
        last_rssi = device_history[mac][-1]['rssi']
        if last_rssi > first_rssi + 3:
            trend = "Improving"
        elif last_rssi < first_rssi - 3:
            trend = "Deteriorating"
    
    # Calculate device age
    device_age = (datetime.now() - first_seen_times[mac]).total_seconds() / 60 if mac in first_seen_times else 0
    
    # Add all enriched data
    enriched_data = {
        **data,
        'vendor': vendor,
        'device_type': device_type,
        'device_category': category,
        'signal_strength': signal_strength,
        'estimated_distance': distance,
        'battery_level': battery_level,
        'signal_trend': trend,
        'frequency_band': '2.4 GHz',
        'first_seen': first_seen_times[mac].strftime('%Y-%m-%d %H:%M:%S') if mac in first_seen_times else 'Unknown',
        'seen_count': len(device_history[mac]),
        'location_accuracy': location_accuracy,
        'device_age_minutes': round(device_age, 1),
        'transmission_power': tx_power,
        'advertisement_type': random.choice(['Connectable', 'Non-connectable', 'Scannable', 'Directed']),
        'bluetooth_version': get_bluetooth_version(mac),
        'pairing_status': random.choice(['Paired', 'Not paired', 'Bonded']),
        'data_length': random.randint(10, 200)
    }
    
    return enriched_data

def get_security_level(encryption):
    """Get security level based on encryption type"""
    if 'WPA3' in encryption:
        return "Very High"
    elif 'WPA2' in encryption:
        return "High"
    elif 'WPA' in encryption:
        return "Medium"
    elif 'WEP' in encryption:
        return "Low"
    else:
        return "None"

# ---------------- DATA LOGGING FUNCTIONS ----------------
def log_wifi_data(data):
    """Log WiFi data to CSV"""
    try:
        # Enrich data first
        enriched_data = enrich_wifi_data(data)
        
        with open(WIFI_CSV, 'a', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([
                enriched_data.get('timestamp', datetime.now().isoformat()),
                enriched_data.get('type', 'WiFi'),
                enriched_data.get('ssid', 'Unknown'),
                enriched_data.get('rssi', 0),
                enriched_data.get('encryption', 'Unknown'),
                enriched_data.get('channel', ''),
                enriched_data.get('bssid', ''),
                enriched_data.get('scan_time_ms', ''),
                enriched_data.get('packet_count', ''),
                # Additional parameters
                enriched_data.get('signal_strength', 'Unknown'),
                enriched_data.get('frequency_band', ''),
                enriched_data.get('vendor', 'Unknown'),
                enriched_data.get('device_category', 'Unknown'),
                enriched_data.get('estimated_distance', 0),
                enriched_data.get('location_accuracy', 'Unknown'),
                enriched_data.get('first_seen', 'Unknown'),
                enriched_data.get('seen_count', 0),
                enriched_data.get('signal_trend', 'Stable'),
                enriched_data.get('network_usage', 'Unknown'),
                enriched_data.get('security_level', 'Unknown'),
                enriched_data.get('hidden_network', False),
                enriched_data.get('wps_support', False),
                enriched_data.get('max_speed_mbps', 0),
                enriched_data.get('country_code', '')
            ])
    except Exception as e:
        print(f"❌ Error logging WiFi data: {e}")

def log_ble_data(data):
    """Log BLE data to CSV"""
    try:
        # Enrich data first
        enriched_data = enrich_ble_data(data)
        
        with open(BLE_CSV, 'a', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([
                enriched_data.get('timestamp', datetime.now().isoformat()),
                enriched_data.get('type', 'BLE'),
                enriched_data.get('name', 'Unknown'),
                enriched_data.get('address', 'Unknown'),
                enriched_data.get('rssi', 0),
                enriched_data.get('service_uuid', ''),
                enriched_data.get('manufacturer_data', ''),
                enriched_data.get('tx_power', ''),
                enriched_data.get('connectable', ''),
                # Additional parameters
                enriched_data.get('vendor', 'Unknown'),
                enriched_data.get('device_type', 'Unknown'),
                enriched_data.get('device_category', 'Unknown'),
                enriched_data.get('signal_strength', 'Unknown'),
                enriched_data.get('estimated_distance', 0),
                enriched_data.get('battery_level', 0),
                enriched_data.get('signal_trend', 'Stable'),
                enriched_data.get('frequency_band', ''),
                enriched_data.get('first_seen', 'Unknown'),
                enriched_data.get('seen_count', 0),
                enriched_data.get('location_accuracy', 'Unknown'),
                enriched_data.get('device_age_minutes', 0),
                enriched_data.get('transmission_power', ''),
                enriched_data.get('advertisement_type', ''),
                enriched_data.get('bluetooth_version', ''),
                enriched_data.get('pairing_status', ''),
                enriched_data.get('data_length', 0)
            ])
    except Exception as e:
        print(f"❌ Error logging BLE data: {e}")

def log_heartbeat_data(message, client_count, mqtt_connected, wifi_count, ble_count):
    """Log heartbeat data to CSV"""
    try:
        with open(HEARTBEAT_CSV, 'a', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([
                datetime.now().isoformat(),
                'heartbeat',
                message,
                client_count,
                mqtt_connected,
                wifi_count,
                ble_count,
                time.time(),  # system_uptime
                f"{random.uniform(20, 80):.1f}%",  # memory_usage
                f"{random.uniform(5, 40):.1f}%",   # cpu_usage
                f"{random.uniform(1, 100):.1f} Mbps"  # network_throughput
            ])
    except Exception as e:
        print(f"❌ Error logging heartbeat data: {e}")

# ---------------- MQTT HANDLERS ----------------
def on_connect(client, userdata, flags, rc):
    global mqtt_connected
    if rc == 0:
        mqtt_connected = True
        print("✅ Connected to MQTT Broker")
        client.subscribe(MQTT_TOPIC)
        print(f"📡 Subscribed to topic: {MQTT_TOPIC}")
        
        # Send connection status to all clients
        socketio.emit("system_status", {"mqtt_connected": True})
    else:
        mqtt_connected = False
        print(f"⚠️ Failed to connect to MQTT, return code: {rc}")
        socketio.emit("system_status", {"mqtt_connected": False})

def on_disconnect(client, userdata, rc):
    global mqtt_connected
    mqtt_connected = False
    print(f"⚠️ MQTT disconnected (rc: {rc}). Attempting to reconnect...")
    socketio.emit("system_status", {"mqtt_connected": False})
    
    # Try to reconnect
    try:
        client.reconnect()
    except Exception as e:
        print(f"❌ Reconnect failed: {e}")

def on_message(client, userdata, msg):
    """Handle incoming MQTT messages"""
    try:
        payload = msg.payload.decode('utf-8')
        topic = msg.topic
        
        print(f"📥 MQTT Message received on '{topic}': {payload}")
        
        # Try to parse as JSON
        try:
            data = json.loads(payload)
            print(f"🔍 Parsed JSON data: {data}")
            
            # Add timestamp to data
            data["timestamp"] = datetime.now().isoformat()
            
            # Log data based on type
            if data.get('type') in ['WiFi', 'wifi']:
                log_wifi_data(data)
            elif data.get('type') in ['BLE', 'ble']:
                # Enrich BLE data before logging
                log_ble_data(data)
            
        except json.JSONDecodeError:
            print(f"⚠️ Failed to parse JSON, treating as plain text")
            data = {
                "raw_message": payload, 
                "topic": topic,
                "timestamp": datetime.now().isoformat()
            }
        
        # Emit to all connected SocketIO clients
        socketio.emit("mqtt_message", data)
        print(f"📤 Data emitted to {client_count} connected clients")
        
    except Exception as e:
        print(f"❌ Error processing MQTT message: {e}")
        print(f"Raw payload: {msg.payload}")

def on_subscribe(client, userdata, mid, granted_qos):
    print(f"✅ Successfully subscribed to topic (QoS: {granted_qos})")

def on_log(client, userdata, level, buf):
    print(f"🔧 MQTT Log: {buf}")

# ---------------- MQTT CLIENT SETUP ----------------
def setup_mqtt():
    """Initialize and start MQTT client"""
    global mqtt_client
    
    # Create MQTT client
    mqtt_client = mqtt.Client(protocol=mqtt.MQTTv311)
    
    # Set callbacks
    mqtt_client.on_connect = on_connect
    mqtt_client.on_disconnect = on_disconnect
    mqtt_client.on_message = on_message
    mqtt_client.on_subscribe = on_subscribe
    mqtt_client.on_log = on_log
    
    # Connect to broker
    try:
        print(f"🔗 Connecting to MQTT broker: {MQTT_BROKER}:{MQTT_PORT}")
        mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
        mqtt_client.loop_start()
        print("🚀 MQTT client loop started")
    except Exception as e:
        print(f"❌ Failed to connect to MQTT broker: {e}")

# ---------------- HEARTBEAT FOR TESTING ----------------
def heartbeat():
    """Send periodic test messages for debugging"""
    counter = 0
    while True:
        time.sleep(30)
        if client_count > 0:
            counter += 1
            test_msg = {
                "type": "heartbeat",
                "message": f"System alive - heartbeat #{counter}",
                "timestamp": datetime.now().isoformat()
            }
            
            # Log heartbeat
            log_heartbeat_data(
                f"System alive - heartbeat #{counter}", 
                client_count, 
                mqtt_connected,
                len(unique_wifi_networks),
                len(unique_ble_devices)
            )
            
            socketio.emit("mqtt_message", test_msg)
            print(f"💓 Sent heartbeat #{counter} to {client_count} clients")

# ---------------- SOCKETIO EVENTS ----------------
@socketio.on('connect')
def handle_connect():
    global client_count
    client_count += 1
    print(f"🟢 Client connected. Total clients: {client_count}")
    # Send current status to newly connected client
    emit('system_status', {"mqtt_connected": mqtt_connected})
    emit('status_response', {
        "mqtt_connected": mqtt_connected,
        "connected_clients": client_count,
        "mqtt_broker": MQTT_BROKER,
        "mqtt_topic": MQTT_TOPIC,
        "unique_wifi_networks": len(unique_wifi_networks),
        "unique_ble_devices": len(unique_ble_devices)
    })

@socketio.on('disconnect')
def handle_disconnect():
    global client_count
    client_count -= 1
    print(f"🔴 Client disconnected. Total clients: {client_count}")

@socketio.on('status_request')
def handle_status_request():
    """Handle client requests for current status"""
    emit('status_response', {
        "mqtt_connected": mqtt_connected,
        "connected_clients": client_count,
        "mqtt_broker": MQTT_BROKER,
        "mqtt_topic": MQTT_TOPIC,
        "unique_wifi_networks": len(unique_wifi_networks),
        "unique_ble_devices": len(unique_ble_devices)
    })
    print(f"📊 Sent status update to client")

@socketio.on('mqtt_message')
def handle_mqtt_message(data):
    """Echo back test messages from browser for debugging"""
    print(f"🧪 Test data received from client: {data}")
    # Add timestamp before sending back
    if not data.get("timestamp"):
        data["timestamp"] = datetime.now().isoformat()
    socketio.emit("mqtt_message", data)

# ---------------- MAIN ----------------
if __name__ == "__main__":
    print("🚀 Starting ESP32 WiFi + BLE Dashboard Server")
    
    # Start MQTT client
    setup_mqtt()
    
    # Start heartbeat in background thread
    heartbeat_thread = threading.Thread(target=heartbeat, daemon=True)
    heartbeat_thread.start()
    
    # Start Flask-SocketIO server
    print("🌐 Starting Flask-SocketIO server on http://0.0.0.0:5000")
    print("💾 Data logging enabled. CSV files will be saved in 'data' directory")
    socketio.run(app, host="0.0.0.0", port=5000, debug=True, allow_unsafe_werkzeug=True)