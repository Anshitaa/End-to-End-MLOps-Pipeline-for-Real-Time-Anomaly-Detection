#!/usr/bin/env python3
"""
Dashboard Web Server

Serves the dashboard HTML file and handles CORS for API calls.
"""

import os
from flask import Flask, send_from_directory, jsonify
from flask_cors import CORS
import requests

app = Flask(__name__)
CORS(app)

# API server URL
API_BASE_URL = "http://localhost:5001/api"

@app.route('/')
def dashboard():
    """Serve the main dashboard page."""
    return send_from_directory('visualization/dashboard', 'index.html')

@app.route('/<path:filename>')
def static_files(filename):
    """Serve static files from the dashboard directory."""
    return send_from_directory('visualization/dashboard', filename)

@app.route('/api/<path:endpoint>')
def proxy_api(endpoint):
    """Proxy API calls to the actual API server."""
    try:
        response = requests.get(f"{API_BASE_URL}/{endpoint}")
        return jsonify(response.json())
    except Exception as e:
        return jsonify({"error": str(e)}), 500

if __name__ == '__main__':
    print("🌐 Starting Dashboard Server...")
    print("📱 Dashboard: http://localhost:5002")
    print("🔗 API Server: http://localhost:5001")
    app.run(host='0.0.0.0', port=5002, debug=True)
