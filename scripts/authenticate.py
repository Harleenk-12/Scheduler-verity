import configparser
import json
import logging
import os
import sys
import time
import warnings
import webbrowser
from datetime import datetime, timedelta

import jwt
import keyring
import requests
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from urllib3.exceptions import InsecureRequestWarning

warnings.simplefilter("ignore", InsecureRequestWarning)

# Constants
SERVICE_NAME = "agileworkbench"
USERNAME_PART1 = "agileworkbenchtoken_part1"
USERNAME_PART2 = "agileworkbenchtoken_part2"
USERNAME_EXPIRY = "agileworkbenchtoken_expiry"

# Logging setup
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[logging.FileHandler("deployment.log"), logging.StreamHandler()],
)

def get_base_url():
    config = configparser.ConfigParser()
    config_file = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../config/env.config")
    if not os.path.exists(config_file):
        logging.error(f"Configuration file not found at {config_file}.")
        raise FileNotFoundError(f"Configuration file not found at {config_file}.")
    config.read(config_file)
    try:
        return config["DEFAULT"]["URL"].strip()
    except KeyError:
        logging.error("Missing 'URL' key in env.config")
        raise ValueError("Missing 'URL' key in env.config")

BASE_URL = get_base_url()

def get_service_config():
    config = configparser.ConfigParser()
    config_file = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../config/service.config")
    if not os.path.exists(config_file):
        logging.error(f"Service configuration file not found at {config_file}.")
        raise FileNotFoundError(f"Service configuration file not found at {config_file}.")
    config.read(config_file)
    try:
        return {
            "workspace_name": config["ServiceConfig"]["workspace_name"].strip(),
            "project_name": config["ServiceConfig"]["project_name"].strip(),
        }
    except KeyError as e:
        logging.error(f"Missing key in service.config: {e}")
        raise ValueError(f"Missing key in service.config: {e}")

def get_stored_token():
    part1 = keyring.get_password(SERVICE_NAME, USERNAME_PART1)
    part2 = keyring.get_password(SERVICE_NAME, USERNAME_PART2)
    expiry = keyring.get_password(SERVICE_NAME, USERNAME_EXPIRY)
    if part1 and part2 and expiry:
        return part1 + part2, int(expiry)
    return None, None

def is_token_valid(expiry_ts):
    return int(time.time()) < expiry_ts

def generate_custom_token(user_email):
    try:
        private_key_obj = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        private_key = private_key_obj.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        ).decode("utf-8")
        payload = {
            "sub": "",
            "realm_access": {"roles": []},
            "name": "AgileWork Bench",
            "email": user_email,
            "iat": int(datetime.now().timestamp()),
            "exp": int((datetime.now() + timedelta(hours=1)).timestamp()),
        }
        return jwt.encode(payload, private_key, algorithm="RS256")
    except Exception as e:
        logging.error(f"Error generating token: {e}")
        raise

def get_auth_headers(user_email):
    return {
        "Authorization": f"Bearer {generate_custom_token(user_email)}",
        "Is-Internal": "True",
        "Content-Type": "application/json",
    }

def get_keycloak_token(user_email=None):
    token, expiry = get_stored_token()
    if token and is_token_valid(expiry):
        return token

    if user_email is None:
        user_email = input("Enter your Email: ").strip()

    headers = get_auth_headers(user_email)
    device_url = f"{BASE_URL}/api/v1/centific/products/aidatafoundry/ai-ops/manage/ai-service/agileworkbench/get-device-code"
    response = requests.get(device_url, verify=False, headers=headers)
    if response.status_code != 200:
        return None

    device_data = response.json()
    webbrowser.open(device_data["verification_uri_complete"])
    payload = json.dumps({"device_code": device_data["device_code"]})

    token_url = f"{BASE_URL}/api/v1/centific/products/aidatafoundry/ai-ops/manage/ai-service/agileworkbench/get-token"
    while True:
        token_response = requests.post(token_url, data=payload, verify=True, headers=headers)
        result = token_response.json()
        if "access_token" in result:
            token = result["access_token"]
            expires_in = int(result["expires_in"])
            expiry_time = int(time.time()) + expires_in
            try:
                keyring.set_password(SERVICE_NAME, USERNAME_PART1, token[:len(token)//2])
                keyring.set_password(SERVICE_NAME, USERNAME_PART2, token[len(token)//2:])
                keyring.set_password(SERVICE_NAME, USERNAME_EXPIRY, str(expiry_time))
            except Exception as e:
                logging.error(f"Failed to store token securely. Reason: {e}")
            return token
        elif result.get("error") == "authorization_pending":
            time.sleep(5)
        else:
            return None

def authenticate_project(token):
    config = get_service_config()
    url = f"{BASE_URL}/api/v1/centific/products/aidatafoundry/ai-ops/manage/ai-service/agileworkbench/project-authenticate"
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Is-Internal": "True",
    }
    payload = {
        "project_name": config["project_name"],
        "workspace_name": config["workspace_name"],
    }
    response = requests.post(url, json=payload, headers=headers, verify=True)
    if response.status_code == 200:
        return response.json()
    else:
        sys.exit(1)
        return None
