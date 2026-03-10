import configparser
import getpass
import os
import json
import jwt
import requests
import logging
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives import serialization
from datetime import datetime, timedelta
import authenticate

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[logging.FileHandler("run_service.log"), logging.StreamHandler()]
)

def get_headers(token):
    """
    Returns headers with the token.
    """
    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Is-Internal": "True",
    }
# Function to read service configuration
def read_service_config():
    config_file = os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "../config/service.config"
    )
    if not os.path.exists(config_file):
        logging.error(
            f"Configuration file not found at {config_file}. Please ensure the file exists and is accessible.\n"
        )
        raise FileNotFoundError(f"Configuration file not found at {config_file}.")

    config = configparser.ConfigParser()
    config.read(config_file)
    try:
        config_data = {
            key: config.get("ServiceConfig", key)
            for key in ["workspace_name", "project_name", "version_number"]
        }
        logging.info(f"Configuration loaded successfully: {config_data}\n")
        return config_data
    except (configparser.NoSectionError, configparser.NoOptionError) as e:
        logging.error(f"Configuration error: Missing required section or option - {e}\n")
        raise ValueError(
            f"Configuration error: Missing required section or option - {e}"
        )
    
def read_endpoint():
    """Reads the endpoint URL from test_endpoint.txt."""
    endpoint_file_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../doc/test_endpoint.txt")
    try:
        with open(endpoint_file_path, "r") as file:
            endpoint_line = file.readline().strip()
            if endpoint_line.startswith("endpoint_url = "):
                return endpoint_line.split("= ", 1)[1].strip()
            else:
                raise ValueError("Invalid format in test_endpoint.txt")
    except FileNotFoundError:
        logging.error(f"Endpoint file not found at {endpoint_file_path}.\n")
        raise
    except Exception as e:
        logging.error(f"Error reading endpoint file: {e}\n")
        raise

def read_payload():
    """Reads and formats the payload from test_payload.json."""
    payload_file_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../doc/test_payload.json")
    try:
        with open(payload_file_path, "r") as file:
            raw_payload = json.load(file)
            formatted_payload = {"parameters": raw_payload}
        return formatted_payload
    except FileNotFoundError:
        logging.error(f"Payload file not found at {payload_file_path}.\n")
        raise
    except json.JSONDecodeError as e:
        logging.error(f"Error decoding JSON payload: {e}\n")
        raise
    except Exception as e:
        logging.error(f"Error reading payload file: {e}\n")
        raise

def run_ai_service(endpoint_url, payload,token):
    """Runs the AI service by calling the endpoint with the payload."""
    try:
        headers = get_headers(token)
        logging.info("Calling the AI service...\n")

        response = requests.post(endpoint_url, json=payload, headers=headers, timeout=1200, verify=True)
        logging.info("AI service call successful.\n")
        return response.json()
    except requests.exceptions.RequestException as e:
        logging.error(f"Error calling AI service: {e}\n")
        raise

def store_response(response):
    """Appends the AI service response to aiservice_run_info.txt."""
    response_file_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../doc/aiservice_run_info.txt")
    try:
        with open(response_file_path, "a") as file:
            file.write(json.dumps(response, indent=4))
            file.write("\n\n")  # Add spacing between responses
        logging.info(f"Response appended to {response_file_path}\n")
    except Exception as e:
        logging.error(f"Error saving response: {e}")
        raise

if __name__ == "__main__":
     while True:
        user_email =None
        token =authenticate.get_keycloak_token(user_email)
        authenticate.authenticate_project(token)
        user_input = input("Please make sure the AI service is deployed and the endpoint_url is in test_endpoint.txt and the payload is in test_payload.json. Do you want to proceed? (Y/N): ").strip().upper()
        if user_input == "Y":
            try:
                endpoint_url = read_endpoint()
                payload = read_payload()
                response = run_ai_service(endpoint_url, payload,token)
                store_response(response)
            except Exception as e:
                logging.error(f"Script failed: {e}\n")
            break
        elif user_input == "N":
            logging.info("Please deploy the AI service and ensure the endpoint_url is in test_endpoint.txt and the payload is in test_payload.json.")
            break
        else:
            logging.info("Invalid input. Please enter 'Y' or 'N'.")
