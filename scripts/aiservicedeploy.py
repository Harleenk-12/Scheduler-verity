import getpass
import os
import jwt
import requests
import configparser
import logging
import sys
import time
import threading
from requests_toolbelt.adapters.socket_options import TCPKeepAliveAdapter
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives import serialization
from datetime import datetime, timedelta
import authenticate

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[logging.FileHandler("deployment.log"), logging.StreamHandler()],
)


def get_auth_headers(token):
    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Is-Internal": "True"
    }

def load_service_config():
    config_file = os.path.join(os.path.dirname(__file__), "../config/service.config")
    if not os.path.exists(config_file):
        raise FileNotFoundError(f"Service config file not found at {config_file}.")
    config = configparser.ConfigParser()
    config.read(config_file)
    return {
        key: config.get("ServiceConfig", key)
        for key in ["workspace_name", "project_name", "version_number"]
    }

def get_service_name():
    try:
        service_name = os.path.basename(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        logging.info(f"Detected AI Service: {service_name}\n")
        confirmation = input("Do you want to deploy this AI service? (Y/N): ").strip().upper()
        if confirmation != "Y":
            logging.info("Deployment canceled by user.\n")
            sys.exit()
        return service_name
    except Exception as e:
        logging.error(f"Error determining service name: {e}\n")
        raise

def deploy_service(api_url,token):
    try:
        config = configparser.ConfigParser()
        config.read(os.path.join(os.path.dirname(__file__), "../config/env.config"))
        base_url = config.get("DEFAULT", "URL")
        service_name = get_service_name()
        service_config = load_service_config()

        form_data = {
            "workspace_name": service_config["workspace_name"],
            "project_name": service_config["project_name"],
            "version_number": int(service_config["version_number"]),
            "service_name": service_name,
            "folder_name": f"{service_name}.zip"
        }

        logging.info(
            "Deployment process initiated. Please note, it may take several minutes to complete.\n"
        )

        headers = get_auth_headers(token)
        session = requests.Session()
        session.mount("https://", TCPKeepAliveAdapter(idle=120, count=20, interval=30))

        deploy_url = f"{base_url}{api_url}"

        # Start deployment and waiting animation
        animation_thread = threading.Thread(target=show_waiting_animation)
        animation_thread.daemon = True
        animation_thread.start()

        response = session.post(deploy_url, json=form_data, headers=headers, timeout=1200, verify=False)
        animation_thread.join(0)  # Stop animation once the response is received

        if response.status_code == 200:
            api_response = response.json()
            deployment_status = api_response.get("message", {}).get("deployment_status")

            if deployment_status == "deployed":
                endpoint_url = api_response.get("message", {}).get("endpoint_url")
                logging.info(
                    "Deployment successful! You can now use the test endpoint to validate the AI service.\n"
                )                
                logging.info(f"Endpoint URL: {endpoint_url}\n")

                endpoint_file = os.path.join(os.path.dirname(__file__), "../doc/test_endpoint.txt")
                with open(endpoint_file, "w") as f:
                    f.write(f"endpoint_url = {endpoint_url}\n")
                    logging.info(f"Endpoint URL saved to {endpoint_file}\n")

            elif deployment_status == "failed":
                logging.error("Deployment failed. Displaying deployment logs:\n")
                logs = api_response.get("message", {}).get("logs", [])
                display_deployment_logs(logs)
            else:
                logging.error("Deployment failed. Check API response for details.\n")
        else:
            logging.error(f"Deployment failed. Status code: {response.status_code}, Response: {response.text}")
    except requests.exceptions.Timeout:
        logging.error("Deployment request timed out. Check your network or adjust the timeout setting.\n")
    except Exception as e:
        logging.error(f"Error during deployment: {e}")

def display_deployment_logs(logs):
    if not logs or not isinstance(logs, list) or not logs[0]:
        logging.error("No logs available or logs format is incorrect.\n")
        return

    logging.info("\n--- Deployment Logs ---")
    for log_entry in logs[0]:  # The logs are nested inside a list
        level = log_entry.get("level", "UNKNOWN").strip()
        message = log_entry.get("message", "No message provided").strip()
        timestamp = log_entry.get("timestamp", "No timestamp provided").strip()
    logging.info("--- End of Logs ---\n")

def show_waiting_animation():
    animation = [".", "..", "...", "....", "....."]
    while True:
        for dots in animation:
            sys.stdout.write(f"\rDeployment in progress{dots}")
            sys.stdout.flush()
            time.sleep(1)

if __name__ == "__main__":
    user_email = None
    token =authenticate.get_keycloak_token(user_email)
    authenticate.authenticate_project(token)
    api_url = "/api/v1/centific/products/aidatafoundry/ai-ops/manage/ai-service/agileworkbench/deploy"
    deploy_service(api_url,token )