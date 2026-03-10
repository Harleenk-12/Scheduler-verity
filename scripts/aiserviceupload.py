import os
import tempfile
import zipfile
import jwt
import requests
import configparser
import logging
import sys
import getpass
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives import serialization
from datetime import datetime, timedelta
import authenticate

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s ",
    handlers=[logging.FileHandler("deployment.log"), logging.StreamHandler()]
)

def get_auth_headers(token):
    return {
        "Authorization": f"Bearer {token}",
        "Is-Internal": "True"
    }

def load_service_config():
    try:
        config_file = os.path.join(os.path.dirname(__file__), "../config/service.config")
        if not os.path.exists(config_file):
            raise FileNotFoundError(f"Service config file not found at {config_file}.")

        config = configparser.ConfigParser()
        config.read(config_file)
        return {
            key: config.get("ServiceConfig", key) for key in ["workspace_name", "project_name", "version_number"]
        }
    except Exception as e:
        logging.error(f"Failed to load service config: {e}\n")
        raise

def get_service_name():
    try:
        service_name = os.path.basename(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        logging.info(f"AI Service Name: {service_name}\n")
        confirmation = input(f"Is your main code file named as {service_name}.py? (Y/N): ").strip().upper()

        if confirmation != "Y":
            logging.info("Exiting the script as per user input.")
            sys.exit()

        config_confirmation = input("Did you configure the service.config file correctly? (Y/N): ").strip().upper()
        if config_confirmation != "Y":
            logging.info("Exiting the script as per user input.\n")
            sys.exit()

        return service_name
    except Exception as e:
        logging.error(f"Error determining service name: {e}\n")
        raise

def zip_service_directory(service_name):

    """Creates a ZIP file of the base directory, including all subdirectories and files."""
    try:
        base_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
        # Create a temporary ZIP file with service name
        temp_dir = tempfile.gettempdir()
        zip_file_path = os.path.join(temp_dir, f"{service_name}.zip")
        with zipfile.ZipFile(zip_file_path, "w", zipfile.ZIP_DEFLATED) as zipf:
            for root, dirs, files in os.walk(base_dir):
                # Ensure empty directories are also added
                if not files and not dirs:
                    zipf.writestr(os.path.relpath(root, base_dir) + "/", "")
                for file in files:
                    file_path = os.path.join(root, file)
                    arcname = os.path.relpath(file_path, base_dir)  # Preserve folder structure
                    zipf.write(file_path, arcname)
    
        return zip_file_path
    except Exception as e:
        logging.error(f"Error zipping service directory: {e}")
        raise
    
def upload_service(api_url, token,):
    try:
        config = configparser.ConfigParser()
        config.read(os.path.join(os.path.dirname(__file__), "../config/env.config"))
        base_url = config.get("DEFAULT", "URL")

        service_name = get_service_name()
        service_config = load_service_config()
        zip_file_path = zip_service_directory(service_name)

        with open(zip_file_path, "rb") as zip_file:
            files = {"file": (os.path.basename(zip_file_path), zip_file, "application/zip")}
            form_data = {"workspace_name": service_config["workspace_name"], "project_name": service_config["project_name"]}
            
            response = requests.post(
                f"{base_url}{api_url}",
                data=form_data,
                files=files,
                headers=get_auth_headers(token),
                verify=True
            )

            if response.status_code == 200:
                logging.info("Upload successful: ZIP file uploaded to Public Artifactory.For deploying the aiservice please run the aiservice deploy script \n")
            else:
                logging.error(f"Upload failed. Status Code: {response.status_code}, Response: {response.text}\n")
            
        os.remove(zip_file_path)

    except Exception as e:
        logging.error(f"Upload service error: {e}\n")

if __name__ == "__main__":
    user_email = None
    token =authenticate.get_keycloak_token(user_email)
    authenticate.authenticate_project(token)
    upload_service("/api/v1/centific/products/aidatafoundry/ai-ops/manage/ai-service/agileworkbench/upload", token)