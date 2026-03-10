import os
from datetime import datetime, timezone

from elasticsearch import Elasticsearch
from elasticsearch.helpers import bulk

from src.environment import Config

# Get Elasticsearch connection details from the config file
kibana_host = Config.ELKS_HOST
kibana_username = Config.ELKS_USERNAME
kibana_password = Config.ELKS_PASSWORD
index_name = Config.ELK_INDEX_NAME


class LogHandler:
    """
    Handles uploading logs to Elasticsearch.
    ELK logging is optional — service still runs if ELK is not configured.
    """

    def __init__(self):
        self.es = None
        self._log = print  # console fallback

        if kibana_host:
            try:
                self.es = Elasticsearch(
                    hosts=[kibana_host],
                    basic_auth=(kibana_username, kibana_password),
                    request_timeout=100,
                )
                self._log(f"ELK logging enabled → {kibana_host}")
            except Exception as e:
                self._log(f"Failed to initialize Elasticsearch: {e}")
                self.es = None
        else:
            self._log("ELK not configured → using console logging only")

    def generate_log_filename(self, input_payload):
        """
        Function Name: generate_log_filename
        Purpose      : Generates a log filename based on the provided input payload.
        Parameters   :
            - input_payload: dict [Payload containing various identifiers like workspace, project, etc.]
        Returns      :
            - string [Generated log filename with timestamp]
        Example      :
            log_filename = self.generate_log_filename(input_payload)
        """
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        aiservicename = input_payload.get("aiservicename", "Vision_AI_Batch_Annotation")
        
        log_filename_req = [
            input_payload.get("workspaceid"),
            input_payload.get("projectid"),
            input_payload.get("environmentid"),
            input_payload.get("pipelineid"),
            input_payload.get("executionid"),
            aiservicename,
            input_payload.get("app_id"),  # Include app_id for scheduler tracking
            timestamp,
        ]
        filename_req = [str(item) for item in log_filename_req if item]
        return f"{'_'.join(filename_req)}.json"

    def prepare_log(self, input_payload, response):
        """
        Function Name: prepare_log
        Purpose      : Prepares the log data to be uploaded to Elasticsearch.
                      Includes Vision AI Batch-specific metrics like frames processed,
                      exchanges discovered, and scheduler status.
        Parameters   :
            - input_payload: dict [Payload containing request data like workspace, project, etc.]
            - response: dict [Response to be included in the log entry, including service_output and output_kpis]
        Returns      :
            - dict [Log entry formatted for Elasticsearch indexing]
        Example      :
            log_entry = self.prepare_log(input_payload, response)
        """

        # Generate unique index name based on filename
        file_name = self.generate_log_filename(input_payload)

        # Extract Vision AI Batch-specific metrics for better searchability
        output_kpis = response.get("output_kpis", {})
        service_output = response.get("service_output", {})

        # Prepare log entry with input data and response
        log_entry = {
            "_index": index_name,
            "_source": {
                **input_payload,
                "Name": "VisionAIBatchAnnotation",
                "service_type": "Vision_AI_Batch",
                "response": response,
                "log_file_name": file_name,
                "host": os.getenv("HOSTNAME", "unknown"),
                "log_category": "scheduler_command",
                "ingested_at": datetime.now(timezone.utc).isoformat(),
                # Add key metrics for easier Kibana queries
                "metrics": {
                    "frames_annotated": output_kpis.get("frames_annotated", 0),
                    "frames_uploaded": output_kpis.get("frames_uploaded", 0),
                    "exchanges_subscribed": output_kpis.get("exchanges_subscribed", 0),
                    "execution_time": output_kpis.get("execution_time", 0),
                    "windows_executed": output_kpis.get("windows_executed", 0),
                },
                "scheduler": {
                    "status": service_output.get("scheduler_status", "unknown"),
                    "schedule_mode": service_output.get("schedule_mode", "unknown"),
                    "next_runs": service_output.get("next_scheduled_runs", []),
                },
                "execution_status": response.get("execution_status", "unknown"),
                "status_code": response.get("status_code", 0),
            },
        }
        return log_entry

    def upload_log(self, input_payload, response):
        """
        Function Name: upload_log
        Purpose      : Uploads the prepared log entry to Elasticsearch.
                      This is called after each start/stop/status command completes.
        Parameters   :
            - input_payload: dict [Payload containing request data like workspace, project, etc.]
            - response: dict [Response to be included in the log entry]
        Returns      :
            - bool [True if log uploaded successfully, False otherwise]
        Example      :
            success = self.upload_log(input_payload, response)
        """
        try:
            # Prepare log entry for Elasticsearch
            log_entry = self.prepare_log(input_payload, response)

            bulk(self.es, [log_entry])
            print("Log successfully uploaded to Elasticsearch!")
            return True
        except Exception as e:
            print(f"Failed to upload log to Elasticsearch: {e}")
            return False

    def upload_window_metrics(self, input_payload, window_metrics):
        """
        Function Name: upload_window_metrics
        Purpose      : Uploads per-window execution metrics to Elasticsearch.
                      Called after each scheduled batch window completes.
                      Useful for tracking performance over time and debugging issues.
        Parameters   :
            - input_payload: dict [Original request payload with app_id, trace_id, etc.]
            - window_metrics: dict [Metrics from a single batch window execution]
                Example:
                {
                    "window_number": 5,
                    "start_time": "2026-02-12 21:00:00",
                    "end_time": "2026-02-12 21:10:00",
                    "elapsed_seconds": 600,
                    "frames_annotated": 1523,
                    "frames_uploaded": 1523,
                    "exchanges_discovered": 30,
                    "log_category": "scheduler_window",
                    "consumers_started": 30
                }
        Returns      :
            - bool [True if log uploaded successfully, False otherwise]
        Example      :
            self.upload_window_metrics(input_payload, window_metrics)
        """
        try:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            
            log_entry = {
                "_index": index_name,
                "_source": {
                    "app_id": input_payload.get("app_id"),
                    "trace_id": input_payload.get("trace_id"),
                    "Name": "VisionAIBatchAnnotation",
                    "service_type": "Vision_AI_Batch_Window",
                    "log_type": "window_metrics",
                    "window_metrics": window_metrics,
                    "log_category": "scheduler_window",
                    "ingested_at": datetime.now(timezone.utc).isoformat(),
                    "log_file_name": f"batch_window_{timestamp}.json",
                },
            }
            
            if not self.es:
                self._log("Skipping ELK upload (ELK not configured)")
                return False

            bulk(self.es, [log_entry])
            print(f"Window metrics uploaded to Elasticsearch: window #{window_metrics.get('window_number')}")
            return True
        except Exception as e:
            print(f"Failed to upload window metrics to Elasticsearch: {e}")
            return False