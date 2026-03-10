# Add this import at the top
import os

import json
import traceback
from datetime import datetime
from typing import Optional

# Import the configuration service
from src.config_service.fetch_config import ConfigurationService


class ConfigurationRunner:
    """Runner class for executing Vision AI Batch configuration retrieval"""

    def __init__(self, logger=None):
        self.service = ConfigurationService(logger)

    def run_single_config(self, app_id: str) -> Optional[dict]:
        """
        Run configuration retrieval for a single app_id.
        
        For Vision AI Batch, this fetches global scheduler settings
        (schedule mode, alert type mappings, RabbitMQ settings, etc.)

        Args:
            app_id: The application/configuration key to fetch

        Returns:
            Configuration dictionary or None if error
        """
        print(f"\n{'='*60}")
        print(f"Fetching Vision AI Batch configuration for: {app_id}")
        print(f"{'='*60}\n")

        try:
            config = self.service.get_configuration(app_id)
            
            # Validate Vision AI Batch config structure
            if config and config.get("devices"):
                batch_config = config["devices"][0]["device_parameters"]["App_config"]

                hours = batch_config.get("allowed_hours")

                if isinstance(hours, str):
                    batch_config["allowed_hours"] = [
                        int(h.strip()) for h in hours.split(",") if h.strip()
                    ]
                
                print(f"✓ Configuration loaded successfully")
                print(f"  - Schedule Mode: {batch_config.get('schedule_mode')}")
                print(f"  - Allowed Hours: {batch_config.get('allowed_hours')}")
                print(f"  - Interval: {batch_config.get('interval_minutes')} minutes")
                print(f"  - Max Runtime: {batch_config.get('max_runtime_seconds')}s")
                print(f"  - RabbitMQ Host: {batch_config.get('rabbitmq_host')}")
                print(f"  - MinIO Bucket: {batch_config.get('minio_bucket')}")
                
                # Show alert type mappings count
                alert_map = batch_config.get('alert_type_map', '')
                service_count = len([s for s in alert_map.split(',') if s.strip()])
                print(f"  - Alert Type Mappings: {service_count} services configured")

            return config

        except ValueError as e:
            print(f"✗ ValueError: {str(e)}")
            return None
        except Exception as e:
            print(f"✗ Unexpected error: {str(e)}")
            traceback.print_exc()
            return None

    def run_multiple_configs(self, app_ids: list) -> dict:
        """
        Run configuration retrieval for multiple app_ids.
        
        Useful if you have multiple Vision AI Batch instances
        (e.g., dev, staging, prod).

        Args:
            app_ids: List of application/configuration keys

        Returns:
            Dictionary mapping app_id to configuration
        """
        results = {}

        print(f"\n{'='*60}")
        print(f"Fetching {len(app_ids)} configurations...")
        print(f"{'='*60}\n")

        for app_id in app_ids:
            config = self.run_single_config(app_id)
            results[app_id] = config

        # Summary
        success_count = sum(1 for c in results.values() if c is not None)
        print(f"\n{'='*60}")
        print(f"Summary: {success_count}/{len(app_ids)} configurations loaded")
        print(f"{'='*60}\n")

        return results

    def save_config_to_file(self, config: dict, filename: Optional[str] = None):
        """
        Save configuration to a JSON file.

        Args:
            config: Configuration dictionary
            filename: Output filename (optional)
        """
        if not config:
            print("✗ No configuration to save")
            return

        if filename is None:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"vision_batch_config_{config['app_id']}_{timestamp}.json"

        try:
            with open(filename, "w", encoding="utf-8") as f:
                json.dump(config, f, indent=2, ensure_ascii=False)

            print(f"\n✓ Configuration saved to: {filename}")
        except Exception as e:
            print(f"✗ Error saving file: {str(e)}")

    def print_json(self, config: dict):
        """
        Pretty print configuration as JSON.

        Args:
            config: Configuration dictionary
        """
        if config:
            print("\n" + "=" * 60)
            print("VISION AI BATCH - FULL CONFIGURATION JSON")
            print("=" * 60 + "\n")
            print(json.dumps(config, indent=2, ensure_ascii=False))
        else:
            print("✗ No configuration to display")

    def validate_config(self, config: dict) -> bool:
        """
        Validate Vision AI Batch configuration structure.
        
        Checks for required fields and warns about missing/invalid values.

        Args:
            config: Configuration dictionary

        Returns:
            True if valid, False otherwise
        """
        if not config:
            print("✗ Configuration is empty")
            return False

        print("\n" + "=" * 60)
        print("VALIDATING CONFIGURATION")
        print("=" * 60 + "\n")

        errors = []
        warnings = []

        # Check top-level structure
        if "app_id" not in config:
            errors.append("Missing 'app_id'")
        if "devices" not in config or not config["devices"]:
            errors.append("Missing 'devices' array")
            return False

        # Check batch config
        try:
            batch_config = config["devices"][0]["device_parameters"]["App_config"]
        except (KeyError, IndexError):
            errors.append("Invalid config structure - missing App_config")
            return False

        # Required fields
        required = {
            "schedule_mode": ["cron", "interval"],
            "rabbitmq_host": None,
            "rabbitmq_user": None,
            "rabbitmq_password": None,
        }

        for field, valid_values in required.items():
            if field not in batch_config:
                errors.append(f"Missing required field: '{field}'")
            elif valid_values and batch_config[field] not in valid_values:
                warnings.append(
                    f"'{field}' has value '{batch_config[field]}' "
                    f"(expected one of: {valid_values})"
                )

        # Schedule-specific validation
        schedule_mode = batch_config.get("schedule_mode")
        if schedule_mode == "cron" and not batch_config.get("allowed_hours"):
            warnings.append("Cron mode requires 'allowed_hours'")
        if schedule_mode == "interval" and not batch_config.get("interval_minutes"):
            warnings.append("Interval mode requires 'interval_minutes'")

        # Alert type mapping validation
        alert_map = batch_config.get("alert_type_map", "")
        if not alert_map:
            warnings.append("No alert type mappings configured - all exchanges will be 'unknown_service'")

        # Print results
        if errors:
            print("✗ ERRORS:")
            for err in errors:
                print(f"  - {err}")

        if warnings:
            print("\n⚠ WARNINGS:")
            for warn in warnings:
                print(f"  - {warn}")

        if not errors and not warnings:
            print("✓ Configuration is valid")

        print()
        return len(errors) == 0


def main():
    """Main execution function for testing"""
    runner = ConfigurationRunner()

    # Update this to your actual app_id
    app_id = "vision_batch_001"
    
    config = runner.run_single_config(app_id)

    if config:
        # Validate
        is_valid = runner.validate_config(config)
        
        # Print full JSON
        runner.print_json(config)

        # Save to file
        runner.save_config_to_file(config)
        
        if not is_valid:
            print("\n⚠ Configuration has issues - review warnings above")


def quick_fetch(app_id: str, logger, save_to_file: bool = False, print_output: bool = True):
    """
    Quick function to fetch Vision AI Batch configuration.
    
    This is the function called by app.py during service initialization.

    Args:
        app_id: Application ID to fetch
        logger: Logger instance
        save_to_file: Whether to save output to file
        print_output: Whether to print the output

    Returns:
        Configuration dictionary or None on error
        
    Example:
        from src.config_service.config_runner import quick_fetch
        config = quick_fetch("vision_batch_001", logger)
        batch_settings = config["devices"][0]["device_parameters"]["App_config"]
    """
    service = ConfigurationService(logger)

    try:
        config = service.get_configuration(app_id)
        
        if print_output and config:
            print("\n" + "=" * 60)
            print(f"Vision AI Batch Config for: {app_id}")
            print("=" * 60)
            print(json.dumps(config, indent=2))

        if save_to_file and config:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"vision_batch_config_{app_id}_{timestamp}.json"
            with open(filename, "w") as f:
                json.dump(config, f, indent=2)
            print(f"\n✓ Config saved to: {filename}")

        return config

    except Exception as e:
        if logger:
            logger.error(f"Failed to fetch config for {app_id}: {str(e)}")
        print(f"✗ Error fetching config: {str(e)}")
        traceback.print_exc()
        return None


if __name__ == "__main__":
    main()