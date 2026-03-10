class SchemaValidator:
    def validate_config(self, config):
        """Validate business config from config service."""
        if not config:
            return "Config is empty"
        if not config.get("devices"):
            return "No devices found in config"
        return None  # No error