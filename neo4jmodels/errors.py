class ConfigError(Exception):
    """Invalid YAML configuration, environment or model definition.

    Never retried: running again gives the same result.
    """


class EnvError(ConfigError):
    """Missing or invalid environment variables."""
