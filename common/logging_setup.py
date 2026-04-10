"""Shared logging configuration for all CyberThreat Lambda System packages."""
import logging
import os


def configure(level: str = "INFO") -> None:
    """Configure root logger with a consistent format.

    Args:
        level: Logging level string, e.g. "INFO", "DEBUG". Reads LOG_LEVEL
               env var first; falls back to the level argument.
    """
    effective_level = os.environ.get("LOG_LEVEL", level).upper()
    logging.basicConfig(
        level=getattr(logging, effective_level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
