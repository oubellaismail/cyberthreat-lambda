"""HBase connection pool and batch-write helpers using happybase."""
import logging
import happybase
from contextlib import contextmanager
from typing import Dict, List, Optional, Tuple
from common import config

logger = logging.getLogger(__name__)

_pool = None


def get_pool() -> happybase.ConnectionPool:
    """Return the singleton ConnectionPool, creating it on first call.

    Returns:
        happybase.ConnectionPool connected to HBASE_HOST:HBASE_THRIFT_PORT.
    """
    global _pool
    if _pool is None:
        _pool = happybase.ConnectionPool(
            size=config.BATCH_HBASE_POOL_SIZE,
            host=config.HBASE_HOST,
            port=config.HBASE_THRIFT_PORT,
        )
        logger.info(
            "HBase connection pool created: host=%s port=%s size=%s",
            config.HBASE_HOST,
            config.HBASE_THRIFT_PORT,
            config.BATCH_HBASE_POOL_SIZE,
        )
    return _pool


@contextmanager
def get_connection():
    """Context manager that borrows a connection from the pool.

    Yields:
        happybase.Connection instance.
    """
    pool = get_pool()
    with pool.connection() as conn:
        yield conn


def ensure_table(table_name: str, families: Optional[Dict] = None) -> None:
    """Create an HBase table if it does not already exist.

    Args:
        table_name: Name of the HBase table.
        families: Dict of column family name → options, e.g. {b"cf": {}}.
                  Defaults to {b"cf": {}} if None.
    """
    if families is None:
        families = {b"cf": {}}
    with get_connection() as conn:
        existing = [t.decode() if isinstance(t, bytes) else t
                    for t in conn.tables()]
        if table_name not in existing:
            conn.create_table(table_name, families)
            logger.info("Created HBase table: %s", table_name)
        else:
            logger.debug("HBase table already exists: %s", table_name)


def batch_write(table_name: str, rows: List[Tuple[str, Dict]]) -> int:
    """Write rows to HBase using a Batch for efficiency.

    Args:
        table_name: Name of the HBase table to write to.
        rows: List of (row_key_str, {b"cf:col": b"value", ...}) tuples.

    Returns:
        Number of rows written.
    """
    written = 0
    with get_connection() as conn:
        table = conn.table(table_name)
        with table.batch(batch_size=config.BATCH_WRITE_BATCH_SIZE) as batch:
            for row_key, data in rows:
                batch.put(row_key.encode() if isinstance(row_key, str) else row_key,
                          data)
                written += 1
    logger.info("Wrote %d rows to HBase table '%s'", written, table_name)
    return written
