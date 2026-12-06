"""
PostgreSQL writer for Spark Structured Streaming micro-batches.

Every micro-batch is written with this pattern:

1. Each result DataFrame is written to its own staging table (JDBC).
2. One PostgreSQL transaction:
   a. registers the batch in `streaming_batches` (skips it if it was
      already processed -> idempotent on replay),
   b. merges every staging table into its target table.
3. Commit (all tables + the batch registration commit together).

Merge modes
-----------
additive       : numeric columns are ADDED to the existing row
                 (valid because events are de-duplicated in the stream, so
                 each micro-batch only contains new events).
                 Columns listed in `max_columns` are merged with GREATEST()
                 instead of being added (peaks, streaks, gold totals).
insert_ignore  : insert-only (append-only timelines); duplicates are ignored.
"""

from dataclasses import dataclass, field
from typing import List

from src.database.postgres_config import get_jdbc_config


QUERY_NAME = "esports-analytics"


@dataclass
class TableSpec:
    target: str                       # target table name in schema public
    dataframe: object                 # Spark DataFrame with the batch result
    keys: List[str]                   # primary / conflict key columns
    mode: str = "additive"            # "additive" | "insert_ignore"
    max_columns: List[str] = field(default_factory=list)

    @property
    def staging(self) -> str:
        return f"staging_{self.target}"


def write_staging_table(dataframe, table_name):
    """Replace a staging table using the current DataFrame schema.

    Schema evolution matters here: new analytics columns must be reflected in
    staging tables as well as target tables. Only one Spark query should use
    these shared staging table names at a time.
    """

    jdbc_url, jdbc_properties = get_jdbc_config()

    (
        dataframe.write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", f"public.{table_name}")
        .options(**jdbc_properties)
        .option("batchsize", "1000")
        .mode("overwrite")
        .save()
    )


def _quote_list(columns):
    return ", ".join(f'"{column}"' for column in columns)


def build_merge_sql(spec: TableSpec, columns):
    """Build the INSERT ... ON CONFLICT statement for one table."""

    cols = _quote_list(columns)
    keys = _quote_list(spec.keys)

    head = (
        f'INSERT INTO public."{spec.target}" AS target ({cols}) '
        f'SELECT {cols} FROM public."{spec.staging}" WHERE true '
    )

    if spec.mode == "insert_ignore":
        return head + f"ON CONFLICT ({keys}) DO NOTHING"

    update_parts = []

    for column in columns:
        if column in spec.keys:
            continue

        if column == "last_updated":
            update_parts.append('"last_updated" = EXCLUDED."last_updated"')
        elif column in spec.max_columns:
            update_parts.append(
                f'"{column}" = GREATEST(target."{column}", EXCLUDED."{column}")'
            )
        else:
            update_parts.append(
                f'"{column}" = target."{column}" + EXCLUDED."{column}"'
            )

    return head + f"ON CONFLICT ({keys}) DO UPDATE SET " + ", ".join(update_parts)


def save_streaming_batch(specs, spark, batch_id):
    """Persist all results of one micro-batch atomically."""

    # 1. Staging tables (only for non-empty results)
    active_specs = []

    for spec in specs:
        if spec.dataframe.isEmpty():
            continue

        write_staging_table(spec.dataframe, spec.staging)
        active_specs.append(spec)

    # 2. One transaction for the batch registration + all merges
    jdbc_url, jdbc_properties = get_jdbc_config()

    jvm = spark._jvm
    jvm.java.lang.Class.forName("org.postgresql.Driver")

    connection = jvm.java.sql.DriverManager.getConnection(
        jdbc_url,
        jdbc_properties["user"],
        jdbc_properties["password"]
    )

    try:
        connection.setAutoCommit(False)

        insert_statement = connection.prepareStatement(
            """
            INSERT INTO public.streaming_batches (query_name, batch_id)
            VALUES (?, ?)
            ON CONFLICT (query_name, batch_id) DO NOTHING
            """
        )

        try:
            insert_statement.setString(1, QUERY_NAME)
            insert_statement.setLong(2, int(batch_id))
            inserted_rows = insert_statement.executeUpdate()
        finally:
            insert_statement.close()

        # Already processed batch -> skip (idempotent replay)
        if inserted_rows == 0:
            connection.rollback()
            print(f"Batch {batch_id} already processed.")
            return

        for spec in active_specs:
            sql = build_merge_sql(spec, spec.dataframe.columns)

            statement = connection.createStatement()

            try:
                statement.executeUpdate(sql)
            finally:
                statement.close()

        connection.commit()

        print(
            f"Batch {batch_id} saved successfully "
            f"({len(active_specs)} tables updated)."
        )

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()
