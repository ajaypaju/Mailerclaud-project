FROM flink:1.20.1-java17

# Connectors the SQL job needs:
#  - postgres-cdc : reads the submissions table's WAL (Debezium under the hood)
#  - jdbc + driver: upserts the hourly counts back into Postgres
ADD --chown=flink:flink https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-postgres-cdc/3.3.0/flink-sql-connector-postgres-cdc-3.3.0.jar /opt/flink/lib/
ADD --chown=flink:flink https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.3.0-1.20/flink-connector-jdbc-3.3.0-1.20.jar /opt/flink/lib/
ADD --chown=flink:flink https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/flink/lib/

# Shared checkpoint directory (a named volume mounted on both JM and TM).
RUN mkdir -p /opt/flink/checkpoints && chown flink:flink /opt/flink/checkpoints
