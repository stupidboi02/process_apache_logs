#!bin/bash

TRINO_HOST=trino
TRINO_PORT=8080
CATALOG=iceberg
SCHEMA=logs_db

trino --server http://${TRINO_HOST}:${TRINO_PORT} \
      --catalog ${CATALOG} \
      --schema ${SCHEMA} \
      --file /opt/query.sql