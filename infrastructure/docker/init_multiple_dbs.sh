#!/bin/bash
# Create both warwatch and airflow databases
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE DATABASE airflow;
    GRANT ALL PRIVILEGES ON DATABASE airflow TO $POSTGRES_USER;
    GRANT ALL PRIVILEGES ON DATABASE warwatch TO $POSTGRES_USER;
EOSQL

echo "✅ Multiple databases initialized"
