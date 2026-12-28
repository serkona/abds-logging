set -e

export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres/${POSTGRES_USER}"

python - <<'PY'
import os
import json
from pathlib import Path

Path("passwords.json").write_text(json.dumps({os.environ["AIRFLOW_USER"]: os.environ["AIRFLOW_PASSWORD"]}))
PY

airflow db migrate
airflow dag-processor &
airflow scheduler &
exec airflow api-server --workers 1
