#!/bin/bash
set -e

if [ -f "/opt/airflow/requirements.txt" ]; then
    pip install --user -r /opt/airflow/requirements.txt
fi

airflow db migrate

python - <<'PY'
import json
import os
from pathlib import Path

from airflow.api_fastapi.auth.managers.simple.simple_auth_manager import SimpleAuthManager

password_file = Path(SimpleAuthManager.get_generated_password_file())
passwords = json.loads(password_file.read_text()) if password_file.is_file() else {}
passwords['admin'] = 'admin'
os.umask(0o077)
password_file.write_text(json.dumps(passwords) + '\n')
PY

exec airflow "$@"
