set -e

superset db upgrade
superset init
python /app/dashboard.py
exec gunicorn --bind 0.0.0.0:8088 --workers 1 --timeout 120 "superset.app:create_app()"
