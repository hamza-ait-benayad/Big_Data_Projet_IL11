FROM apache/superset:6.1.0

USER root
RUN uv pip install --no-cache --python /app/.venv/bin/python psycopg2-binary==2.9.12
COPY --chown=superset:superset *.py /app/il11/
USER superset

CMD ["/bin/sh", "-ec", "superset db upgrade && superset init && python /app/il11/init_admin.py && exec gunicorn --bind 0.0.0.0:8088 --workers 1 --threads 4 --timeout 120 'superset.app:create_app()'"]
