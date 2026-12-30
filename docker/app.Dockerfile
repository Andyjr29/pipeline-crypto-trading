# Image commune à l'API et au collector.
FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml .
RUN python -c "import tomllib; print(*tomllib.load(open('pyproject.toml','rb'))['project']['dependencies'], sep='\n')" > requirements.txt \
    && pip install --no-cache-dir -r requirements.txt
COPY src src
COPY storage storage
COPY api api
# Même UID qu'Airflow : le volume de données est partagé.
RUN mkdir data && chown -R 50000:0 data storage && chmod -R g+rwX data storage
USER 50000:0
