# One image for every Python service of the pipeline (collectors, loaders,
# WebSocket producer/consumer). Each service in docker-compose.yml runs a
# different script from this image.
FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TZ=UTC

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Validation + tests libraries: separate layer, so the layer above stays cached
COPY requirements-extra.txt .
RUN pip install --no-cache-dir -r requirements-extra.txt

# The code is also mounted as a volume in docker-compose.yml, so editing a
# script on the host takes effect after a container restart, without a rebuild.
COPY collectors ./collectors
COPY etl ./etl
COPY streaming ./streaming
COPY db ./db
COPY dashboard ./dashboard
COPY validation ./validation
COPY quality ./quality
COPY tests ./tests

# Static dataset packaged inside the image (project requirement for static sources):
# the WebSocket producer streams these files from inside its container.
COPY data/raw ./data/raw
