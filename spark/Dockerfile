FROM python:3.11-slim-bookworm

# Spark needs Java
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Download the Kafka connector and Delta Lake jars once, at build time,
# so the streaming jobs start fast.
ENV IVY_HOME=/opt/ivy
COPY jobs/common.py jobs/common.py
RUN cd jobs && python -c "from common import get_spark; get_spark('warmup').stop()"

COPY jobs/ jobs/
WORKDIR /app/jobs
