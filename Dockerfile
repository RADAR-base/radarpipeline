# syntax=docker/dockerfile:1

# PySpark 4 needs Python 3.11+ and a Java 17 or 21 runtime.
FROM python:3.13-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless git \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --upgrade pip

WORKDIR /radarpipeline

COPY requirements.txt requirements.txt

RUN pip install -r requirements.txt

COPY . .

RUN pip install -e .

CMD ["python", "."]
