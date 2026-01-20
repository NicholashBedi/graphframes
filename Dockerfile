# GraphFrames Development Environment
# This Dockerfile builds a development environment, not the application itself.
# The agent will build/test the code during evaluation.

FROM ubuntu:22.04

ARG PYTHON_VERSION=3.10
ARG DEBIAN_FRONTEND=noninteractive

# Install system dependencies
RUN apt-get update && \
    apt-get install -y \
        wget \
        curl \
        bzip2 \
        build-essential \
        openjdk-17-jdk \
        ssh \
        sudo \
        git \
        unzip \
        gnupg \
        apt-transport-https \
        python3 \
        python3-pip \
        python3-venv \
    && rm -rf /var/lib/apt/lists/*

# Install SBT
RUN echo "deb https://repo.scala-sbt.org/scalasbt/debian all main" | tee /etc/apt/sources.list.d/sbt.list && \
    echo "deb https://repo.scala-sbt.org/scalasbt/debian /" | tee /etc/apt/sources.list.d/sbt_old.list && \
    curl -sL "https://keyserver.ubuntu.com/pks/lookup?op=get&search=0x2EE0EA64E40A89B84B2DF73499E82A75642AC823" | apt-key add && \
    apt-get update && \
    apt-get install -y sbt && \
    rm -rf /var/lib/apt/lists/*

# Install Spark and update env variables
ENV SCALA_VERSION=2.13.16
ENV SPARK_VERSION=4.0.1
ENV SPARK_BUILD="spark-${SPARK_VERSION}-bin-hadoop3"
ENV SPARK_BUILD_URL="https://dlcdn.apache.org/spark/spark-${SPARK_VERSION}/${SPARK_BUILD}.tgz"
RUN wget --quiet "$SPARK_BUILD_URL" -O /tmp/spark.tgz && \
    tar -C /opt -xf /tmp/spark.tgz && \
    mv /opt/$SPARK_BUILD /opt/spark && \
    rm /tmp/spark.tgz
ENV SPARK_HOME=/opt/spark
ENV PATH=$SPARK_HOME/bin:$PATH
ENV PYTHONPATH=$SPARK_HOME/python/lib/py4j-0.10.9.9-src.zip:${SPARK_HOME}/python/lib/pyspark.zip:$PYTHONPATH
ENV PYSPARK_PYTHON=python3

# Install Poetry for Python dependency management
RUN pip3 install --no-cache-dir poetry

# Set working directory
WORKDIR /app

# Copy dependency manifests first (for better caching)
COPY build.sbt ./
COPY project/ ./project/
COPY python/pyproject.toml python/poetry.lock ./python/

# Pre-fetch SBT dependencies (but don't compile the project)
RUN sbt update || true

# Install Python dependencies
WORKDIR /app/python
RUN poetry config virtualenvs.create false && \
    poetry install --no-interaction --no-ansi || true

# Copy the rest of the source code
WORKDIR /app
COPY . .

# Default to shell access for development
CMD ["/bin/bash"]
