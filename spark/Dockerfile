FROM python:3.11-slim-bookworm

# Install system dependencies including libgomp for LightGBM
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        default-jdk-headless \
        curl \
        procps \
        libgomp1 \
    && rm -rf /var/lib/apt/lists/*

# Set Java environment
ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH=$JAVA_HOME/bin:$PATH

WORKDIR /opt/spark/app

# Install Python packages - EXACT SAME VERSIONS AS LOCAL
RUN pip install --no-cache-dir \
    pyspark==3.5.1 \
    pandas==2.2.2 \
    numpy==1.26.4 \
    scikit-learn==1.4.2 \
    lightgbm==4.3.0 \
    psycopg2-binary==2.9.9 \
    prometheus-client==0.17.1 \
    joblib==1.4.2

# Create necessary directories
RUN mkdir -p /tmp/finwatch-checkpoints && \
    mkdir -p /opt/spark/app/model/artifacts && \
    chmod -R 777 /tmp/finwatch-checkpoints

# Copy application code
COPY stream_job.py /opt/spark/app/
COPY utils/ /opt/spark/app/utils/

# Create model package for imports
RUN mkdir -p /opt/spark/app/model
COPY utils/pipeline_copy.py /opt/spark/app/model/pipeline.py
RUN echo "" > /opt/spark/app/model/__init__.py

# Copy model artifacts
COPY artifacts/ /opt/spark/app/model/artifacts/

# Make entrypoint executable
RUN chmod +x /opt/spark/app/utils/entrypoint.sh

EXPOSE 9108 8080 7077

ENV PYTHONPATH=/opt/spark/app:$PYTHONPATH
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

ENTRYPOINT ["/opt/spark/app/utils/entrypoint.sh"]
