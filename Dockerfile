
ARG AIRFLOW_VERSION=2.10.5
FROM apache/airflow:${AIRFLOW_VERSION}-python3.12

ARG AIRFLOW_VERSION=2.10.5

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow

COPY --chown=airflow:root requirements-runtime.txt /tmp/requirements-runtime.txt

# Install dependencies with official Airflow constraints.
RUN python -m pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt" \
    "apache-airflow==${AIRFLOW_VERSION}" \
    -r /tmp/requirements-runtime.txt

# Install additional runtime libraries.
RUN python -m pip install --no-cache-dir \
    "pyspark==3.5.5" \
    "scikit-learn==1.6.1" \
    "streamlit==1.45.1" \
    "plotly>=5.24" \
    "pydeck>=0.9"

# Override PyArrow version required to read NOAA HMS Parquet.
RUN python -m pip install --no-cache-dir --no-deps \
    --force-reinstall "pyarrow==19.0.1"

# Validate package metadata. Fail the build if files are missing or empty.
RUN python -c "import importlib.metadata as m; names=['pyarrow','pyspark','streamlit','scikit-learn','watchdog','toml']; [(print(n, m.version(n)), m.distribution(n).metadata['Metadata-Version']) for n in names]; assert all(m.distribution(n).metadata.get('Metadata-Version') for n in names), 'BROKEN PACKAGE METADATA'"

# Validate PyArrow and Spark imports.
RUN python -c "import pyarrow; import pyarrow.parquet; import pyspark; assert pyarrow.__version__ == '19.0.1'; print('PyArrow and Spark import PASS')"

# Validate installed dependency compatibility.
RUN python -m pip check

WORKDIR /opt/wildfire_lakehouse_v2
