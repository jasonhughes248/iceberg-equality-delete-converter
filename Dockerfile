FROM maven:3.9-eclipse-temurin-17 AS jar-builder
WORKDIR /build
COPY converter/ ./
RUN mvn package -q -DskipTests

FROM eclipse-temurin:17-jre-jammy

RUN apt-get update -q && \
    apt-get install -y -q python3 python3-pip python-is-python3 docker.io && \
    rm -rf /var/lib/apt/lists/*

RUN pip3 install --no-cache-dir pyspark==3.5.3 jupyterlab ipykernel snowflake-connector-python

# Pre-built converter JAR from the Maven stage
COPY --from=jar-builder /build/target/iceberg-converter-1.0.0-jar-with-dependencies.jar /app/converter.jar

COPY table_setup.py /demo/
# Notebook files are bind-mounted by docker-compose.local.yml / docker-compose.cloud.yml
# so only the relevant notebook is visible in JupyterLab.
RUN mkdir -p /demo/notebooks

CMD ["sleep", "infinity"]
