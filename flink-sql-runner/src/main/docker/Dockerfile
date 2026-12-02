#
# Copyright © 2026 DataSQRL (contact@datasqrl.com)
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

FROM flink:${flink-base-image}

ARG ASYNC_PROFILER_VERSION=4.4
# SHA-256 of the release tarballs, update them together with ASYNC_PROFILER_VERSION.
ARG ASYNC_PROFILER_SHA256_X64=1233f26fc95753e75ce32733bbcaf8f0bedc2c098b0e798af87935b08a63b24e
ARG ASYNC_PROFILER_SHA256_ARM64=86ff97b4436accdb6d7bb65c1cf6e38a756f2037a921994d8fa1dcb97d1dc53c
ARG TARGETARCH

USER root

# Install JDK 17 (replacing the default JRE) and netcat for network debugging
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jdk-headless netcat-openbsd \
    && ln -sf /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/java-17-openjdk \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk
ENV PATH=$JAVA_HOME/bin:$PATH

# Download and setup async-profiler
RUN set -eu; \
    case "${TARGETARCH:-$(uname -m)}" in \
      x86_64|amd64) ASYNC_PROFILER_ARCH="x64"; ASYNC_PROFILER_SHA256="${ASYNC_PROFILER_SHA256_X64}" ;; \
      aarch64|arm64) ASYNC_PROFILER_ARCH="arm64"; ASYNC_PROFILER_SHA256="${ASYNC_PROFILER_SHA256_ARM64}" ;; \
      *) echo "Unsupported architecture: ${TARGETARCH}" >&2; exit 1 ;; \
    esac \
    && curl -fsSL "https://github.com/async-profiler/async-profiler/releases/download/v${ASYNC_PROFILER_VERSION}/async-profiler-${ASYNC_PROFILER_VERSION}-linux-${ASYNC_PROFILER_ARCH}.tar.gz" -o /tmp/async-profiler.tar.gz \
    && echo "${ASYNC_PROFILER_SHA256}  /tmp/async-profiler.tar.gz" | sha256sum -c - \
    && tar -xzf /tmp/async-profiler.tar.gz -C /opt \
    && mv "/opt/async-profiler-${ASYNC_PROFILER_VERSION}-linux-${ASYNC_PROFILER_ARCH}" /opt/async-profiler \
    && ln -s /opt/async-profiler/bin/asprof /usr/local/bin/asprof \
    && rm -f /tmp/async-profiler.tar.gz \
    && rm -rf /var/lib/apt/lists/*

# DuckDB extensions of the duckdb-query connector, so they load without network access. sqrl's cmd
# image uses the same variable and directory. DuckDB looks for them in
# <directory>/<DuckDB version>/<platform>. This step comes before the jars are copied, so that a
# build with a changed jar reuses the downloaded layer.
# The JDBC driver's version is DuckDB's version plus a fourth number for the driver itself.
ARG DUCKDB_JDBC_VERSION=${duckdb.version}
ENV DUCKDB_EXTENSIONS_DIR=/opt/duckdb_extensions
# The image gets the extensions that this file lists for its DuckDB version and platform. DuckDB
# can publish a new build of an extension under the same URL, so a download has to match its
# checksum. The file stays in the image as the list of what the image ships.
COPY duckdb-extensions.sha256 ${DUCKDB_EXTENSIONS_DIR}/duckdb-extensions.sha256
RUN set -eu; \
    cd "${DUCKDB_EXTENSIONS_DIR}"; \
    case "${TARGETARCH:-$(uname -m)}" in \
      amd64|x86_64) platform="linux_amd64" ;; \
      arm64|aarch64) platform="linux_arm64" ;; \
      *) echo "Unsupported architecture: ${TARGETARCH:-$(uname -m)}" >&2; exit 1 ;; \
    esac; \
    platform_dir="v$(echo "${DUCKDB_JDBC_VERSION}" | cut -d. -f1-3)/${platform}"; \
    if ! grep "  ${platform_dir}/" duckdb-extensions.sha256 > /tmp/extensions.sha256; then \
      echo "duckdb-extensions.sha256 lists no extension in ${platform_dir}. Update it with scripts/update-duckdb-extension-checksums.sh." >&2; \
      exit 1; \
    fi; \
    mkdir -p "${platform_dir}"; \
    while read -r sha256 extension_file; do \
      curl -fsSL "https://extensions.duckdb.org/${extension_file}" -o "${extension_file}"; \
    done < /tmp/extensions.sha256; \
    if ! sha256sum -c /tmp/extensions.sha256; then \
      echo "If DuckDB published a new build of the extension, update duckdb-extensions.sha256 with scripts/update-duckdb-extension-checksums.sh." >&2; \
      exit 1; \
    fi; \
    gunzip "${platform_dir}"/*.gz; \
    rm /tmp/extensions.sha256; \
    chown -R flink:flink .

COPY flink-s3-fs-hadoop-*.jar /opt/flink/lib
COPY hadoop-common-*.jar /opt/flink/lib
COPY hadoop-hdfs-client-*.jar /opt/flink/lib
COPY hadoop-mapreduce-client-core-*.jar /opt/flink/lib
COPY iceberg-flink-runtime-*.jar /opt/flink/lib
COPY iceberg-aws-bundle-*.jar /opt/flink/lib
COPY stdlib-utils-*.jar /opt/flink/lib
# Overwrites the base image's JAR with the one repackaged with the FLINK-41747 patch
COPY flink-table-runtime-${flink.version}.jar /opt/flink/lib
COPY flink-sql-runner.uber.jar /opt/flink/lib/sql-runner.uber.jar
COPY --chmod=755 sql-runner /opt/flink/bin/sql-runner
COPY --chmod=755 entrypoint.sh /entrypoint.sh

# noop.jar is an empty JAR. `flink run` requires a JAR positional argument, but the runner code
# ships on the system classpath in lib/ (see bin/sql-runner), so this only satisfies the CLI.
RUN echo 'UEsDBBQACAgIAG2UllwAAAAAAAAAAAAAAAAUAAQATUVUQS1JTkYvTUFOSUZFU1QuTUb+ygAA803My0xLLS7RDUstKs7Mz7NSMNQz4HIuSk0sSU3Rdaq0UkjLyczL1i0uzNEtKs3LSy3i4gIAUEsHCL/cUjU2AAAANAAAAFBLAQIUABQACAgIAG2Ully/3FI1NgAAADQAAAAUAAQAAAAAAAAAAAAAAAAAAABNRVRBLUlORi9NQU5JRkVTVC5NRv7KAABQSwUGAAAAAAEAAQBGAAAAfAAAAAAA' | base64 -d > /opt/flink/noop.jar \
    && mkdir -p /opt/flink/hadoop-conf \
    && echo '<configuration><property><name>fs.s3a.aws.credentials.provider</name><value>com.amazonaws.auth.DefaultAWSCredentialsProviderChain</value></property></configuration>' > /opt/flink/hadoop-conf/core-site.xml \
    && chown -R flink:flink /opt/flink

USER flink

ENV HADOOP_CONF_DIR="/opt/flink/hadoop-conf"

ENTRYPOINT ["/entrypoint.sh"]
