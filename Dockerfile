FROM maven:3.9-eclipse-temurin-8 AS build
WORKDIR /workspace
COPY . .
RUN mkdir -p /buildtmp && mvn -B -Djava.io.tmpdir=/buildtmp package
RUN mkdir -p /dist && cd /dist && jar xf /workspace/target/stratum-proxy-0.8.1.zip

FROM eclipse-temurin:8-jre-jammy
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates netcat-openbsd \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /var/lib/stratum-proxy/tmp \
    && groupadd --system --gid 10001 stratum-proxy \
    && useradd --system --uid 10001 --gid stratum-proxy --home-dir /var/lib/stratum-proxy --shell /usr/sbin/nologin stratum-proxy \
    && chown -R stratum-proxy:stratum-proxy /var/lib/stratum-proxy
COPY --from=build /dist/stratum-proxy-0.8.1 /opt/stratum-proxy-0.8.1
USER 10001:10001
WORKDIR /opt/stratum-proxy-0.8.1
HEALTHCHECK --interval=30s --timeout=3s --retries=3 CMD nc -z 127.0.0.1 3333 || exit 1
ENTRYPOINT ["java", "-Djava.io.tmpdir=/var/lib/stratum-proxy/tmp", "-Xms64m", "-Xmx256m", "-jar", "/opt/stratum-proxy-0.8.1/stratum-proxy.jar", "-f", "/etc/stratum-proxy/stratum-proxy.conf"]
