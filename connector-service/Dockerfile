# Connector Service: Kafka Connect + Custom SMT + Fork Iceberg Connector
FROM confluentinc/cp-kafka-connect-base:8.2.5

# Copy Iceberg connector plugin (fork with snapshot metadata injection)
COPY plugins/iceberg-kafka-connect /usr/share/java/iceberg-kafka-connect

# Copy Custom SMT plugin (CDC transform, version filter, routing)
COPY plugins/custom-smt /usr/share/java/custom-smt

# Replace vulnerable guava 32.0.1-jre in cp-base-java with patched 33.7.2-jre
USER root
RUN rm -f /usr/share/java/cp-base-java/guava-32.0.1-jre.jar && \
    cp /usr/share/java/iceberg-kafka-connect/lib/guava-33.7.2-jre.jar /usr/share/java/cp-base-java/guava-33.7.2-jre.jar && \
    chown appuser:appuser /usr/share/java/cp-base-java/guava-33.7.2-jre.jar && \
    chmod 644 /usr/share/java/cp-base-java/guava-33.7.2-jre.jar
USER appuser

# Plugin discovery path
ENV CONNECT_PLUGIN_PATH="/usr/share/java,/usr/share/confluent-hub-components"

LABEL org.opencontainers.image.title="connector-service" \
      org.opencontainers.image.version="2.1.0" \
      org.opencontainers.image.description="Kafka Connect (CP 8.2.5) with Iceberg Sink & Custom SMT. CVE fixes: cp-kafka-connect-base 8.0.3->8.2.5, removed unused Tomcat/Derby/Jetty/Netty/Ant/JLine JARs, upgraded BouncyCastle 1.85 / Netty 4.1.137.Final / Jackson 2.21.7 / Snappy 1.1.10.9 / HttpClient5 5.6.1 / Guava 33.7.2-jre / ZooKeeper 3.8.6, custom-smt Jackson 2.21.7, patched cp-base-java Guava (0 CRITICAL, 20 HIGH)."

EXPOSE 8083
