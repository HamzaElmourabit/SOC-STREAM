FROM apache/nifi:2.13.0

USER root
RUN set -eu; \
    unzip -p /opt/nifi/nifi-current/lib/nifi-kafka-3-service-nar-2.13.0.nar \
      META-INF/bundled-dependencies/kafka-clients-4.4.0.jar \
      > /opt/nifi/nifi-current/lib/kafka-clients-4.4.0.jar; \
    chmod 0644 /opt/nifi/nifi-current/lib/kafka-clients-4.4.0.jar

USER nifi
