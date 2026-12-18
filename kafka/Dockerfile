FROM apache/kafka:3.9.1

USER root
COPY --chown=appuser:appuser entrypoint.sh /opt/kafka/custom-entrypoint.sh
RUN chmod 755 /opt/kafka/custom-entrypoint.sh
USER appuser

ENTRYPOINT ["/opt/kafka/custom-entrypoint.sh"]
