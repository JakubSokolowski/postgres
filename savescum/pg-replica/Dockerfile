FROM postgres:17-alpine

COPY start-replica.sh /usr/local/bin/start-replica.sh
RUN chmod +x /usr/local/bin/start-replica.sh

ENTRYPOINT ["/usr/local/bin/start-replica.sh"]
