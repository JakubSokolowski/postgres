FROM postgres:17-alpine

COPY 01-replication.sh /docker-entrypoint-initdb.d/01-replication.sh
COPY start-primary.sh /usr/local/bin/start-primary.sh
RUN chmod +x /docker-entrypoint-initdb.d/01-replication.sh /usr/local/bin/start-primary.sh

ENTRYPOINT ["/usr/local/bin/start-primary.sh"]
