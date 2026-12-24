FROM postgres:16-alpine
RUN apk add --no-cache pgbackrest && pgbackrest version
COPY pgbackrest.conf /etc/pgbackrest/pgbackrest.conf
COPY pitr.sh /usr/local/bin/defnex-pitr
RUN chmod 755 /usr/local/bin/defnex-pitr
