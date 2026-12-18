FROM ubuntu:24.04@sha256:b70dd3c4c01054b2d52f59986b17a9b070612a0a8eee1bc8a8dde885bd120e18
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3t64 libgcc-s1 libstdc++6 && rm -rf /var/lib/apt/lists/* \
    && groupadd -g 10001 dispositor && useradd -u 10001 -g 10001 -M -d /data dispositor \
    && mkdir /data /config && chown 10001:10001 /data
COPY --chown=0:0 install/ /opt/dispositor/
USER 10001:10001
WORKDIR /data
ENV HOME=/data
ENTRYPOINT ["/opt/dispositor/dispositord"]
CMD ["demo", "orders"]
