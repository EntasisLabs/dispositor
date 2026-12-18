FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3t64 libgcc-s1 libstdc++6 && rm -rf /var/lib/apt/lists/* \
    && groupadd -g 10001 dispositor && useradd -u 10001 -g 10001 -M -d /data dispositor \
    && mkdir /data /config && chown 10001:10001 /data
COPY --chown=0:0 install/ /opt/dispositor/
USER 10001:10001
WORKDIR /data
ENV HOME=/data
ENTRYPOINT ["/opt/dispositor/dispositord"]
CMD ["demo", "orders"]
