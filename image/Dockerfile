# Замена generator/Dockerfile: тот же Alpine и те же entrypoint, движок — собранный заранее loadgen (glibc) с тремя своими библиотеками.
# Папка сборки: loadgen (tools/build.sh: с коммитом), entrypoint.sh и entrypoint-root.sh из capacitylab-edge/generator. libm нужна не старше Debian 13.
FROM debian:trixie-slim AS glibc
FROM alpine:3.22
RUN apk add --no-cache curl ca-certificates su-exec
COPY --from=glibc /lib64/ld-linux-x86-64.so.2 /lib64/
COPY --from=glibc /lib/x86_64-linux-gnu/libc.so.6 /lib/x86_64-linux-gnu/libm.so.6 /lib/x86_64-linux-gnu/
COPY loadgen /usr/bin/capacitylab-engine
COPY entrypoint.sh entrypoint-root.sh /
RUN chmod 0555 /entrypoint.sh /entrypoint-root.sh && capacitylab-engine version
ENTRYPOINT ["/entrypoint-root.sh"]
