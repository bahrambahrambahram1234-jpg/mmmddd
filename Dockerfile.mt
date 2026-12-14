FROM debian:bookworm-slim AS mtbuild
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates git build-essential libssl-dev zlib1g-dev && rm -rf /var/lib/apt/lists/*
ARG MTPROXY_REF=master
RUN test "$(dpkg --print-architecture)" = amd64 && git init /build && cd /build && git fetch --depth 1 https://github.com/TelegramMessenger/MTProxy.git "$MTPROXY_REF" && git checkout --detach FETCH_HEAD && git rev-parse HEAD && make -j2 CC="gcc -fcommon" && test -x objs/bin/mtproto-proxy

FROM python:3.11-slim-bookworm
WORKDIR /app
ENV PORT=8080 PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 zlib1g && rm -rf /var/lib/apt/lists/*
COPY --from=mtbuild /build/objs/bin/mtproto-proxy /usr/local/bin/mtproto-proxy
COPY . /app
RUN pip install --no-cache-dir -r requirements.txt && python -m py_compile main.py karasu_mt.py nodes.py ip_slots.py xhttp_transport.py
EXPOSE 8080
CMD ["python","main.py"]
