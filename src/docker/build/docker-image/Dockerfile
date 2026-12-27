# Angular emits architecture-independent static assets. Build it once on the
# BuildKit host platform so multi-architecture releases do not require Node.js
# images for every runtime target (Node 24 does not publish linux/arm/v7).
FROM --platform=$BUILDPLATFORM node:24-bookworm-slim AS seedsync_build_angular_env
RUN apt-get update && apt-get install -y \
    build-essential \
    python3 \
    && rm -rf /var/lib/apt/lists/*
# Copy only the tracked manifest; the repo-local Angular lockfile is ignored.
COPY src/angular/package.json /app/
WORKDIR /app
# Install from the tracked manifest only; the repo-local Angular lockfile is ignored.
RUN npm install --legacy-peer-deps --no-package-lock


# Builds angular app into html
FROM seedsync_build_angular_env AS seedsync_build_angular
COPY src/angular /app
WORKDIR /app
RUN mkdir -p /build/dist
RUN npx ng build --configuration production --output-path /build/dist/

# Creates environment to run Seedsync python code
# Installs all python dependencies
FROM python:3.12-slim-bookworm AS seedsync_run_python_env

# Install the runtime toolchain in a single layer. The package set stays
# intentionally unpinned so rebuilds pick up security refreshes.
RUN set -eux; \
    if [ -f /etc/apt/sources.list.d/debian.sources ]; then \
        sed -i 's/Components: main/Components: main contrib non-free/g' /etc/apt/sources.list.d/debian.sources; \
    elif [ -f /etc/apt/sources.list ]; then \
        sed -i -e 's/ main$/ main contrib non-free/g' /etc/apt/sources.list; \
    fi; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
        build-essential \
        libssl-dev \
        lftp \
        libstring-crc32-perl \
        rclone \
        openssh-client \
        p7zip \
        p7zip-full \
        p7zip-rar \
        unzip \
        bzip2 \
        curl \
        tini \
        libnss-wrapper \
        libxml2-dev libxslt-dev libffi-dev \
    && ln -s /usr/lib/p7zip/Codecs/Rar.so /usr/lib/p7zip/Codecs/Rar29.so \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
        /var/log/apt \
        /var/log/alternatives.log \
        /var/log/dpkg.log

# Correct literal-path handling in Debian's adjacent checksum verifier. Fail
# the build on upstream changes until the patch has been reviewed again.
COPY src/docker/build/docker-image/patch_lftp_verify.py /tmp/patch_lftp_verify.py
RUN python3 /tmp/patch_lftp_verify.py && rm /tmp/patch_lftp_verify.py

# Keep Poetry pinned so the lockfile generation and image installs stay aligned.
RUN pip3 install "poetry==2.3.2" \
    && poetry config virtualenvs.create false \
    && find /usr/local/lib/python3.12/site-packages -depth \
        -type d \( -name test -o -name tests -o -name .pytest_cache \) \
        -exec rm -rf '{}' + \
    && rm -rf -- /tmp/.pytest_cache

ENV LC_ALL=C.UTF-8
ENV LANG=C.UTF-8
ENV UMASK=""

# Install Python dependencies
RUN mkdir -p /app
COPY src/python/pyproject.toml /app/python/
COPY src/python/poetry.lock /app/python/
# Keep dependency test suites and build-only pytest caches out of the runtime
# image layer while retaining the installed runtime modules.
RUN set -eux; \
    cd /app/python; \
    poetry install --only main; \
    find /usr/local/lib/python3.12/site-packages -depth \
        -type d \( -name test -o -name tests -o -name .pytest_cache \) \
        -exec rm -rf '{}' +; \
    rm -rf -- /tmp/.pytest_cache


# Creates environment for Python dev
FROM seedsync_run_python_env AS seedsync_run_python_devenv
RUN pip3 install --force-reinstall "poetry==2.3.2" \
    && poetry config virtualenvs.create false \
    && cd /app/python \
    && poetry install


# Installs Seedsync python code
FROM seedsync_run_python_env AS seedsync_run_python
RUN mkdir -p /app
# Copy only runtime modules and entry points.  A broad source-directory copy
# can admit ignored local caches, diagnostics, and private repro material into
# a release image.
COPY src/python/__init__.py src/python/scan_fs.py src/python/seedsync.py /app/python/
COPY src/python/common /app/python/common
COPY src/python/controller /app/python/controller
COPY src/python/lftp /app/python/lftp
COPY src/python/migration /app/python/migration
COPY src/python/model /app/python/model
COPY src/python/ssh /app/python/ssh
COPY src/python/system /app/python/system
COPY src/python/transfer /app/python/transfer
COPY src/python/typings /app/python/typings
COPY src/python/web /app/python/web
RUN chmod -R a+rX /app/python


# Full Seedsync docker image
FROM seedsync_run_python AS seedsync_run
LABEL org.opencontainers.image.source="https://github.com/truedarkdev/seedsync"
COPY --from=seedsync_build_angular /build/dist /app/html
COPY src/docker/build/docker-image/entrypoint.sh /scripts/
COPY src/docker/build/docker-image/seedsync-py-spy /usr/local/sbin/seedsync-py-spy
# Inert, root-invoked Incoming recovery capture tooling.  Nothing in the
# application entrypoint imports or executes these helpers by default.
COPY src/docker/test/performance/incoming_queue_capture_runner.py \
     src/docker/test/performance/incoming_recovery_observer.py \
     src/docker/test/performance/incoming_live_queue_runner.py \
     src/docker/test/performance/incoming_sftp_source_manifest.py \
     src/docker/test/performance/breadcrumb_spool_capture.py \
     /opt/seedsync/performance/
RUN set -eux; \
    python3 -m pip uninstall -y pip setuptools

# Accept new host keys on first connection while still rejecting changed keys.
RUN mkdir -p /root/.ssh && echo "StrictHostKeyChecking accept-new" > /root/.ssh/config

RUN chmod 755 /scripts/entrypoint.sh \
    && chown root:root /usr/local/sbin/seedsync-py-spy \
    && chmod 700 /usr/local/sbin/seedsync-py-spy


# Create non-root user and directories under that user
RUN groupadd -g 1000 seedsync && \
    useradd -r -u 1000 -g seedsync seedsync
RUN mkdir /config && \
    mkdir /downloads && \
    mkdir /mounts && \
    mkdir /staging && \
    mkdir -p /home/seedsync/.ssh && \
    echo "StrictHostKeyChecking accept-new" > /home/seedsync/.ssh/config && \
    chown seedsync:seedsync /config && \
    chown seedsync:seedsync /downloads && \
    chown seedsync:seedsync /mounts && \
    chown seedsync:seedsync /staging && \
    chown -R seedsync:seedsync /home/seedsync && \
    chmod 700 /home/seedsync/.ssh && \
    chmod 600 /home/seedsync/.ssh/config

# Switch to non-root user
USER seedsync

# First time config setup and replacement
# Seed the default config during image build; runtime bootstrap uses the same tracked code path.
RUN /scripts/entrypoint.sh --bootstrap-default-config \
    && rm -rf -- /tmp/seedsync-bootstrap

# Switch back to root so the runtime entrypoint can validate IDs, fix ownership,
# and drop privileges with setpriv before launching the app.
USER root

ENTRYPOINT [ "/scripts/entrypoint.sh" ]

# The entrypoint launches this command under tini so PID 1 reaps children
# spawned by the application and forwards termination signals to its process
# group.
CMD [ \
    "/bin/bash", \
    "-lc", \
    "exec python /app/python/seedsync.py -c /config --html /app/html --scanfs /app/python/scan_fs.py --web-bind-host \"${SEEDSYNC_WEB_BIND_HOST:-0.0.0.0}\"" \
]

EXPOSE 8800
VOLUME [ "/config", "/downloads" ]
