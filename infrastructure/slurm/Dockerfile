FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive
ENV LANG=C.UTF-8

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        git \
        iproute2 \
        mariadb-server \
        munge \
        openssh-client \
        openssh-server \
        procps \
        python3 \
        python3-venv \
        rsync \
        slurm-client \
        slurm-wlm \
        slurmdbd \
    && rm -rf /var/lib/apt/lists/*

RUN set -eu; \
    arch="$(uname -m)"; \
    case "$arch" in \
        x86_64) \
            uv_target="x86_64-unknown-linux-gnu"; \
            uv_sha256="5ef099434875a9c9178db4c6d058b829f9b0619aaf9258ee38dec848acc216b9" \
            ;; \
        aarch64|arm64) \
            uv_target="aarch64-unknown-linux-gnu"; \
            uv_sha256="8c02faed8eca1fba99194a9ee56c4795ff78d894bb28559cc2898257d7a88fef" \
            ;; \
        *) \
            printf 'Unsupported architecture for pinned uv: %s\n' "$arch" >&2; \
            exit 1 \
            ;; \
    esac; \
    uv_archive="/tmp/uv-${uv_target}.tar.gz"; \
    curl -fsSL --retry 3 --retry-delay 2 --max-time 120 \
        "https://github.com/astral-sh/uv/releases/download/0.14.0/uv-${uv_target}.tar.gz" \
        -o "$uv_archive"; \
    printf '%s  %s\n' "$uv_sha256" "$uv_archive" > /tmp/uv-archive.sha256; \
    sha256sum -c /tmp/uv-archive.sha256; \
    tar -xzf "$uv_archive" -C /tmp; \
    install -m 0755 "/tmp/uv-${uv_target}/uv" /usr/local/bin/uv; \
    install -m 0755 "/tmp/uv-${uv_target}/uvx" /usr/local/bin/uvx; \
    rm -rf "$uv_archive" "/tmp/uv-${uv_target}" /tmp/uv-archive.sha256; \
    uv --version

RUN useradd --create-home --shell /bin/bash --uid 1001 pytask \
    && usermod -p '*' root \
    && usermod -p '*' pytask \
    && install -d -m 0755 -o pytask -g pytask /home/pytask \
    && install -d -m 0700 -o pytask -g pytask /home/pytask/.ssh \
    && install -d -m 0755 -o slurm -g slurm \
        /var/log/slurm \
        /var/spool/slurmctld \
        /run/slurm \
    && install -d -m 0755 -o root -g root /var/spool/slurmd /shared \
    && install -d -m 0700 -o root -g root /opt/fixture-ssh \
    && install -d -m 0755 -o munge -g munge /run/munge /var/log/munge /var/lib/munge \
    && chmod 1777 /shared \
    && dd if=/dev/urandom of=/etc/munge/munge.key bs=1024 count=1 status=none \
    && chown munge:munge /etc/munge/munge.key \
    && chmod 0400 /etc/munge/munge.key \
    && chown -R munge:munge /etc/munge /var/log/munge /var/lib/munge /run/munge

COPY config/slurm.conf /etc/slurm/slurm.conf
COPY config/cgroup.conf /etc/slurm/cgroup.conf
COPY config/slurmdbd.conf /etc/slurm/slurmdbd.conf
COPY config/db-init.sql /etc/slurm/db-init.sql
COPY config/sshd_config /etc/ssh/sshd_config.fixture
COPY entrypoint.sh /usr/local/bin/slurm-fixture-entrypoint.sh

RUN chmod 0644 /etc/slurm/slurm.conf /etc/slurm/cgroup.conf /etc/slurm/db-init.sql \
    && chown slurm:slurm /etc/slurm/slurmdbd.conf \
    && chmod 0600 /etc/slurm/slurmdbd.conf \
    && chmod 0644 /etc/ssh/sshd_config.fixture \
    && chmod 0755 /usr/local/bin/slurm-fixture-entrypoint.sh

ENTRYPOINT ["/usr/local/bin/slurm-fixture-entrypoint.sh"]
