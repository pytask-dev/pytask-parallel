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

RUN curl -LsSf --retry 3 --retry-delay 2 --max-time 120 \
        https://astral.sh/uv/install.sh -o /tmp/uv-install.sh \
    && env UV_INSTALL_DIR=/usr/local/bin UV_NO_MODIFY_PATH=1 sh /tmp/uv-install.sh \
    && rm -f /tmp/uv-install.sh \
    && uv --version

RUN useradd --create-home --shell /bin/bash --uid 1001 pytask \
    && echo "pytask:$(head -c 32 /dev/urandom | base64 | tr -d '\n')" | chpasswd \
    && echo "root:$(head -c 32 /dev/urandom | base64 | tr -d '\n')" | chpasswd \
    && install -d -m 0755 -o pytask -g pytask /home/pytask \
    && install -d -m 0700 -o pytask -g pytask /home/pytask/.ssh \
    && install -d -m 0755 -o slurm -g slurm \
        /var/log/slurm \
        /var/spool/slurmctld \
        /run/slurm \
    && install -d -m 0755 -o root -g root /var/spool/slurmd /shared /opt/fixture-ssh \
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
