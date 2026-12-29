#!/usr/bin/env bash
set -euo pipefail

role="${SLURM_ROLE:?SLURM_ROLE must be set}"
cluster_name="${SLURM_CLUSTER_NAME:-pytask-test}"

log() {
    printf '[slurm-fixture:%s] %s\n' "$role" "$*" >&2
}

fail() {
    printf '[slurm-fixture:%s] ERROR: %s\n' "$role" "$*" >&2
    exit 1
}

wait_tcp() {
    local host="$1"
    local port="$2"
    local timeout="${3:-120}"
    local deadline=$((SECONDS + timeout))
    until timeout 1 bash -c 'exec 3<>"/dev/tcp/$1/$2"' _ "$host" "$port" 2>/dev/null; do
        if (( SECONDS >= deadline )); then
            fail "timed out after ${timeout}s waiting for ${host}:${port}"
        fi
        sleep 1
    done
}

wait_file() {
    local path="$1"
    local timeout="${2:-30}"
    local deadline=$((SECONDS + timeout))
    until [[ -e "$path" ]]; do
        if (( SECONDS >= deadline )); then
            fail "timed out after ${timeout}s waiting for ${path}"
        fi
        sleep 0.2
    done
}

start_munge() {
    install -d -m 0755 -o munge -g munge /run/munge /var/log/munge /var/lib/munge
    install -d -m 0755 -o munge -g munge /etc/munge
    chown munge:munge /etc/munge/munge.key
    chmod 0400 /etc/munge/munge.key
    if ! pgrep -x munged >/dev/null 2>&1; then
        runuser -u munge -- /usr/sbin/munged --force
    fi
    wait_file /run/munge/munge.socket.2 20
}

prepare_slurm_dirs() {
    install -d -m 0755 -o slurm -g slurm /var/log/slurm /var/spool/slurmctld /run/slurm
    install -d -m 0755 -o root -g root /var/spool/slurmd
    install -d -m 1777 -o root -g root /shared
    chmod 1777 /shared
}

ensure_cluster_and_accounts() {
    local timeout=120
    local deadline=$((SECONDS + timeout))
    until sacctmgr -n -P show cluster >/dev/null 2>&1; do
        if (( SECONDS >= deadline )); then
            fail "slurmdbd did not answer sacctmgr queries within ${timeout}s"
        fi
        sleep 1
    done

    if ! sacctmgr -n -P show cluster format=Cluster | grep -qx "$cluster_name"; then
        log "registering cluster ${cluster_name} in slurmdbd"
        sacctmgr -i add cluster "$cluster_name" >&2 || true
        sacctmgr -n -P show cluster format=Cluster | grep -qx "$cluster_name" \
            || fail "failed to register cluster ${cluster_name} in slurmdbd"
    fi

    local account
    for account in root pytask; do
        if ! sacctmgr -n -P show account "where" "name=$account" format=Account | grep -qx "$account"; then
            log "ensuring accounting account ${account}"
            sacctmgr -i add account "$account" Description="pytask fixture" Organization=fixture >&2 || true
            sacctmgr -n -P show account "where" "name=$account" format=Account | grep -qx "$account" \
                || fail "failed to create accounting account ${account}"
        fi
    done

    if ! sacctmgr -n -P show user "where" "name=root" format=User | grep -qx root; then
        log "ensuring accounting user root"
        sacctmgr -i add user root Account=root DefaultAccount=root AdminLevel=Admin >&2 || true
        sacctmgr -n -P show user "where" "name=root" format=User | grep -qx root \
            || fail "failed to create accounting user root"
    fi
    if ! sacctmgr -n -P show user "where" "name=pytask" format=User | grep -qx pytask; then
        log "ensuring accounting user pytask"
        sacctmgr -i add user pytask Account=pytask DefaultAccount=pytask >&2 || true
        sacctmgr -n -P show user "where" "name=pytask" format=User | grep -qx pytask \
            || fail "failed to create accounting user pytask"
    fi
}

run_db() {
    install -d -m 0755 -o mysql -g mysql /run/mysqld /var/lib/mysql /var/log/mysql
    chown -R mysql:mysql /run/mysqld /var/lib/mysql /var/log/mysql
    if [[ ! -d /var/lib/mysql/mysql ]]; then
        log "initializing MariaDB data directory"
        mariadb-install-db --user=mysql --datadir=/var/lib/mysql --skip-test-db >/dev/null
    fi
    log "starting MariaDB"
    mariadbd --user=mysql \
        --bind-address=0.0.0.0 \
        --port=3306 \
        --socket=/run/mysqld/mysqld.sock \
        --pid-file=/run/mysqld/mysqld.pid &
    local db_pid=$!
    trap 'kill -TERM "$db_pid" 2>/dev/null || true; wait "$db_pid" 2>/dev/null || true' TERM INT
    local deadline=$((SECONDS + 60))
    until mariadb-admin --protocol=socket --socket=/run/mysqld/mysqld.sock -uroot ping --silent >/dev/null 2>&1; do
        if ! kill -0 "$db_pid" 2>/dev/null; then
            fail "MariaDB exited during startup"
        fi
        if (( SECONDS >= deadline )); then
            fail "timed out waiting for MariaDB to accept connections"
        fi
        sleep 1
    done
    log "applying slurm database schema bootstrap"
    mariadb --protocol=socket --socket=/run/mysqld/mysqld.sock -uroot < /etc/slurm/db-init.sql
    wait "$db_pid"
}

run_slurmdbd() {
    prepare_slurm_dirs
    start_munge
    wait_tcp db 3306 120
    log "starting slurmdbd"
    exec runuser -u slurm -- /usr/sbin/slurmdbd -D
}

run_slurmctld() {
    prepare_slurm_dirs
    start_munge
    wait_tcp slurmdbd 6819 120
    ensure_cluster_and_accounts
    log "starting slurmctld"
    exec runuser -u slurm -- /usr/sbin/slurmctld -D -f /etc/slurm/slurm.conf
}

run_compute() {
    prepare_slurm_dirs
    start_munge
    wait_tcp slurmctld 6817 120
    log "starting slurmd on $(hostname)"
    exec /usr/sbin/slurmd -D -f /etc/slurm/slurm.conf
}

install_login_credentials() {
    local src=/opt/fixture-ssh
    [[ -f "${src}/ssh_host_ed25519_key" ]] || fail "missing ${src}/ssh_host_ed25519_key; run manage.py up"
    [[ -f "${src}/authorized_keys" ]] || fail "missing ${src}/authorized_keys; run manage.py up"

    install -m 0600 -o root -g root "${src}/ssh_host_ed25519_key" /etc/ssh/ssh_host_ed25519_key
    install -m 0644 -o root -g root "${src}/ssh_host_ed25519_key.pub" /etc/ssh/ssh_host_ed25519_key.pub
    rm -f /etc/ssh/ssh_host_rsa_key /etc/ssh/ssh_host_ecdsa_key /etc/ssh/ssh_host_ed25519_key_old

    install -d -m 0700 -o pytask -g pytask /home/pytask/.ssh
    install -m 0600 -o pytask -g pytask "${src}/authorized_keys" /home/pytask/.ssh/authorized_keys
    install -d -m 0700 -o root -g root /root/.ssh
    install -m 0600 -o root -g root "${src}/authorized_keys" /root/.ssh/authorized_keys
    install -d -m 0755 -o root -g root /run/sshd
}

run_login() {
    prepare_slurm_dirs
    start_munge
    install_login_credentials
    wait_tcp slurmctld 6817 120
    log "starting sshd on port 22"
    exec /usr/sbin/sshd -D -e -f /etc/ssh/sshd_config.fixture
}

case "$role" in
    db) run_db ;;
    slurmdbd) run_slurmdbd ;;
    slurmctld) run_slurmctld ;;
    compute) run_compute ;;
    login) run_login ;;
    *) fail "unknown SLURM_ROLE=${role}" ;;
esac
