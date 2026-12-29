CREATE DATABASE IF NOT EXISTS slurm_acct_db;
CREATE USER IF NOT EXISTS 'slurm'@'%' IDENTIFIED BY 'fixture-db-password-not-a-secret';
ALTER USER 'slurm'@'%' IDENTIFIED BY 'fixture-db-password-not-a-secret';
GRANT ALL PRIVILEGES ON slurm_acct_db.* TO 'slurm'@'%';
FLUSH PRIVILEGES;
