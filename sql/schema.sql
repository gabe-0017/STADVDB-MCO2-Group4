-- =====================================================
-- STADVDB MCO2 - schema (run the SAME script on all 3 nodes)
--
-- trans            : the data table (6 columns from financedata.trans)
-- trans_version    : replication metadata, 1 row per changed trans row
--                    (rows never changed since loading have no entry = version 0)
-- replication_log  : outbox - every local write waiting to be / already copied to another node
-- applied_log      : inbox  - every replicated write this node has received (makes retries safe)
-- =====================================================

CREATE DATABASE IF NOT EXISTS mco2;
USE mco2;

DROP TABLE IF EXISTS applied_log;
DROP TABLE IF EXISTS replication_log;
DROP TABLE IF EXISTS trans_version;
DROP TABLE IF EXISTS trans;

CREATE TABLE trans (
  trans_id    INT           NOT NULL,
  account_id  INT           NOT NULL,
  trans_date  DATE          NOT NULL,   -- partition key: year < 1997 -> Node 2, year >= 1997 -> Node 3
  type        VARCHAR(20)   NOT NULL,   -- Credit / Debit (Withdrawal)
  amount      DECIMAL(12,2) NOT NULL,
  balance     DECIMAL(12,2) NOT NULL,
  PRIMARY KEY (trans_id),
  KEY idx_trans_date (trans_date),
  KEY idx_account (account_id)
) ENGINE=InnoDB;

CREATE TABLE trans_version (
  trans_id    INT      NOT NULL,
  version     BIGINT   NOT NULL,          -- hybrid timestamp (ms) of the last write that won
  origin_node TINYINT  NOT NULL,          -- node where that write happened
  deleted     TINYINT  NOT NULL DEFAULT 0, -- 1 = tombstone (row was deleted)
  PRIMARY KEY (trans_id)
) ENGINE=InnoDB;

CREATE TABLE replication_log (
  log_id      BIGINT       NOT NULL AUTO_INCREMENT,
  txn_id      CHAR(36)     NOT NULL,      -- global id of the write (same id on every target)
  target_node TINYINT      NOT NULL,
  op          ENUM('INSERT','UPDATE','DELETE') NOT NULL,
  trans_id    INT          NOT NULL,
  payload     JSON         NULL,          -- full row after the write (NULL for DELETE)
  version     BIGINT       NOT NULL,
  status      ENUM('PENDING','DONE') NOT NULL DEFAULT 'PENDING',
  attempts    INT          NOT NULL DEFAULT 0,
  last_error  VARCHAR(255) NULL,
  created_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  done_at     DATETIME(3)  NULL,
  PRIMARY KEY (log_id),
  KEY idx_target_status (target_node, status, log_id)
) ENGINE=InnoDB;

CREATE TABLE applied_log (
  txn_id      CHAR(36)     NOT NULL,
  origin_node TINYINT      NOT NULL,
  op          ENUM('INSERT','UPDATE','DELETE') NOT NULL,
  trans_id    INT          NOT NULL,
  version     BIGINT       NOT NULL,
  result      ENUM('APPLIED','SKIPPED_OLDER') NOT NULL,
  applied_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (txn_id)
) ENGINE=InnoDB;
