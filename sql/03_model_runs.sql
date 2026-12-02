USE polymarket;

-- One row per scoring run. Written by spark-jobs/, read by dashboard/.
CREATE TABLE IF NOT EXISTS model_runs (
  run_id          CHAR(36)      NOT NULL,   -- uuid4; also the directory name under MODEL_DIR / FEATURES_DIR
  started_at      DATETIME(3)   NOT NULL,   -- UTC
  finished_at     DATETIME(3)   NULL,       -- UTC; NULL while running
  status          VARCHAR(16)   NOT NULL,   -- running | succeeded | failed
  engine          VARCHAR(16)   NOT NULL,   -- spark-local | spark-yarn | pandas
  spark_app_id    VARCHAR(64)   NULL,       -- spark.sparkContext.applicationId, e.g. application_1732000000000_0001
  window_minutes  INT           NOT NULL,
  hours_scored    DOUBLE        NOT NULL,
  period_start    DATETIME(3)   NULL,       -- UTC, start of the scored period
  period_end      DATETIME(3)   NULL,       -- UTC, end of the scored period (exclusive)
  k               INT           NULL,       -- clusters in the final model
  k_source        VARCHAR(8)    NULL,       -- elbow | fixed
  elbow           JSON          NULL,       -- [{"k": 2, "cost": 1234.5}, ...] in k order
  cluster_shares  JSON          NULL,       -- [0.61, 0.22, ...]; index = cluster id
  threshold       DOUBLE        NOT NULL,
  markets_scored  INT           NULL,
  windows_scored  INT           NULL,
  windows_flagged INT           NULL,
  model_path      VARCHAR(255)  NULL,       -- e.g. hdfs:///polymarket/models/<run_id>
  features_path   VARCHAR(255)  NULL,       -- e.g. hdfs:///polymarket/features/<run_id>
  error           TEXT          NULL,       -- set when status = failed
  PRIMARY KEY (run_id),
  KEY idx_model_runs_started (started_at),
  CONSTRAINT chk_model_runs_status CHECK (status IN ('running', 'succeeded', 'failed')),
  CONSTRAINT chk_model_runs_engine CHECK (engine IN ('spark-local', 'spark-yarn', 'pandas'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
