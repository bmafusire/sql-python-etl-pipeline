-- ============================================================================
-- Enterprise Operational Data Mart & ETL Stored Procedures (SQL Server / T-SQL)
-- ============================================================================

CREATE SCHEMA dw;
GO

-- 1. Staging Table for Raw Ingestion
CREATE TABLE dw.stg_transactions (
    transaction_id      VARCHAR(50)     NOT NULL,
    branch_code         VARCHAR(20)     NOT NULL,
    category_name       VARCHAR(100)    NOT NULL,
    amount_zar          DECIMAL(18, 2)  NOT NULL,
    transaction_ts      DATETIME2       NOT NULL,
    ingestion_batch_id  UNIQUEIDENTIFIER NOT NULL,
    loaded_at           DATETIME2       DEFAULT SYSUTCDATETIME()
);
GO

-- 2. Dimension Table: Branch Locations
CREATE TABLE dw.dim_branch (
    branch_key          INT IDENTITY(1,1) PRIMARY KEY,
    branch_code         VARCHAR(20)     NOT NULL UNIQUE,
    branch_name         VARCHAR(100)    NOT NULL,
    region              VARCHAR(50)     NOT NULL,
    is_active           BIT             DEFAULT 1
);
GO

-- 3. Fact Table: Operational Transactions
CREATE TABLE dw.fact_transactions (
    fact_id             BIGINT IDENTITY(1,1) PRIMARY KEY,
    transaction_id      VARCHAR(50)     NOT NULL UNIQUE,
    branch_key          INT             NOT NULL FOREIGN KEY REFERENCES dw.dim_branch(branch_key),
    category_name       VARCHAR(100)    NOT NULL,
    amount_zar          DECIMAL(18, 2)  NOT NULL,
    transaction_date    DATE            NOT NULL,
    transaction_ts      DATETIME2       NOT NULL,
    updated_at          DATETIME2       DEFAULT SYSUTCDATETIME()
);
GO

CREATE NONCLUSTERED INDEX IX_fact_transactions_date_branch
ON dw.fact_transactions (transaction_date, branch_key)
INCLUDE (amount_zar, category_name);
GO

-- 4. ETL Audit Log Table
CREATE TABLE dw.etl_audit_log (
    audit_id            INT IDENTITY(1,1) PRIMARY KEY,
    batch_id            UNIQUEIDENTIFIER NOT NULL,
    pipeline_name       VARCHAR(100)    NOT NULL,
    rows_extracted      INT             NOT NULL,
    rows_loaded         INT             NOT NULL,
    status              VARCHAR(20)     NOT NULL,
    error_message       NVARCHAR(MAX)   NULL,
    started_at          DATETIME2       NOT NULL,
    completed_at        DATETIME2       DEFAULT SYSUTCDATETIME()
);
GO

-- 5. Upsert Stored Procedure (Merge Staging into Fact Table)
CREATE OR ALTER PROCEDURE dw.usp_merge_transactions
    @BatchId UNIQUEIDENTIFIER
AS
BEGIN
    SET NOCOUNT ON;
    BEGIN TRY
        BEGIN TRANSACTION;

        MERGE dw.fact_transactions AS target
        USING (
            SELECT
                s.transaction_id,
                b.branch_key,
                s.category_name,
                s.amount_zar,
                CAST(s.transaction_ts AS DATE) AS transaction_date,
                s.transaction_ts
            FROM dw.stg_transactions s
            INNER JOIN dw.dim_branch b ON s.branch_code = b.branch_code
            WHERE s.ingestion_batch_id = @BatchId
        ) AS source
        ON target.transaction_id = source.transaction_id
        WHEN MATCHED THEN
            UPDATE SET
                target.branch_key       = source.branch_key,
                target.category_name    = source.category_name,
                target.amount_zar       = source.amount_zar,
                target.transaction_ts   = source.transaction_ts,
                target.updated_at       = SYSUTCDATETIME()
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (transaction_id, branch_key, category_name, amount_zar, transaction_date, transaction_ts)
            VALUES (source.transaction_id, source.branch_key, source.category_name, source.amount_zar, source.transaction_date, source.transaction_ts);

        DELETE FROM dw.stg_transactions WHERE ingestion_batch_id = @BatchId;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH
END;
GO
