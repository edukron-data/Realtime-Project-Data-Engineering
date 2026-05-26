-- Metadata for ADF pipeline watermarks
CREATE SCHEMA meta;
GO

CREATE TABLE meta.pipeline_watermark (
    pipeline_name       NVARCHAR(200) NOT NULL PRIMARY KEY,
    last_success_ts     DATETIME2(3)  NOT NULL,
    rows_processed      BIGINT        NULL,
    updated_at          DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

CREATE OR ALTER PROCEDURE meta.usp_update_pipeline_watermark
    @pipeline_name   NVARCHAR(200),
    @last_success_ts DATETIME2(3),
    @rows_processed  BIGINT = NULL
AS
BEGIN
    SET NOCOUNT ON;
    MERGE meta.pipeline_watermark AS t
    USING (SELECT @pipeline_name AS pipeline_name) AS s
    ON t.pipeline_name = s.pipeline_name
    WHEN MATCHED THEN
        UPDATE SET last_success_ts = @last_success_ts,
                   rows_processed  = COALESCE(@rows_processed, t.rows_processed),
                   updated_at      = SYSUTCDATETIME()
    WHEN NOT MATCHED THEN
        INSERT (pipeline_name, last_success_ts, rows_processed)
        VALUES (@pipeline_name, @last_success_ts, @rows_processed);
END;
GO
