CREATE   PROCEDURE control_schema.commit_batch
    @batch_id varchar(80),
    @high_watermark datetime2(3),
    @expected_tables int
AS
BEGIN
    UPDATE source_config
    SET last_success=@high_watermark
    FROM control_schema.source_config c
    JOIN control_schema.extract_runs r 
    ON r.table_name=c.table_name
    WHERE r.batch_id=@batch_id
        AND (c.last_success IS NULL OR c.last_success<=@high_watermark);
END;

GO