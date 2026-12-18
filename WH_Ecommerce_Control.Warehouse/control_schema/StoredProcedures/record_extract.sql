CREATE   PROCEDURE control_schema.record_extract
    @batch_id varchar(80),
    @table_name varchar(30),
    @copied_rows bigint,
    @read_rows bigint
AS
BEGIN
    INSERT INTO control_schema.extract_runs(batch_id,table_name,read_rows, copied_rows)
        VALUES(@batch_id,@table_name,@read_rows, @copied_rows);
END;

GO