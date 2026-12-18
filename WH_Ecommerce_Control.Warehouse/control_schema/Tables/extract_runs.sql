CREATE TABLE [control_schema].[extract_runs] (
    [batch_id]    VARCHAR (80) NOT NULL,
    [table_name]  VARCHAR (30) NOT NULL,
    [read_rows]   BIGINT       NOT NULL,
    [copied_rows] BIGINT       NOT NULL
);


GO