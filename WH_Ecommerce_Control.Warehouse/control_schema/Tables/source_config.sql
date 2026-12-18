CREATE TABLE [control_schema].[source_config] (
    [table_name]       VARCHAR (100) NOT NULL,
    [load_mode]        VARCHAR (20)  NOT NULL,
    [watermark_column] VARCHAR (100) NOT NULL,
    [last_success]     DATETIME2 (3) NULL,
    [is_active]        BIT           NULL
);


GO