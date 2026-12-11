CREATE TABLE [dbo].[watermark_control] (
    [SourceTableName] VARCHAR (128) NULL,
    [LastWatermark]   DATETIME2 (6) NULL
);


GO