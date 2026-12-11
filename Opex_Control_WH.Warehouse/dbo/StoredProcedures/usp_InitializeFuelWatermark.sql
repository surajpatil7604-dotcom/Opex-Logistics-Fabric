CREATE PROCEDURE dbo.usp_InitializeFuelWatermark
    @SourceTableName VARCHAR(128)
AS
BEGIN
    IF NOT EXISTS
    (
        SELECT 1
        FROM dbo.watermark_control
        WHERE SourceTableName = @SourceTableName
    )
    BEGIN
        INSERT INTO dbo.watermark_control
            (SourceTableName, LastWatermark)
        VALUES
            (@SourceTableName, '1900-01-01');
    END;
END;

GO