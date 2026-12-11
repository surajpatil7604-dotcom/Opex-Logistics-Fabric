CREATE PROCEDURE dbo.usp_UpdateFuelWatermark
    @SourceTableName VARCHAR(128),
    @NewWatermark DATETIME2(6)
AS
BEGIN
    UPDATE dbo.watermark_control
    SET LastWatermark = @NewWatermark
    WHERE SourceTableName = @SourceTableName
      AND LastWatermark < @NewWatermark;
END;

GO