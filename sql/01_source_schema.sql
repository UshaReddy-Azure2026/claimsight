-- Source system: member records + the watermark table ADF uses for incremental loads.
-- Safe to run more than once.
IF SCHEMA_ID('etl') IS NULL EXEC('CREATE SCHEMA etl');
GO

IF OBJECT_ID('dbo.members') IS NULL
CREATE TABLE dbo.members (
    member_id     varchar(20)    NOT NULL CONSTRAINT pk_members PRIMARY KEY,
    first_name    nvarchar(100)  NOT NULL,
    last_name     nvarchar(100)  NOT NULL,
    date_of_birth date           NOT NULL,
    gender        char(1)        NULL,
    address_line  nvarchar(200)  NULL,
    city          nvarchar(100)  NULL,
    state         char(2)        NULL,
    zip           varchar(10)    NULL,
    plan_code     varchar(20)    NOT NULL,
    modified_at   datetime2(3)   NOT NULL CONSTRAINT df_members_modified DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID('etl.watermark') IS NULL
CREATE TABLE etl.watermark (
    table_name sysname      NOT NULL CONSTRAINT pk_watermark PRIMARY KEY,
    last_value varchar(30)  NOT NULL,
    updated_at datetime2(3) NOT NULL CONSTRAINT df_watermark_updated DEFAULT SYSUTCDATETIME()
);
GO

IF NOT EXISTS (SELECT 1 FROM etl.watermark WHERE table_name = 'dbo.members')
    INSERT etl.watermark (table_name, last_value) VALUES ('dbo.members', '1900-01-01T00:00:00');
GO

CREATE OR ALTER PROCEDURE etl.usp_update_watermark
    @table_name sysname,
    @new_value  varchar(30)
AS
BEGIN
    SET NOCOUNT ON;
    IF @new_value IS NULL OR @new_value = '' RETURN;  -- nothing new: keep the old watermark
    UPDATE etl.watermark
       SET last_value = @new_value, updated_at = SYSUTCDATETIME()
     WHERE table_name = @table_name;
END
GO
