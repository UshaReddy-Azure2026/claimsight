-- Lets the Data Factory managed identity read members and move the watermark.
-- Run with: sqlcmd ... -v AdfName="adf-claimsight-<env>-2026"
IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = '$(AdfName)')
    CREATE USER [$(AdfName)] FROM EXTERNAL PROVIDER;
GO
ALTER ROLE db_datareader ADD MEMBER [$(AdfName)];
GRANT EXECUTE ON SCHEMA::etl TO [$(AdfName)];
GRANT UPDATE ON etl.watermark TO [$(AdfName)];
GO
