-- Creates a least-privilege SQL login for Fabric pipeline/gateway access to Tesca_ProjOLTP.
-- Run once, as the DBA admin login. Do NOT use the admin credential for day-to-day pipeline access.
-- Password is supplied via sqlcmd variable so it is never hardcoded in this file.
:setvar ReaderPassword "REPLACE_ME_AT_RUNTIME"

USE master;
GO
IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = 'svc_tesca_fabric_reader')
BEGIN
    CREATE LOGIN svc_tesca_fabric_reader WITH PASSWORD = '$(ReaderPassword)', CHECK_POLICY = ON;
END
GO

USE Tesca_ProjOLTP;
GO
IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = 'svc_tesca_fabric_reader')
BEGIN
    CREATE USER svc_tesca_fabric_reader FOR LOGIN svc_tesca_fabric_reader;
END
GO
ALTER ROLE db_datareader ADD MEMBER svc_tesca_fabric_reader;
GO
