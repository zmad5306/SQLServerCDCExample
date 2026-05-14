IF DB_ID(N'cdc_demo') IS NULL
BEGIN
    CREATE DATABASE cdc_demo;
END
GO

USE cdc_demo;
GO

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'Sales')
BEGIN
    EXEC(N'CREATE SCHEMA Sales');
END
GO

IF OBJECT_ID(N'Sales.Customers', N'U') IS NULL
BEGIN
    CREATE TABLE Sales.Customers
    (
        CustomerId INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Customers PRIMARY KEY,
        CustomerCode NVARCHAR(32) NOT NULL CONSTRAINT UQ_Customers_CustomerCode UNIQUE,
        FullName NVARCHAR(200) NOT NULL,
        Email NVARCHAR(320) NOT NULL,
        City NVARCHAR(100) NOT NULL,
        LoyaltyTier NVARCHAR(40) NOT NULL,
        UpdatedAt DATETIME2(3) NOT NULL CONSTRAINT DF_Customers_UpdatedAt DEFAULT SYSUTCDATETIME()
    );
END
GO

IF NOT EXISTS (SELECT 1 FROM Sales.Customers)
BEGIN
    INSERT INTO Sales.Customers (CustomerCode, FullName, Email, City, LoyaltyTier)
    VALUES
        (N'CUST-1001', N'Ada Lovelace', N'ada@example.test', N'London', N'Gold'),
        (N'CUST-1002', N'Grace Hopper', N'grace@example.test', N'New York', N'Platinum'),
        (N'CUST-1003', N'Katherine Johnson', N'katherine@example.test', N'Hampton', N'Silver');
END
GO

IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = N'cdc_demo' AND is_cdc_enabled = 1)
BEGIN
    EXEC sys.sp_cdc_enable_db;
END
GO

IF NOT EXISTS (SELECT 1 FROM cdc.change_tables WHERE source_object_id = OBJECT_ID(N'Sales.Customers'))
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema = N'Sales',
        @source_name = N'Customers',
        @role_name = NULL,
        @supports_net_changes = 0;
END
GO

BEGIN TRY
    EXEC sys.sp_cdc_start_job @job_type = N'capture';
END TRY
BEGIN CATCH
    PRINT CONCAT(N'CDC capture job start skipped: ', ERROR_MESSAGE());
END CATCH;
GO
