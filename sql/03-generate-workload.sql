USE cdc_demo;
GO

IF OBJECT_ID(N'Sales.CdcWorkloadState', N'U') IS NULL
BEGIN
    CREATE TABLE Sales.CdcWorkloadState
    (
        Id INT NOT NULL CONSTRAINT PK_CdcWorkloadState PRIMARY KEY,
        LastCustomerNumber INT NOT NULL
    );

    INSERT INTO Sales.CdcWorkloadState (Id, LastCustomerNumber)
    VALUES (1, 2000);
END
GO

PRINT N'Starting continuous CDC workload. Press Ctrl+C or stop the cdc-workload service to end it.';
GO

WHILE 1 = 1
BEGIN
    DECLARE @nextCustomerNumber INT;
    DECLARE @city NVARCHAR(100) =
        CHOOSE(ABS(CHECKSUM(NEWID())) % 6 + 1, N'Atlanta', N'Boston', N'Chicago', N'Denver', N'Seattle', N'Tampa');
    DECLARE @tier NVARCHAR(40) =
        CHOOSE(ABS(CHECKSUM(NEWID())) % 5 + 1, N'Bronze', N'Silver', N'Gold', N'Platinum', N'Diamond');

    BEGIN TRY
        BEGIN TRANSACTION;

        UPDATE Sales.Customers
        SET
            City = @city,
            LoyaltyTier = @tier,
            UpdatedAt = SYSUTCDATETIME()
        WHERE CustomerId =
        (
            SELECT TOP (1) CustomerId
            FROM Sales.Customers
            ORDER BY NEWID()
        );

        UPDATE Sales.CdcWorkloadState
        SET LastCustomerNumber = LastCustomerNumber + 1
        WHERE Id = 1;

        SELECT @nextCustomerNumber = LastCustomerNumber
        FROM Sales.CdcWorkloadState
        WHERE Id = 1;

        INSERT INTO Sales.Customers (CustomerCode, FullName, Email, City, LoyaltyTier)
        VALUES
        (
            CONCAT(N'CUST-AUTO-', @nextCustomerNumber),
            CONCAT(N'Generated Customer ', @nextCustomerNumber),
            CONCAT(N'generated.', @nextCustomerNumber, N'@example.test'),
            CHOOSE(ABS(CHECKSUM(NEWID())) % 6 + 1, N'Austin', N'Charlotte', N'Detroit', N'Miami', N'Phoenix', N'Portland'),
            CHOOSE(ABS(CHECKSUM(NEWID())) % 5 + 1, N'Bronze', N'Silver', N'Gold', N'Platinum', N'Diamond')
        );

        IF
        (
            SELECT COUNT(*)
            FROM Sales.Customers
            WHERE CustomerCode LIKE N'CUST-AUTO-%'
        ) > 8
        BEGIN
            DELETE FROM Sales.Customers
            WHERE CustomerId =
            (
                SELECT TOP (1) CustomerId
                FROM Sales.Customers
                WHERE CustomerCode LIKE N'CUST-AUTO-%'
                ORDER BY NEWID()
            );
        END;

        COMMIT TRANSACTION;

        PRINT CONCAT(N'CDC workload cycle completed at ', CONVERT(NVARCHAR(33), SYSUTCDATETIME(), 126));
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0
        BEGIN
            ROLLBACK TRANSACTION;
        END;

        PRINT CONCAT(N'CDC workload cycle failed: ', ERROR_MESSAGE());
    END CATCH;

    WAITFOR DELAY '00:00:05';
END;
GO
