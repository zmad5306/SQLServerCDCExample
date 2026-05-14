USE cdc_demo;
GO

UPDATE Sales.Customers
SET
    City = N'Baltimore',
    LoyaltyTier = N'Diamond',
    UpdatedAt = SYSUTCDATETIME()
WHERE CustomerCode = N'CUST-1002';

INSERT INTO Sales.Customers (CustomerCode, FullName, Email, City, LoyaltyTier)
VALUES (N'CUST-1004', N'Dorothy Vaughan', N'dorothy@example.test', N'Newport News', N'Gold');

DELETE FROM Sales.Customers
WHERE CustomerCode = N'CUST-1003';
GO
