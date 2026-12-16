SET NOCOUNT ON;

EXEC sys.sp_cdc_enable_db;

CREATE TABLE mid_tx (id INT PRIMARY KEY, ver INT NOT NULL);

INSERT INTO mid_tx (id, ver)
SELECT TOP (10000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), 0
FROM sys.all_objects a CROSS JOIN sys.all_objects b;

EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 'mid_tx', @role_name = NULL;
