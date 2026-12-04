SET NOCOUNT ON;
EXEC sys.sp_cdc_enable_db;

CREATE TABLE utf8_keys (
    id VARCHAR(200) COLLATE Latin1_General_100_BIN2_UTF8,
    seq INT,
    v INT,
    PRIMARY KEY (id, seq)
);
CREATE TABLE utf16_keys (
    id NVARCHAR(40) COLLATE Latin1_General_100_BIN2 PRIMARY KEY
);
EXEC sys.sp_cdc_enable_table
    @source_schema = 'dbo', @source_name = 'utf8_keys', @role_name = NULL;
EXEC sys.sp_cdc_enable_table
    @source_schema = 'dbo', @source_name = 'utf16_keys', @role_name = NULL;

-- U+E000 sorts before U+10000 in UTF-8, but after it in UTF-16.
-- Duplicate prefixes exercise both equality and range cursor predicates.
INSERT INTO utf8_keys VALUES
    (REPLICATE('a', 80), 1, 1),
    (REPLICATE('a', 80), 2, 2),
    (NCHAR(57344), 1, 3),
    (NCHAR(57344), 2, 4),
    (CONVERT(NVARCHAR(2), 0x00D800DC), 1, 5),
    (CONVERT(NVARCHAR(2), 0x00D800DC), 2, 6);
