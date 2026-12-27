CREATE OR REFRESH STREAMING TABLE retail_bronze
COMMENT 'Raw retail sales orders ingested from CSV files'
AS
SELECT *
FROM STREAM read_files(
    '/Volumes/workspace/default/retail_landing/',
    format => 'csv',
    header => 'true',
    inferColumnTypes => 'true',
    schemaEvolutionMode => 'addNewColumns'
);