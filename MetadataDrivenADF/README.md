# MetadataDrivenADF
Development of a Metadata-Driven Azure Data Factory (ADF) Pipeline with Source-to-Sink Routing and Logging
----------
### **Background**
The objective is to build a metadata-driven ADF pipeline to process files received via SFTP or API endpoints and route them to Azure Blob Storage or Azure SQL Database. This pipeline must dynamically route files based on metadata rules (initially file type) and log each run in detail to enable traceability and diagnostics.

<img width="438" alt="image" src="https://github.com/user-attachments/assets/c358be5a-8037-4afd-b512-39d7740e92ca" />

----------
#### ✅ **1. Metadata-Driven ADF Pipeline**
-   A generic ADF pipeline will be created that:
    -   Reads metadata from a control/configuration table (e.g., Azure SQL DB).
    -   Dynamically determines the **source**, **sink**, **file path**, and **file format** based on metadata.
    -   Supports different file types such as `.csv`, `.txt`, `.json`, and `.zip`.
    -   Handles data ingestion from **SFTP** and **API endpoints**.
    -   Writes ingested data into one of the following sinks:
        -   Azure Blob Storage
        -   Azure SQL Database
        -   Delta Tables (as extension - outside Phase 1)
           
#### ✅ **2. Routing Logic**
-   Routing decisions will be made **based on file type** for now.
-   Initial logic:
    -   `.csv`  → Azure Blob Storage
    -    `.txt` → Azure ADSL Storage
    -   `.json` API data → Azure SQL Database
-   Logic will be parameterized but fixed at design time (not modifiable dynamically during pipeline execution).
    
----------
#### ✅ **3. Confg Table Implementation**

<img width="586" alt="image" src="https://github.com/user-attachments/assets/bb5c448d-9c98-48ce-9f01-0ec5b74ff667" />

```sql
CREATE TABLE [dbo].[PipelineConfig] (
    Id INT IDENTITY(1,1) PRIMARY KEY,
    PipelineName     VARCHAR(100) NOT NULL,     -- ADF pipeline to use
    SourceType       VARCHAR(50) NOT NULL,      -- Blob, AzureSQL, etc.
    SourceConn       VARCHAR(100) NOT NULL,     -- Linked service name
    SourceQuery      VARCHAR(1000),             -- Query or file path for source
    SinkType         VARCHAR(50) NOT NULL,      -- Blob, AzureSQL, etc.
    SinkConn         VARCHAR(100) NOT NULL,     -- Linked service for sink
    SinkTable        VARCHAR(200),              -- Table or folder to write to
    FileFormat       VARCHAR(20) NOT NULL,      -- CSV, JSON, Parquet, etc.
    IsActive         BIT DEFAULT 1,             -- Enable/disable this row
    InsertedOn       DATETIME DEFAULT GETDATE() -- Audit info
);
```

| Column Name   | Description                                                         |
|---------------|---------------------------------------------------------------------|
| PipelineName  | Name of the ADF pipeline (e.g. CopyPipeline)                        |
| SourceType    | Type of source (e.g. AzureSQL, Blob)                                |
| SourceConn    | Linked service name for source                                      |
| SourceQuery   | SQL query or blob file path                                         |
| SinkType      | Type of destination (e.g. Blob, AzureSQL)                           |
| SinkConn      | Linked service for sink                                             |
| SinkTable     | Table name (for AzureSQL) or container/folder path (for Blob)       |
| FileFormat    | Format of the file (CSV, Parquet, etc.)                             |
| IsActive      | Flag to skip/enable rows                                            |
| InsertedOn    | Auto-inserted timestamp for audit                                   |

```sql
-- Example: Azure SQL to Blob
INSERT INTO [dbo].[PipelineConfig] (
    PipelineName, SourceType, SourceConn, SourceQuery,
    SinkType, SinkConn, SinkTable, FileFormat
)
VALUES (
    'CopyPipeline', 'AzureSQL', 'AzureSQLLS', 'SELECT * FROM A',
    'Blob', 'BlobLS', 'container/A', 'CSV'
);

-- Example: Blob to Azure SQL
INSERT INTO [dbo].[PipelineConfig] (
    PipelineName, SourceType, SourceConn, SourceQuery,
    SinkType, SinkConn, SinkTable, FileFormat
)
VALUES (
    'CopyPipeline', 'Blob', 'BlobLS', 'container/B/file.csv',
    'AzureSQL', 'AzureSQLLS', 'TableB', 'CSV'
);
```

----------
#### ✅ **4. Logging Table Implementation**

A logging mechanism will be integrated into the pipeline using a SQL table (`metadatdrivenadfpipeline`) with the following schema:

| Column Name       | Data Type         | Description                          |
|-------------------|-------------------|--------------------------------------|
| RunId             | UNIQUEIDENTIFIER  | Unique ID per run                    |
| PipelineName      | VARCHAR(100)      | Pipeline name                        |
| ActivityName      | VARCHAR(100)      | Activity name                        |
| SourceType        | VARCHAR(50)       | Blob, AzureSQL, etc.                 |
| SourceConn        | VARCHAR(100)      | Linked service name                  |
| SourcePath        | VARCHAR(500)      | File/query path                      |
| FileName          | VARCHAR(255)      | Processed file name                  |
| SinkType          | VARCHAR(50)       | Destination type                     |
| SinkConn          | VARCHAR(100)      | Sink linked service                  |
| SinkPath          | VARCHAR(500)      | Target location                      |
| FileFormat        | VARCHAR(20)       | File type: CSV, JSON, XML            |
| Frequency         | VARCHAR(20)       | Hourly/Daily/etc.                    |
| TimestampField    | VARCHAR(50)       | Last modified tracking field         |
| FileSizeKB        | INT               | File size in KB                      |
| RecordsRead       | INT               | # of records read                    |
| RecordsWritten    | INT               | # of records written                 |
| Status            | VARCHAR(20)       | Success/Failed/Skipped               |
| StartTimeUTC      | DATETIME          | Activity start time                  |
| EndTimeUTC        | DATETIME          | Activity end time                    |
| DurationSeconds   | INT               | Duration in seconds                  |
| ErrorMessage      | VARCHAR(MAX)      | If failed                            |
| InsertedOn        | DATETIME          | Default GETDATE()                    |

"Logging must occur after each pipeline run and be inserted using a stored procedure or in-line SQL within ADF."

API returning JSON data :

<img width="957" alt="image" src="https://github.com/user-attachments/assets/0a4719bc-f087-4631-b387-d065bf04a967" />

<img width="649" alt="image" src="https://github.com/user-attachments/assets/880ddc90-1748-4424-b05c-6e5babe551a0" />
