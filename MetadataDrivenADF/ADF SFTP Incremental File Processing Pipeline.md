# ADF SFTP Incremental File Processing Pipeline

## Overview

This Azure Data Factory (ADF) solution provides a robust and configurable framework for incrementally processing files from an SFTP source. It identifies new files based on a configuration table and processed file metadata, copies them to a destination (Azure Data Lake Storage Gen2 / Blob Storage), and logs the operation details.

The solution is designed with a parent-child pipeline structure to handle multiple source folder configurations and facilitate parallel file processing within each source folder.

## Architecture

The solution consists of:

1. **Parent Pipeline (****`SFTP`****):** Orchestrates the overall process by reading configurations and invoking the child pipeline for each active configuration.

1. **Child Pipeline (****`pipeline2`****):** Handles the processing logic for a single source folder configuration, including listing files, filtering new files, copying files in parallel, and logging.

1. **SQL Database Tables:**
  - `dbo.PipelineSourceConfig`: Stores the configuration for different source SFTP folders and their corresponding destination paths.
  - CREATE TABLE dbo.PipelineSourceConfig (
    ConfigId INT IDENTITY(1,1) PRIMARY KEY,
    SourceName VARCHAR(100) NOT NULL,
    SourceFolderPath VARCHAR(500) NOT NULL,
    SinkBasePath VARCHAR(500) NOT NULL,
    IsActive BIT DEFAULT 1 NOT NULL,
    InsertedOn DATETIME2 DEFAULT GETUTCDATE() NOT NULL
);
INSERT INTO dbo.PipelineSourceConfig (SourceName, SourceFolderPath, SinkBasePath, IsActive)
VALUES
('Salesforce_Files', '/home/metadatdrivenadfpipeline/Incoming/salesforce_files', 'metadatadrivenadfpipeline/salesforce', 1),
('CRM Files', '/home/metadatdrivenadfpipeline/Incoming/crm_files', 'metadatadrivenadfpipeline/crm', 1);

  - `dbo.ProcessedFilesMetadata`: Acts as a watermark table, storing the names (including relative paths) of files that have been successfully processed to prevent reprocessing.
  - CREATE TABLE dbo.ProcessedFilesMetadata (
    Id INT IDENTITY(1,1) PRIMARY KEY,
    FileName NVARCHAR(1024) NOT NULL,
    InsertedOn DATETIME DEFAULT GETUTCDATE()
);

  - `dbo.PipelineLog`: Stores detailed operational logs for each file copy attempt (success or failure), including timestamps, duration, records processed, errors, etc.
  - CREATE TABLE dbo.PipelineLog (
    LogId            INT IDENTITY(1,1) PRIMARY KEY,
    ActivityName     NVARCHAR(100),
    DurationSeconds  INT,
    EndTimeUTC       DATETIME,
    ErrorMessage     NVARCHAR(MAX),
    FileFormat       NVARCHAR(10),
    FileName         NVARCHAR(255),
    FileSizeKB       INT,
    Frequency        NVARCHAR(50),
    PipelineName     NVARCHAR(255),
    RecordsRead      INT,
    RecordsWritten   INT,
    RunId            UNIQUEIDENTIFIER,
    SinkConn         NVARCHAR(100),
    SinkPath         NVARCHAR(4000),
    SinkType         NVARCHAR(50),
    SourceConn       NVARCHAR(100),
    SourcePath       NVARCHAR(4000),
    SourceType       NVARCHAR(50),
    StartTimeUTC     DATETIME,
    Status           NVARCHAR(50),
    TimestampField   NVARCHAR(100),
    InsertedOn       DATETIME DEFAULT GETUTCDATE()
);

  - `dbo.usp_InsertPipelineLog`: Stored procedure used to insert records into the `PipelineLog` table.
  - CREATE PROCEDURE [dbo].[usp_InsertPipelineLog]
    @ActivityName       NVARCHAR(100),
    @DurationSeconds    INT,
    @EndTimeUTC         DATETIME,
    @ErrorMessage       NVARCHAR(MAX),
    @FileFormat         NVARCHAR(10),
    @FileName           NVARCHAR(255),
    @FileSizeKB         INT,
    @Frequency          NVARCHAR(50),
    @PipelineName       NVARCHAR(255),
    @RecordsRead        INT,
    @RecordsWritten     INT,
    @RunId              UNIQUEIDENTIFIER,
    @SinkConn           NVARCHAR(100),
    @SinkPath           NVARCHAR(4000),
    @SinkType           NVARCHAR(50),
    @SourceConn         NVARCHAR(100),
    @SourcePath         NVARCHAR(4000),
    @SourceType         NVARCHAR(50),
    @StartTimeUTC       DATETIME,
    @Status             NVARCHAR(50),
    @TimestampField     NVARCHAR(100)
AS
BEGIN
    SET NOCOUNT ON;

    INSERT INTO dbo.PipelineLog (
        ActivityName,
        DurationSeconds,
        EndTimeUTC,
        ErrorMessage,
        FileFormat,
        FileName,
        FileSizeKB,
        Frequency,
        PipelineName,
        RecordsRead,
        RecordsWritten,
        RunId,
        SinkConn,
        SinkPath,
        SinkType,
        SourceConn,
        SourcePath,
        SourceType,
        StartTimeUTC,
        Status,
        TimestampField,
        InsertedOn
    )
    VALUES (
        @ActivityName,
        @DurationSeconds,
        @EndTimeUTC,
        @ErrorMessage,
        @FileFormat,
        @FileName,
        @FileSizeKB,
        @Frequency,
        @PipelineName,
        @RecordsRead,
        @RecordsWritten,
        @RunId,
        @SinkConn,
        @SinkPath,
        @SinkType,
        @SourceConn,
        @SourcePath,
        @SourceType,
        @StartTimeUTC,
        @Status,
        @TimestampField,
        GETUTCDATE()
    );
END;


## Pipeline Workflow

### Parent Pipeline (`SFTP`)

1. **Lookup Source Configurations (****`Lookup1`****):** Reads all active configurations (where `IsActive = 1`) from the `dbo.PipelineSourceConfig` table, retrieving the `SourceName`, `SourceFolderPath`, and `SinkBasePath` for each.

1. **Iterate Through Configurations (****`ForEach2`****):** Loops through each configuration row returned by `Lookup1`. **Note:** This loop is configured to run **sequentially** (`isSequential: true`), processing one source folder configuration at a time.

1. **Execute Child Pipeline (****`Execute Pipeline1`****):** For each configuration, this activity calls the child pipeline (`pipeline2`), passing the specific `SourceFolderPath` and `SinkBasePath` as parameters. It waits for the child pipeline to complete before starting the next iteration.

### Child Pipeline (`pipeline2`)

*(Receives **`SourceFolderPath`** and **`SinkBasePath`** parameters from the parent)*

1. **Lookup Processed Files (****`GetExistingFilesLookup`****):** Queries the `dbo.ProcessedFilesMetadata` table to retrieve the list of all previously processed filenames (expected to be full relative paths).

1. **Set Processed Filenames Variable (****`SetLookupFilenames`****):** Stores the list of processed filenames into an array variable (`lookupFilenamesArray`).

1. **List Source Files (****`GetSFTPMetadata`****):** Lists files within the `SourceFolderPath` received as a parameter. **Note:** The activity settings show `recursive: true`. This implies it will list files in subfolders within the `SourceFolderPath`. The output `item().name` should contain the relative path from `SourceFolderPath`.

1. **Filter New Files (****`FilterNewFiles`****):** Compares the list of files from `GetSFTPMetadata` against the `lookupFilenamesArray`. It filters out files whose names (relative paths) are already present in the array. **Note:** The filter condition `@not(contains(variables(\'lookupFilenamesArray\'), item().name))` assumes `item().name` directly provides the correct relative path matching the format stored in `ProcessedFilesMetadata`. This should be validated.

1. **Iterate Through New Files (****`ForEach1`****):** Loops through each new file identified by the Filter activity. This loop is configured for **parallel execution** (`isSequential: false`, `batchCount: 10`), allowing multiple files to be processed concurrently.
  - **Set Start Time (****`Set variable1`****):** Records the start time for processing the current file into the `LoopStartTime` variable.
    - **Copy File (****`CopySingleFile`****):**
      - Copies the current file (`item().name`) from the SFTP source (`SourceFolderPath`) to the destination (`SinkBasePath`).
      - The source dataset (`DS_SFTP_CSV`) is parameterized to accept the `SourceFolderPath` and the relative `FileName` (`item().name`).
      - The sink dataset (`DS_SFTP_SINK_CSV`) is parameterized for the `SinkBasePath` and `SinkFileName` (`item().name`).
      - **Note:** The sink uses `copyBehavior: FlattenHierarchy`, meaning the source subfolder structure (if any, due to recursion) is **not** replicated in the destination; all files are copied directly under the `SinkBasePath`.
    - **On Success Path:**
      - **Set End Time (****`Set variable2`****):** Records the successful completion time into `LoopEndTimeSuccess`.
      - **Log Operation (****`Stored procedure1`****):** Executes the `[dbo].[usp_InsertPipelineLog]` stored procedure, passing detailed operational metrics (run ID, pipeline name, activity name, file details, start/end times, duration, status='Success', etc.) to be inserted into the `dbo.PipelineLog` table. **Note:** The `FileName` parameter passed uses `@item().name`. This should ideally be updated to pass the full relative path (e.g., `@concat(pipeline().parameters.SourceFolderPath, \'/\', item().name)`) for consistent logging.
      - **MISSING STEP:** There is **no activity** included in the provided JSON to insert the successfully processed filename (relative path) into the **`dbo.ProcessedFilesMetadata`** table. This is essential for the incremental logic to work correctly on subsequent runs.
    - **On Failure Path:** (Assumed based on design, but not fully detailed in provided JSON snippet)
      - Set `LoopEndTimeFailure` variable.
      - Execute `[dbo].[usp_InsertPipelineLog]` stored procedure, passing relevant details including status='Failed' and the error message (`@activity(\'CopySingleFile\').Error.Message`).

## Configuration

1. **`dbo.PipelineSourceConfig`**** Table:** Populate this table with the SFTP source folders to monitor and their corresponding destination base paths.

1. **`dbo.ProcessedFilesMetadata`**** Table:** This table is automatically populated by the pipeline (once the missing step is added). It stores successfully processed filenames (relative paths).

1. **`dbo.PipelineLog`**** Table & ****`dbo.usp_InsertPipelineLog`**** SP:** Ensure the log table and stored procedure are created in the target SQL database as per previous scripts.

1. **ADF Linked Services:** Configure Linked Services for SFTP, Azure SQL Database, and the destination storage (ADLS Gen2/Blob).

1. **ADF Datasets:** Configure the necessary datasets (SFTP source, Delimited Text sink, Azure SQL DB) ensuring parameterization is correctly set up for folder paths and filenames.

## Key Features

- **Configuration-Driven:** Easily manage which source folders are processed via the `PipelineSourceConfig` table.

- **Incremental Processing:** Uses the `ProcessedFilesMetadata` table as a watermark to process only new files.

- **Parallelism:** Processes multiple files concurrently within each configured source folder for improved performance.

- **Modular Design:** Parent-child pipeline structure separates orchestration from processing logic.

- **Detailed Logging:** Captures comprehensive operational logs in the `PipelineLog` table for monitoring and auditing.

