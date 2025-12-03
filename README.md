# Airflow SFTP Sync Project

This project implements an Apache Airflow DAG that synchronizes files from a source SFTP server to a target SFTP server while preserving the original directory structure.

## Features

- **Unidirectional Sync**: Files are transferred from source to target only
- **Directory Structure Preservation**: Original directory structure is maintained on the target server
- **Idempotent Operations**: Files are only transferred if they don't exist on target or have different sizes
- **No Deletion**: Files deleted from source remain on target server
- **Incremental Sync**: Only new or modified files are transferred

## Architecture

The project uses:
- **Apache Airflow 3.1.3** (official Docker image from [apache/airflow](https://hub.docker.com/r/apache/airflow)) with Celery Executor
- **PostgreSQL 16** as the backend database
- **Redis 7.2** as the Celery message broker
- **Separate containers** for Airflow services (Scheduler, Worker, API Server, DAG Processor, Triggerer)
- **Two SFTP containers** (source and target) for testing
- **FabAuthManager** (Flask AppBuilder Auth Manager) for authentication
- **Modular architecture** with abstract interfaces for extensibility (FileTransferClient, FileTransferService, TransferredFilesTracker)
- **No custom Dockerfile** - uses official Airflow image with dependencies installed via environment variables

## Project Structure

```
airflow-sftp-sync/
├── docker-compose.yaml     # Docker Compose configuration (uses official Airflow image)
├── .env                    # Environment variables (optional)
├── config/
│   └── airflow.cfg        # Airflow configuration file
├── dags/
│   ├── sftp_sync_dag.py   # Main DAG file
│   └── utils/             # Utility modules
│       ├── __init__.py
│       ├── sftp_client.py      # SFTP implementation of FileTransferClient
│       ├── file_transfer.py    # Abstract interface and FileTransferService
│       └── tracker.py          # TransferredFilesTracker for state management
├── plugins/                # Custom plugins (if needed)
├── logs/                   # Airflow logs
├── sftp-source/
│   └── data/              # Source SFTP server data directory
└── sftp-target/
    └── data/              # Target SFTP server data directory
```

**Note**: This project uses the official `apache/airflow:3.1.3` Docker image directly. Python dependencies (paramiko for SFTP) are installed via `_PIP_ADDITIONAL_REQUIREMENTS` environment variable. No custom Dockerfile is required.

## Prerequisites

- Docker and Docker Compose installed
- At least 4GB RAM available
- At least 10GB disk space
- Ports 8080, 2222, 2223 available

## Setup Instructions

### 1. Initial Setup

The project is configured to automatically build and run. Simply execute:

```bash
docker-compose up --build -d
```

This will:
- Pull the official Airflow 3.1.3 image from Docker Hub
- Pull PostgreSQL 16 and Redis 7.2 images
- Install SFTP dependencies (paramiko) via `_PIP_ADDITIONAL_REQUIREMENTS` if configured
- Start two SFTP containers (source and target)
- Initialize Airflow database (PostgreSQL)
- Start all Airflow services (Scheduler, Worker, API Server, DAG Processor, Triggerer)
- Optionally create SFTP connections automatically if `SFTP_SAMPLE_CONNECTION_IMPORT=true` in `.env`

### 2. Access Airflow Web UI

Once the containers are running, access the Airflow web interface at:
- **URL**: http://localhost:8080

#### Authentication (FabAuthManager)

This project uses **FabAuthManager** (Flask AppBuilder Auth Manager) for authentication.

**Default Configuration:**
- Username: `airflow`
- Password: `airflow` (set via `_AIRFLOW_WWW_USER_PASSWORD` environment variable)

**To change the default password**, set the environment variable in `.env` file:
```bash
_AIRFLOW_WWW_USER_PASSWORD=your_password_here
```

**To configure additional users**, you can:
1. Use the Airflow UI: **Admin** → **Security** → **Users**
2. Or use Airflow CLI:
```bash
docker-compose exec airflow-apiserver airflow users create \
  --username newuser \
  --firstname First \
  --lastname Last \
  --role Admin \
  --email user@example.com \
  --password password
```

Available roles:
- `Viewer`: Read-only permissions
- `User`: Viewer permissions + all DAG permissions
- `Op`: User permissions + pools, assets, config, connections, variables
- `Admin`: All permissions
- `Public`: Public access (limited)

See [Airflow Security documentation](https://airflow.apache.org/docs/apache-airflow/stable/security/index.html) for more details.

### 3. Configure SFTP Connections

SFTP connections can be configured automatically or manually:

#### Automatic Setup (Recommended)

To automatically create SFTP connections on startup, create a `.env` file in the project root:

```bash
# Enable automatic connection setup
SFTP_SAMPLE_CONNECTION_IMPORT=true

# Source SFTP connection details
SFTP_SOURCE_HOST=sftp-source
SFTP_SOURCE_PORT=22
SFTP_SOURCE_USERNAME=sftpuser
SFTP_SOURCE_PASSWORD=password

# Target SFTP connection details
SFTP_TARGET_HOST=sftp-target
SFTP_TARGET_PORT=22
SFTP_TARGET_USERNAME=sftpuser
SFTP_TARGET_PASSWORD=password
```

Then restart the containers:
```bash
docker-compose down
docker-compose up -d
```

The `airflow-connection-setup` service will automatically create:
- **Connection ID**: `SFTP_SAMPLE_SOURCE`
- **Connection ID**: `SFTP_SAMPLE_TARGET`

#### Manual Setup

Alternatively, configure connections manually in the Airflow UI:

1. Go to **Admin** → **Connections** in the Airflow UI
2. Add a new connection with the following details:

   **Connection 1: SFTP_SAMPLE_SOURCE**
   - Connection Id: `SFTP_SAMPLE_SOURCE`
   - Connection Type: `SFTP`
   - Host: `sftp-source`
   - Port: `22`
   - Login: `sftpuser`
   - Password: `password`
   - Extra: `{"key_file": null, "no_host_key_check": true}`

   **Connection 2: SFTP_SAMPLE_TARGET**
   - Connection Id: `SFTP_SAMPLE_TARGET`
   - Connection Type: `SFTP`
   - Host: `sftp-target`
   - Port: `22`
   - Login: `sftpuser`
   - Password: `password`
   - Extra: `{"key_file": null, "no_host_key_check": true}`

### 4. Test the Setup

1. Create test files in the source SFTP directory:
   ```bash
   mkdir -p sftp-source/data/test1/a/b/c
   echo "Test file 1" > sftp-source/data/test1/a/b/c/file_1.txt
   echo "Test file 2" > sftp-source/data/test1/a/b/c/file_2.txt
   ```

2. Enable and trigger the DAG in the Airflow UI:
   - Go to http://localhost:8080
   - Login with username: `airflow`, password: `airflow`
   - Find the `sftp_sync` DAG
   - Toggle it ON
   - Click "Trigger DAG"

3. Monitor the execution in the Airflow UI:
   - The DAG runs 3 parallel tasks: `sync_files_test1`, `sync_files_test2`, `sync_files_test3`
   - Each task syncs files from `/test1`, `/test2`, `/test3` respectively

4. Verify files are synced to target:
   ```bash
   ls -la sftp-target/data/test1/a/b/c/
   ```

## DAG Details

### DAG Name
`sftp_sync`

### Schedule
Runs every 15 minutes (configurable in `sftp_sync_dag.py`)

### Tasks

The DAG contains 3 parallel tasks that sync different directories:

1. **sync_files_test1**: Syncs files from `/test1` on source to `/test1` on target
2. **sync_files_test2**: Syncs files from `/test2` on source to `/test2` on target
3. **sync_files_test3**: Syncs files from `/test3` on source to `/test3` on target

Each task:
- Connects to source and target SFTP servers using Airflow connections
- Lists all files recursively in the source path
- Transfers only new or modified files (based on size and modified time)
- Preserves directory structure
- Tracks transferred files to avoid duplicates

### Task Flow
```
sync_files_test1 ┐
sync_files_test2 ├─ (Parallel execution)
sync_files_test3 ┘
```

### Architecture Components

The DAG uses a modular architecture:

- **`FileTransferClient`** (Abstract Interface): Defines the contract for file operations
- **`SftpFileTransferClient`**: SFTP implementation using paramiko
- **`FileTransferService`**: Orchestrates the sync process
- **`TransferredFilesTracker`**: Tracks transferred files using file-based state (can be extended to use database)

## Assumptions and Decisions

### Assumptions

1. **File Comparison**: Files are compared using both size and modified time. If a file with the same path, size, and modified time exists on the target, it's considered identical and skipped. If either size or modified time differs, the file is re-transferred.

2. **Directory Creation**: The implementation automatically creates directories as needed during file transfer operations using `ensure_directory_exists()`.

3. **Network Reliability**: We assume the network connection between Airflow and SFTP servers is relatively stable. Retries are configured at the DAG level (2 retries with 5-minute delay).

4. **File Permissions**: The implementation preserves file content and structure but doesn't explicitly handle file permissions or ownership.

5. **State Persistence**: Transferred files are tracked using a file-based JSON state file (`/tmp/sftp_sync_state.json`). In production, this could be replaced with a database-backed tracker.

### Design Decisions

1. **PostgreSQL Database**: Used PostgreSQL 16 for the Airflow metadata database, providing better performance and production-readiness compared to SQLite.

2. **Celery Executor**: Used Celery executor with Redis broker, allowing for distributed task execution across multiple workers.

3. **Task Decorators**: Used Airflow 3.x task decorators (`@task`) for cleaner, more Pythonic task definitions.

4. **Abstract Interface Pattern**: Implemented `FileTransferClient` abstract interface to allow easy extension to other storage backends (S3, Azure Blob, etc.) without changing the core DAG logic.

5. **Service Layer**: Separated business logic into `FileTransferService` for better testability and maintainability.

6. **State Tracking**: Implemented `TransferredFilesTracker` to track transferred files and avoid duplicate transfers, making the DAG idempotent.

7. **Parallel Directory Sync**: The DAG syncs multiple directories in parallel (test1, test2, test3) using task overrides, demonstrating scalability.

8. **FabAuthManager**: Using FabAuthManager for authentication, which is the standard auth manager in Airflow 3.x.

### Trade-offs

1. **File Size + Modified Time vs Hash Comparison**: 
   - **Chosen**: File size + modified time comparison (faster, less resource-intensive)
   - **Alternative**: MD5/SHA hash comparison (more accurate but slower)
   - **Rationale**: For most use cases, size + modified time comparison is sufficient and much faster. Hash comparison would be more accurate but requires reading entire files.

2. **Batch Processing vs Dynamic Task Mapping**:
   - **Chosen**: Batch processing in single task per directory
   - **Alternative**: Dynamic task mapping (one task per file)
   - **Rationale**: Reduces Airflow overhead and simplifies monitoring. Dynamic task mapping could be used for very large file counts.

3. **Synchronous vs Asynchronous Transfer**:
   - **Chosen**: Synchronous transfer (one file at a time)
   - **Alternative**: Parallel transfers with threading/async
   - **Rationale**: Simpler error handling and resource management. Parallel transfers could be added for better performance with large file counts.

4. **File-based vs Database-backed Tracker**:
   - **Chosen**: File-based JSON tracker (simpler, no external dependencies)
   - **Alternative**: Database-backed tracker (more robust, shared state)
   - **Rationale**: File-based is sufficient for single-worker setups. Database-backed would be better for multi-worker production environments.

## Extensibility

### Transitioning to Object Storage

The current implementation already uses an abstract interface pattern! To transition to Object Storage (S3, GCS, Azure Blob), you would:

1. **Implement Storage Adapters**: Create new implementations of `FileTransferClient`:
   ```python
   # dags/utils/s3_client.py
   class S3FileTransferClient(FileTransferClient):
       def connect(self) -> None:
           # Initialize S3 client
           pass
       # Implement all abstract methods...
   ```

2. **Update DAG**: Modify the DAG to instantiate the appropriate client based on configuration:
   ```python
   if storage_type == "s3":
       source_client = S3FileTransferClient(...)
   elif storage_type == "sftp":
       source_client = SftpFileTransferClient(...)
   ```

3. **Configuration**: Use Airflow connections/variables to specify storage type and credentials.

The `FileTransferService` and DAG logic remain unchanged, demonstrating the power of the abstract interface pattern.

### Adding Transformations

To add transformations before loading files:

1. **Add Transformation Task**: Insert a new task between listing and syncing:
   ```python
   transform_task = PythonOperator(
       task_id='transform_files',
       python_callable=apply_transformations,
       dag=dag,
   )
   ```

2. **Implement Transformation Logic**: Create functions to transform file content (e.g., data format conversion, filtering, enrichment).

3. **Update Task Flow**: 
   ```
   list_files → transform_files → sync_files
   ```

4. **Handle Temporary Storage**: Use XCom or temporary storage to pass transformed files between tasks.

## Handling Scale Changes

### Current Limitations

The current implementation processes files sequentially, which may become a bottleneck with:
- Large numbers of files (thousands+)
- Very large file sizes (GB+)
- High-frequency updates

### Scaling Strategies

1. **For Large File Counts**:
   - Use Airflow's Dynamic Task Mapping to process files in parallel
   - Implement batching (process N files per task)
   - Use task groups for better organization

2. **For Large File Sizes**:
   - Implement streaming/chunked transfer for large files
   - Add progress tracking and resumable transfers
   - Consider using direct server-to-server transfer if possible

3. **For High Frequency**:
   - Reduce DAG schedule interval
   - Implement change detection (only process modified files)
   - Use event-driven triggers (e.g., Airflow sensors)

4. **Resource Management**:
   - Configure worker resources (CPU, memory)
   - Implement rate limiting
   - Add queue management for large backlogs

### Example: Dynamic Task Mapping Implementation

```python
@task
def sync_single_file(file_info: Dict) -> Dict:
    # Sync logic for single file
    pass

# Use dynamic task mapping
sync_files_task = sync_single_file.expand(
    file_info=list_source_files()
)
```

## Error Handling

The DAG includes:
- **Retry Logic**: 2 retries with 5-minute delay between retries
- **Error Logging**: Errors are logged for each file transfer with detailed messages
- **Partial Success**: DAG continues processing even if some files fail (errors are collected and reported)
- **Summary Reporting**: Each task returns statistics including:
  - Number of files transferred
  - Number of files skipped
  - List of transferred files
  - List of skipped files
  - Error count and error messages
- **Connection Error Handling**: Clear error messages for connection failures with troubleshooting hints

## Monitoring

- **Airflow UI**: Monitor DAG runs, task status, and logs
- **Task Logs**: Detailed logs for each task execution
- **XCom**: File lists and sync summaries are stored in XCom for inspection

## Troubleshooting

### Common Issues

1. **Connection Errors**: Verify SFTP containers are running and connections are configured correctly
2. **Permission Errors**: Check file permissions in SFTP data directories
3. **Network Issues**: Ensure all containers are on the same Docker network
4. **Disk Space**: Monitor disk usage, especially for large file transfers
5. **Authentication Issues**: Check webserver logs for auto-generated passwords

### Debug Commands

```bash
# Check container status
docker-compose ps

# View Airflow logs
docker-compose logs airflow-scheduler
docker-compose logs airflow-worker
docker-compose logs airflow-apiserver
docker-compose logs airflow-dag-processor

# View connection setup logs
docker-compose logs airflow-connection-setup

# Access SFTP containers
docker exec -it sftp-source sh
docker exec -it sftp-target sh

# Check Airflow database
docker-compose exec airflow-apiserver airflow db check

# List DAGs
docker-compose exec airflow-scheduler airflow dags list

# Check SFTP connections
docker-compose exec airflow-apiserver airflow connections list

# Test SFTP connection
docker-compose exec airflow-apiserver airflow connections test SFTP_SAMPLE_SOURCE
```

## License

This project is provided as-is for demonstration purposes.
