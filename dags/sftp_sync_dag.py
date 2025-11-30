"""
SFTP Synchronization DAG

This DAG synchronizes files from a source SFTP server to a target SFTP server,
preserving the original directory structure. The synchronization is unidirectional
and deleted files on the source remain on the target.

Key features:
- Preserves directory structure
- Unidirectional sync (target changes don't affect source)
- Tracks transferred files to avoid duplicates
- Handles large files efficiently
- Extensible architecture for different storage backends
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.decorators import task
from typing import Dict, Any
from airflow.hooks.base import BaseHook

from utils.sftp_client import SftpFileTransferClient
from utils.file_transfer import FileTransferService
from utils.tracker import TransferredFilesTracker


# Default arguments for the DAG
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def get_connection_details(conn_id: str) -> Dict[str, str]:
    """Get SFTP connection details from Airflow Connection.
    
    Args:
        conn_id: Connection ID in Airflow Connections
        
    Returns:
        Dictionary with connection details: host, port, username, password
        
    Raises:
        Exception: If connection is not found or required fields are missing
    """
    
    try:
        conn = BaseHook.get_connection(conn_id)
        
        # Validate required fields
        if not conn.host:
            raise ValueError(f"Connection '{conn_id}' is missing 'host' field")
        if not conn.login:
            raise ValueError(f"Connection '{conn_id}' is missing 'login' (username) field")
        if not conn.password:
            raise ValueError(f"Connection '{conn_id}' is missing 'password' field")
        
        return {
            'host': conn.host,
            'port': conn.port or 22,  # Default SFTP port
            'username': conn.login,
            'password': conn.password
        }
    except Exception as e:
        error_msg = (
            f"ERROR: Failed to get connection '{conn_id}': {str(e)}\n"
            f"Please ensure the connection '{conn_id}' exists in Airflow Connections.\n"
            f"Connections are automatically created if SFTP_SAMPLE_CONNECTION_IMPORT=true in .env file."
        )
        print("=" * 80)
        print(error_msg)
        print("=" * 80)
        raise Exception(error_msg) from e


@task
def sync_files_task(source_base_path: str, target_base_path: str) -> Dict[str, Any]:
    """
    Main task that performs the file synchronization.
    
    This task:
    1. Creates SFTP clients from Airflow Connections (SFTP_SAMPLE_SOURCE, SFTP_SAMPLE_TARGET)
    2. Initializes the transfer service
    3. Performs the sync operation
    4. Returns statistics about the operation
    
    Note: In Airflow 3.x, task decorator automatically provides context if needed.
    
    Connections are automatically created by Airflow if 
    SFTP_SAMPLE_CONNECTION_IMPORT=true in .env file.
    """
    
    # Get source connection details
    try:
        source_conn = get_connection_details('SFTP_SAMPLE_SOURCE')
        source_host = source_conn['host']
        source_port = source_conn['port']
        source_username = source_conn['username']
        source_password = source_conn['password']
    except Exception as e:
        raise Exception(f"Failed to get source SFTP connection: {str(e)}") from e
    
    # Get target connection details
    try:
        target_conn = get_connection_details('SFTP_SAMPLE_TARGET')
        target_host = target_conn['host']
        target_port = target_conn['port']
        target_username = target_conn['username']
        target_password = target_conn['password']
    except Exception as e:
        raise Exception(f"Failed to get target SFTP connection: {str(e)}") from e
    
    # Create source client
    source_client = SftpFileTransferClient(
        host=source_host,
        port=source_port,
        username=source_username,
        password=source_password
    )
    
    # Create target client
    target_client = SftpFileTransferClient(
        host=target_host,
        port=target_port,
        username=target_username,
        password=target_password
    )
    
    # Initialize tracker
    # In production, use a database-backed tracker or Airflow's metadata DB
    tracker = TransferredFilesTracker(state_file_path="/tmp/sftp_sync_state.json")
    
    # Create transfer service
    transfer_service = FileTransferService(
        source_client=source_client,
        target_client=target_client,
        transferred_files_tracker=tracker
    )
    
    # Log source and target paths
    print("=" * 80)
    print("SFTP SYNC CONFIGURATION")
    print("=" * 80)
    print(f"Source Path: {source_base_path}")
    print(f"  Host: {source_username}@{source_host}:{source_port}")
    print(f"Target Path: {target_base_path}")
    print(f"  Host: {target_username}@{target_host}:{target_port}")
    print("=" * 80)
    
    # Perform sync
    files_transferred, files_skipped, transferred_files_list, skipped_files_list, errors = transfer_service.sync_files(
        source_base_path=source_base_path,
        target_base_path=target_base_path
    )
    
    # Log results
    print("=" * 80)
    print("SYNC RESULTS")
    print("=" * 80)
    print(f"Files transferred: {files_transferred}")
    print(f"Files skipped: {files_skipped}")
    print(f"Errors: {len(errors)}")
    print("=" * 80)
    
    # Log transferred files
    if transferred_files_list:
        print(f"\nTransferred Files ({len(transferred_files_list)}):")
        for file_info in transferred_files_list:
            print(f"  ✓ {file_info}")
    
    # Log skipped files
    if skipped_files_list:
        print(f"\nSkipped Files ({len(skipped_files_list)}):")
        for file_info in skipped_files_list[:20]:  # Show first 20 skipped files
            print(f"  ⊘ {file_info}")
        if len(skipped_files_list) > 20:
            print(f"  ... and {len(skipped_files_list) - 20} more skipped files")
    
    if errors:
        print("Errors encountered:")
        for error in errors[:10]:  # Print first 10 errors
            print(f"  - {error}")
        if len(errors) > 10:
            print(f"  ... and {len(errors) - 10} more errors")
    
    return {
        'files_transferred': files_transferred,
        'files_skipped': files_skipped,
        'transferred_files': transferred_files_list,
        'skipped_files': skipped_files_list[:50],  # Limit to first 50 in XCom
        'errors_count': len(errors),
        'errors': errors[:100]  # Limit to first 100 errors in XCom
    }


# Create the DAG
# Note: In Airflow 3.x, schedule_interval is deprecated in favor of schedule
with DAG(
    'sftp_sync',
    default_args=default_args,
    description='Synchronize files from source SFTP to target SFTP',
    schedule=timedelta(minutes=15),  # Run every 15 minutes for near real-time sync
    # To change sync frequency, modify the schedule:
    # - timedelta(minutes=5)  # Every 5 minutes (near real-time)
    # - timedelta(minutes=15) # Every 15 minutes
    # - timedelta(hours=1)    # Every hour (original)
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['sftp', 'sync', 'file-transfer'],
) as dag:
    
    # Main sync tasks using task decorator
    # Note: In Airflow 3.x, task decorator is the recommended way to create tasks
    # Use .override() to set custom task_id for each task instance
    sync_files_test1 = sync_files_task.override(task_id="sync_files_test1")(
        source_base_path="/test1", 
        target_base_path="/test1"
    )
    sync_files_test2 = sync_files_task.override(task_id="sync_files_test2")(
        source_base_path="/test2", 
        target_base_path="/test2"
    )
    sync_files_test3 = sync_files_task.override(task_id="sync_files_test3")(
        source_base_path="/test3", 
        target_base_path="/test3"
    )

