"""
Abstract file transfer interface for extensibility.

This module provides an abstraction layer that allows the system to be easily
extended to support different file storage backends (SFTP, S3, Azure Blob, etc.)
without changing the core DAG logic.
"""

from abc import ABC, abstractmethod
from typing import List, Optional, Tuple, TYPE_CHECKING
from dataclasses import dataclass
from datetime import datetime

if TYPE_CHECKING:
    from .tracker import TransferredFilesTracker


@dataclass
class FileMetadata:
    """Metadata about a file in the storage system."""
    path: str
    size: int
    modified_time: datetime
    is_directory: bool = False


class FileTransferClient(ABC):
    """
    Abstract base class for file transfer operations.
    
    This abstraction allows the DAG to work with any storage backend by
    implementing this interface. For example:
    - SFTP: SftpFileTransferClient
    - S3: S3FileTransferClient
    - Azure Blob: AzureBlobFileTransferClient
    """
    
    @abstractmethod
    def connect(self) -> None:
        """Establish connection to the storage system."""
        pass
    
    @abstractmethod
    def disconnect(self) -> None:
        """Close connection to the storage system."""
        pass
    
    @abstractmethod
    def list_files(self, remote_path: str, recursive: bool = True) -> List[FileMetadata]:
        """
        List all files in the given path.
        
        Args:
            remote_path: Path to list files from
            recursive: Whether to list files recursively
            
        Returns:
            List of FileMetadata objects
        """
        pass
    
    @abstractmethod
    def file_exists(self, remote_path: str) -> bool:
        """Check if a file exists at the given path."""
        pass
    
    @abstractmethod
    def download_file(self, remote_path: str, local_path: str) -> None:
        """
        Download a file from remote storage to local filesystem.
        
        Args:
            remote_path: Path to file in remote storage
            local_path: Local path to save the file
        """
        pass
    
    @abstractmethod
    def upload_file(self, local_path: str, remote_path: str) -> None:
        """
        Upload a file from local filesystem to remote storage.
        
        Args:
            local_path: Local path to the file
            remote_path: Path to save the file in remote storage
        """
        pass
    
    @abstractmethod
    def ensure_directory_exists(self, remote_path: str) -> None:
        """Ensure that the directory path exists, creating it if necessary."""
        pass
    
    @abstractmethod
    def get_file_metadata(self, remote_path: str) -> Optional[FileMetadata]:
        """
        Get metadata for a specific file.
        
        Args:
            remote_path: Path to the file
            
        Returns:
            FileMetadata if file exists, None otherwise
        """
        pass


class FileTransferService:
    """
    Service class that orchestrates file transfer between source and target.
    
    This service handles the business logic of:
    - Discovering new files
    - Transferring files while preserving directory structure
    - Tracking transferred files to avoid duplicates
    """
    
    def __init__(
        self,
        source_client: FileTransferClient,
        target_client: FileTransferClient,
        transferred_files_tracker: 'TransferredFilesTracker'  # type: ignore
    ):
        """
        Initialize the file transfer service.
        
        Args:
            source_client: Client for source storage
            target_client: Client for target storage
            transferred_files_tracker: Tracker for already transferred files
        """
        self.source_client = source_client
        self.target_client = target_client
        self.tracker = transferred_files_tracker
    
    def sync_files(
        self,
        source_base_path: str = "/",
        target_base_path: str = "/",
        chunk_size: int = 8192
    ) -> Tuple[int, int, List[str], List[str], List[str]]:
        """
        Synchronize files from source to target.
        
        This method:
        1. Lists all files in source
        2. Filters out already transferred files
        3. Transfers new files preserving directory structure
        4. Updates the tracker with transferred files
        
        Args:
            source_base_path: Base path in source to sync from
            target_base_path: Base path in target to sync to
            chunk_size: Chunk size for file transfer (for large files)
            
        Returns:
            Tuple of (files_transferred, files_skipped, transferred_files_list, skipped_files_list, errors)
        """
        files_transferred = 0
        files_skipped = 0
        transferred_files_list = []
        skipped_files_list = []
        errors = []
        
        try:
            # Connect to both clients
            self.source_client.connect()
            self.target_client.connect()
            
            # List all files in source
            print(f"\nScanning source path: {source_base_path}")
            source_files = self.source_client.list_files(source_base_path, recursive=True)
            
            # Filter out directories
            source_files = [f for f in source_files if not f.is_directory]
            print(f"Found {len(source_files)} file(s) in source")
            
            for file_metadata in source_files:
                try:
                    # Calculate relative path from source base
                    relative_path = file_metadata.path
                    if source_base_path != "/":
                        if file_metadata.path.startswith(source_base_path):
                            relative_path = file_metadata.path[len(source_base_path):].lstrip("/")
                    
                    # Construct target path preserving directory structure
                    if target_base_path == "/":
                        target_path = f"/{relative_path}"
                    else:
                        target_path = f"{target_base_path.rstrip('/')}/{relative_path}"
                    
                    # Check if file was already transferred with same modified_time
                    if self.tracker.is_transferred(file_metadata.path, file_metadata.modified_time):
                        files_skipped += 1
                        skipped_files_list.append(f"{file_metadata.path} -> {target_path} (already tracked)")
                        continue
                    
                    # Check if target file exists and compare metadata to detect changes
                    if self.target_client.file_exists(target_path):
                        target_metadata = self.target_client.get_file_metadata(target_path)
                        if target_metadata:
                            # Compare file size and modified_time to detect changes
                            # If file size or modified_time changed, we need to re-sync
                            if (target_metadata.size == file_metadata.size and 
                                target_metadata.modified_time == file_metadata.modified_time):
                                # File is identical, skip
                                files_skipped += 1
                                self.tracker.mark_transferred(file_metadata.path, file_metadata.modified_time)
                                skipped_files_list.append(
                                    f"{file_metadata.path} -> {target_path} "
                                    f"(identical: size={file_metadata.size}, mtime={file_metadata.modified_time})"
                                )
                                continue
                            else:
                                # File changed (size or modified_time different), need to re-sync
                                print(
                                    f"  File changed detected: {file_metadata.path}\n"
                                    f"    Source: size={file_metadata.size}, mtime={file_metadata.modified_time}\n"
                                    f"    Target: size={target_metadata.size}, mtime={target_metadata.modified_time}"
                                )
                        else:
                            # Target file exists but we can't get metadata, re-sync to be safe
                            print(f"  Warning: Cannot get metadata for {target_path}, will re-sync")
                    
                    # Ensure target directory exists
                    target_dir = "/".join(target_path.split("/")[:-1]) or "/"
                    self.target_client.ensure_directory_exists(target_dir)
                    
                    # Transfer file using temporary local file
                    import tempfile
                    import os
                    
                    with tempfile.NamedTemporaryFile(delete=False) as tmp_file:
                        tmp_path = tmp_file.name
                    
                    try:
                        # Download from source
                        print(f"  Transferring: {file_metadata.path} -> {target_path} ({file_metadata.size} bytes)")
                        self.source_client.download_file(file_metadata.path, tmp_path)
                        
                        # Upload to target
                        self.target_client.upload_file(tmp_path, target_path)
                        
                        # Mark as transferred
                        self.tracker.mark_transferred(file_metadata.path, file_metadata.modified_time)
                        files_transferred += 1
                        transferred_files_list.append(f"{file_metadata.path} -> {target_path} ({file_metadata.size} bytes)")
                    finally:
                        # Clean up temporary file
                        if os.path.exists(tmp_path):
                            os.remove(tmp_path)
                    
                except Exception as e:
                    error_msg = f"Error transferring {file_metadata.path}: {str(e)}"
                    errors.append(error_msg)
                    # Log error but continue with other files
                    continue
            
        finally:
            # Always disconnect
            self.source_client.disconnect()
            self.target_client.disconnect()
        
        return files_transferred, files_skipped, transferred_files_list, skipped_files_list, errors

