"""
SFTP implementation of the FileTransferClient interface.
"""

import paramiko
from typing import List, Optional
from datetime import datetime
from pathlib import Path

from .file_transfer import FileTransferClient, FileMetadata


class SftpFileTransferClient(FileTransferClient):
    """
    SFTP implementation of FileTransferClient.
    
    This class handles all SFTP operations including connection management,
    file listing, and file transfer.
    """
    
    def __init__(
        self,
        host: str,
        port: int = 22,
        username: str = None,
        password: str = None,
        private_key_path: str = None,
        private_key_passphrase: str = None,
        timeout: int = 30
    ):
        """
        Initialize SFTP client.
        
        Args:
            host: SFTP server hostname or IP
            port: SFTP server port (default: 22)
            username: Username for authentication
            password: Password for authentication (if not using key)
            private_key_path: Path to private key file (if using key auth)
            private_key_passphrase: Passphrase for private key (if encrypted)
            timeout: Connection timeout in seconds
        """
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.private_key_path = private_key_path
        self.private_key_passphrase = private_key_passphrase
        self.timeout = timeout
        
        self.ssh_client: Optional[paramiko.SSHClient] = None
        self.sftp_client: Optional[paramiko.SFTPClient] = None
    
    def connect(self) -> None:
        """Establish SFTP connection."""
        self.ssh_client = paramiko.SSHClient()
        self.ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        
        # Prepare authentication
        auth_kwargs = {
            'hostname': self.host,
            'port': self.port,
            'username': self.username,
            'timeout': self.timeout
        }
        
        if self.private_key_path:
            # Use key-based authentication
            private_key = paramiko.RSAKey.from_private_key_file(
                self.private_key_path,
                password=self.private_key_passphrase
            )
            auth_kwargs['pkey'] = private_key
        elif self.password:
            # Use password authentication
            auth_kwargs['password'] = self.password
        else:
            raise ValueError("Either password or private_key_path must be provided")
        
        # Connect with better error messages
        try:
            self.ssh_client.connect(**auth_kwargs)
            self.sftp_client = self.ssh_client.open_sftp()
        except paramiko.ssh_exception.NoValidConnectionsError as e:
            raise ConnectionError(
                f"Unable to connect to SFTP server at {self.host}:{self.port}. "
                f"Please verify:\n"
                f"1. The SFTP server is running and accessible\n"
                f"2. The host and port are correct\n"
                f"3. Network connectivity is available\n"
                f"4. Firewall rules allow the connection"
            ) from e
        except paramiko.AuthenticationException as e:
            raise ConnectionError(
                f"Authentication failed for user '{self.username}' on {self.host}:{self.port}. "
                f"Please verify the username and password are correct."
            ) from e
        except Exception as e:
            raise ConnectionError(
                f"Failed to connect to SFTP server at {self.host}:{self.port}: {str(e)}"
            ) from e
    
    def disconnect(self) -> None:
        """Close SFTP connection."""
        if self.sftp_client:
            self.sftp_client.close()
            self.sftp_client = None
        if self.ssh_client:
            self.ssh_client.close()
            self.ssh_client = None
    
    def list_files(self, remote_path: str, recursive: bool = True) -> List[FileMetadata]:
        """List all files in the given path."""
        if not self.sftp_client:
            raise RuntimeError("Not connected. Call connect() first.")
        
        files = []
        remote_path = remote_path.rstrip('/') or '/'
        
        # Check if path exists first
        try:
            stat = self.sftp_client.stat(remote_path)
            if not (stat.st_mode & 0o040000):  # Not a directory
                raise ValueError(f"Path {remote_path} is not a directory")
        except FileNotFoundError:
            raise FileNotFoundError(
                f"Path {remote_path} does not exist on SFTP server. "
                f"Please verify the path is correct and the user has access."
            )
        
        def _list_directory(path: str) -> None:
            """Recursively list directory contents."""
            try:
                items = self.sftp_client.listdir_attr(path)
                for item in items:
                    full_path = f"{path.rstrip('/')}/{item.filename}"
                    
                    if item.st_mode & 0o040000:  # Directory
                        file_metadata = FileMetadata(
                            path=full_path,
                            size=0,
                            modified_time=datetime.fromtimestamp(item.st_mtime),
                            is_directory=True
                        )
                        files.append(file_metadata)
                        
                        if recursive:
                            _list_directory(full_path)
                    else:  # File
                        file_metadata = FileMetadata(
                            path=full_path,
                            size=item.st_size,
                            modified_time=datetime.fromtimestamp(item.st_mtime),
                            is_directory=False
                        )
                        files.append(file_metadata)
            except (PermissionError, FileNotFoundError) as e:
                # Skip directories we don't have permission to access or don't exist
                print(f"Warning: Cannot access {path}: {str(e)}")
                pass
            except Exception as e:
                # Log other errors but continue
                print(f"Error listing {path}: {str(e)}")
                raise
        
        _list_directory(remote_path)
        return files
    
    def file_exists(self, remote_path: str) -> bool:
        """Check if a file exists."""
        if not self.sftp_client:
            raise RuntimeError("Not connected. Call connect() first.")
        
        try:
            self.sftp_client.stat(remote_path)
            return True
        except FileNotFoundError:
            return False
        except Exception:
            return False
    
    def download_file(self, remote_path: str, local_path: str) -> None:
        """Download a file from SFTP server."""
        if not self.sftp_client:
            raise RuntimeError("Not connected. Call connect() first.")
        
        # Ensure local directory exists
        local_dir = Path(local_path).parent
        local_dir.mkdir(parents=True, exist_ok=True)
        
        # Download file
        self.sftp_client.get(remote_path, local_path)
    
    def upload_file(self, local_path: str, remote_path: str) -> None:
        """Upload a file to SFTP server."""
        if not self.sftp_client:
            raise RuntimeError("Not connected. Call connect() first.")
        
        # Ensure remote directory exists
        remote_dir = '/'.join(remote_path.split('/')[:-1]) or '/'
        self.ensure_directory_exists(remote_dir)
        
        # Upload file
        self.sftp_client.put(local_path, remote_path)
    
    def ensure_directory_exists(self, remote_path: str) -> None:
        """Ensure that the directory path exists, creating it if necessary."""
        if not self.sftp_client:
            raise RuntimeError("Not connected. Call connect() first.")
        
        remote_path = remote_path.rstrip('/') or '/'
        
        # Check if directory already exists
        try:
            self.sftp_client.stat(remote_path)
            return
        except FileNotFoundError:
            pass
        
        # Create directory and parent directories
        parts = remote_path.split('/')
        current_path = ''
        
        for part in parts:
            if not part:
                continue
            current_path = f"{current_path}/{part}" if current_path else f"/{part}"
            try:
                self.sftp_client.stat(current_path)
            except FileNotFoundError:
                self.sftp_client.mkdir(current_path)
    
    def get_file_metadata(self, remote_path: str) -> Optional[FileMetadata]:
        """Get metadata for a specific file."""
        if not self.sftp_client:
            raise RuntimeError("Not connected. Call connect() first.")
        
        try:
            attr = self.sftp_client.stat(remote_path)
            return FileMetadata(
                path=remote_path,
                size=attr.st_size,
                modified_time=datetime.fromtimestamp(attr.st_mtime),
                is_directory=attr.st_mode & 0o040000
            )
        except FileNotFoundError:
            return None

