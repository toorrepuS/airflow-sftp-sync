"""
File transfer tracking system.

This module provides a mechanism to track which files have already been
transferred to avoid duplicate transfers. The tracker uses Airflow's XCom
or a simple file-based approach to persist state between DAG runs.
"""

from typing import Set, Tuple
from datetime import datetime
import json
import os
from pathlib import Path


class TransferredFilesTracker:
    """
    Tracks files that have already been transferred.
    
    Uses a simple file-based approach to persist state. In production,
    this could be replaced with a database-backed solution.
    """
    
    def __init__(self, state_file_path: str = "/tmp/sftp_sync_state.json"):
        """
        Initialize the tracker.
        
        Args:
            state_file_path: Path to the JSON file storing transfer state
        """
        self.state_file_path = state_file_path
        self._state: Set[Tuple[str, datetime]] = set()
        self._load_state()
    
    def _load_state(self) -> None:
        """Load state from file."""
        if os.path.exists(self.state_file_path):
            try:
                with open(self.state_file_path, 'r') as f:
                    data = json.load(f)
                    self._state = {
                        (item['path'], datetime.fromisoformat(item['modified_time']))
                        for item in data.get('transferred_files', [])
                    }
            except (json.JSONDecodeError, KeyError, ValueError):
                # If file is corrupted, start fresh
                self._state = set()
        else:
            self._state = set()
    
    def _save_state(self) -> None:
        """Save state to file."""
        # Ensure directory exists
        Path(self.state_file_path).parent.mkdir(parents=True, exist_ok=True)
        
        data = {
            'transferred_files': [
                {
                    'path': path,
                    'modified_time': modified_time.isoformat()
                }
                for path, modified_time in self._state
            ]
        }
        
        with open(self.state_file_path, 'w') as f:
            json.dump(data, f, indent=2)
    
    def is_transferred(self, file_path: str, modified_time: datetime) -> bool:
        """
        Check if a file has already been transferred.
        
        Args:
            file_path: Path to the file
            modified_time: Modification time of the file
            
        Returns:
            True if file was already transferred, False otherwise
        """
        return (file_path, modified_time) in self._state
    
    def mark_transferred(self, file_path: str, modified_time: datetime) -> None:
        """
        Mark a file as transferred.
        
        Args:
            file_path: Path to the file
            modified_time: Modification time of the file
        """
        self._state.add((file_path, modified_time))
        self._save_state()
    
    def clear_state(self) -> None:
        """Clear all tracking state (useful for testing)."""
        self._state.clear()
        if os.path.exists(self.state_file_path):
            os.remove(self.state_file_path)

