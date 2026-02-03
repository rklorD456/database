"""
Key-Value Store Server with TCP, WAL, and Persistence
Supports Set, Get, Delete, and Bulk Set operations with ACID guarantees
"""

import socket
import threading
import json
import os
import time
import random
from typing import Dict, Any, Optional, List, Tuple


class WriteAheadLog:
    """Write-Ahead Log for durability"""
    
    def __init__(self, wal_file: str):
        self.wal_file = wal_file
        self.lock = threading.Lock()
        
    def append(self, operation: Dict[str, Any]) -> None:
        """Append operation to WAL (always synchronous)"""
        with self.lock:
            with open(self.wal_file, 'a') as f:
                f.write(json.dumps(operation) + '\n')
                f.flush()
                os.fsync(f.fileno())  # Force write to disk
    
    def read_all(self) -> List[Dict[str, Any]]:
        """Read all operations from WAL"""
        if not os.path.exists(self.wal_file):
            return []
        
        operations = []
        with open(self.wal_file, 'r') as f:
            for line in f:
                line = line.strip()
                if line:
                    try:
                        operations.append(json.loads(line))
                    except json.JSONDecodeError:
                        continue
        return operations
    
    def clear(self) -> None:
        """Clear the WAL after checkpointing"""
        with self.lock:
            open(self.wal_file, 'w').close()


class KVStore:
    """Core Key-Value Store with persistence"""
    
    def __init__(self, data_file: str, wal_file: str, debug_mode: bool = False):
        self.data_file = data_file
        self.debug_mode = debug_mode
        self._data: Dict[str, str] = {}
        self._lock = threading.RLock()
        self.wal = WriteAheadLog(wal_file)
        
        # Load existing data and replay WAL
        self._load()
        self._replay_wal()
        
    def _load(self) -> None:
        """Load data from disk"""
        if os.path.exists(self.data_file):
            try:
                with open(self.data_file, 'r') as f:
                    self._data = json.load(f)
            except (json.JSONDecodeError, IOError):
                self._data = {}
    
    def _save(self, skip_debug: bool = False) -> None:
        """Save data to disk with optional debug simulation"""
        if self.debug_mode and not skip_debug:
            if random.random() < 0.01:  # 1% chance of failure
                return  # Simulate write failure
        
        temp_file = self.data_file + '.tmp'
        with open(temp_file, 'w') as f:
            json.dump(self._data, f)
            f.flush()
            os.fsync(f.fileno())
        
        # Atomic rename
        os.replace(temp_file, self.data_file)
    
    def _replay_wal(self) -> None:
        """Replay WAL operations after restart"""
        operations = self.wal.read_all()
        for op in operations:
            op_type = op.get('type')
            if op_type == 'set':
                self._data[op['key']] = op['value']
            elif op_type == 'delete':
                self._data.pop(op['key'], None)
            elif op_type == 'bulk_set':
                for key, value in op['items']:
                    self._data[key] = value
        
        # Save checkpoint and clear WAL
        if operations:
            self._save(skip_debug=True)
            self.wal.clear()
    
    def set(self, key: str, value: str) -> bool:
        """Set a key-value pair"""
        with self._lock:
            # Write to WAL first (synchronous)
            self.wal.append({'type': 'set', 'key': key, 'value': value, 'timestamp': time.time()})
            
            # Update in-memory data
            self._data[key] = value
            
            # Checkpoint to disk (can fail in debug mode)
            self._save()
            
            return True
    
    def get(self, key: str) -> Optional[str]:
        """Get value for a key"""
        with self._lock:
            return self._data.get(key)
    
    def delete(self, key: str) -> bool:
        """Delete a key"""
        with self._lock:
            if key not in self._data:
                return False
            
            # Write to WAL first
            self.wal.append({'type': 'delete', 'key': key, 'timestamp': time.time()})
            
            # Update in-memory data
            del self._data[key]
            
            # Checkpoint to disk
            self._save()
            
            return True
    
    def bulk_set(self, items: List[Tuple[str, str]]) -> bool:
        """Bulk set multiple key-value pairs atomically"""
        with self._lock:
            # Write to WAL first (atomic operation)
            self.wal.append({'type': 'bulk_set', 'items': items, 'timestamp': time.time()})
            
            # Update in-memory data
            for key, value in items:
                self._data[key] = value
            
            # Checkpoint to disk
            self._save()
            
            return True
    
    def get_all_keys(self) -> List[str]:
        """Get all keys in the store"""
        with self._lock:
            return list(self._data.keys())
    
    def checkpoint(self) -> None:
        """Force a checkpoint (save to disk and clear WAL)"""
        with self._lock:
            self._save(skip_debug=True)
            self.wal.clear()


class KVStoreServer:
    """TCP Server for Key-Value Store"""
    
    def __init__(self, host: str = '127.0.0.1', port: int = 5555, 
                 data_dir: str = './data', debug_mode: bool = False):
        self.host = host
        self.port = port
        self.data_dir = data_dir
        self.debug_mode = debug_mode
        
        # Create data directory
        os.makedirs(data_dir, exist_ok=True)
        
        # Initialize store
        data_file = os.path.join(data_dir, 'kvstore.json')
        wal_file = os.path.join(data_dir, 'wal.log')
        self.store = KVStore(data_file, wal_file, debug_mode)
        
        # Server socket
        self.server_socket = None
        self.running = False
        self.client_threads = []
        
    def start(self) -> None:
        """Start the server"""
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(5)
        self.running = True
        
        print(f"KVStore Server started on {self.host}:{self.port}")
        print(f"Data directory: {self.data_dir}")
        print(f"Debug mode: {self.debug_mode}")
        
        # Accept connections
        while self.running:
            try:
                self.server_socket.settimeout(1.0)
                client_socket, address = self.server_socket.accept()
                print(f"Connection from {address}")
                
                # Handle client in separate thread
                client_thread = threading.Thread(
                    target=self._handle_client,
                    args=(client_socket,),
                    daemon=True
                )
                client_thread.start()
                self.client_threads.append(client_thread)
                
            except socket.timeout:
                continue
            except OSError:
                break
    
    def _handle_client(self, client_socket: socket.socket) -> None:
        """Handle client connection"""
        try:
            buffer = b""
            while True:
                chunk = client_socket.recv(4096)
                if not chunk:
                    break
                
                buffer += chunk
                
                # Process complete messages (newline-delimited JSON)
                while b'\n' in buffer:
                    message, buffer = buffer.split(b'\n', 1)
                    try:
                        request = json.loads(message.decode('utf-8'))
                        response = self._process_request(request)
                        response_data = json.dumps(response) + '\n'
                        client_socket.sendall(response_data.encode('utf-8'))
                    except (json.JSONDecodeError, UnicodeDecodeError) as e:
                        error_response = json.dumps({'status': 'error', 'message': str(e)}) + '\n'
                        client_socket.sendall(error_response.encode('utf-8'))
        
        except Exception as e:
            print(f"Error handling client: {e}")
        finally:
            client_socket.close()
    
    def _process_request(self, request: Dict[str, Any]) -> Dict[str, Any]:
        """Process client request"""
        command = request.get('command')
        
        if command == 'set':
            key = request.get('key')
            value = request.get('value')
            if key is None or value is None:
                return {'status': 'error', 'message': 'Missing key or value'}
            
            success = self.store.set(key, value)
            return {'status': 'ok' if success else 'error'}
        
        elif command == 'get':
            key = request.get('key')
            if key is None:
                return {'status': 'error', 'message': 'Missing key'}
            
            value = self.store.get(key)
            if value is None:
                return {'status': 'not_found'}
            return {'status': 'ok', 'value': value}
        
        elif command == 'delete':
            key = request.get('key')
            if key is None:
                return {'status': 'error', 'message': 'Missing key'}
            
            success = self.store.delete(key)
            return {'status': 'ok' if success else 'not_found'}
        
        elif command == 'bulk_set':
            items = request.get('items')
            if not items or not isinstance(items, list):
                return {'status': 'error', 'message': 'Missing or invalid items'}
            
            success = self.store.bulk_set(items)
            return {'status': 'ok' if success else 'error'}
        
        elif command == 'get_all_keys':
            keys = self.store.get_all_keys()
            return {'status': 'ok', 'keys': keys}
        
        elif command == 'checkpoint':
            self.store.checkpoint()
            return {'status': 'ok'}
        
        else:
            return {'status': 'error', 'message': f'Unknown command: {command}'}
    
    def stop(self) -> None:
        """Stop the server gracefully"""
        print("Stopping server...")
        self.running = False
        
        # Force checkpoint before shutdown
        self.store.checkpoint()
        
        if self.server_socket:
            self.server_socket.close()
        
        print("Server stopped")


def main():
    """Main entry point"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Key-Value Store Server')
    parser.add_argument('--host', default='127.0.0.1', help='Host to bind to')
    parser.add_argument('--port', type=int, default=5555, help='Port to bind to')
    parser.add_argument('--data-dir', default='./data', help='Data directory')
    parser.add_argument('--debug', action='store_true', help='Enable debug mode (random write failures)')
    
    args = parser.parse_args()
    
    server = KVStoreServer(
        host=args.host,
        port=args.port,
        data_dir=args.data_dir,
        debug_mode=args.debug
    )
    
    try:
        server.start()
    except KeyboardInterrupt:
        server.stop()


if __name__ == '__main__':
    main()
