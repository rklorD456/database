"""
Key-Value Store Client
Provides a simple interface to interact with the KVStore server
"""

import socket
import json
from typing import Optional, List, Tuple


class KVStoreClient:
    """Client for Key-Value Store"""
    
    def __init__(self, host: str = '127.0.0.1', port: int = 5555):
        self.host = host
        self.port = port
        self.socket = None
        self._connect()
    
    def _connect(self) -> None:
        """Connect to the server"""
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.connect((self.host, self.port))
    
    def _send_request(self, request: dict) -> dict:
        """Send request and receive response"""
        try:
            # Send request
            request_data = json.dumps(request) + '\n'
            self.socket.sendall(request_data.encode('utf-8'))
            
            # Receive response
            buffer = b""
            while b'\n' not in buffer:
                chunk = self.socket.recv(4096)
                if not chunk:
                    raise ConnectionError("Connection closed by server")
                buffer += chunk
            
            response_data, _ = buffer.split(b'\n', 1)
            response = json.loads(response_data.decode('utf-8'))
            return response
            
        except (socket.error, json.JSONDecodeError) as e:
            # Try to reconnect
            try:
                self.close()
                self._connect()
                # Retry once
                request_data = json.dumps(request) + '\n'
                self.socket.sendall(request_data.encode('utf-8'))
                
                buffer = b""
                while b'\n' not in buffer:
                    chunk = self.socket.recv(4096)
                    if not chunk:
                        raise ConnectionError("Connection closed by server")
                    buffer += chunk
                
                response_data, _ = buffer.split(b'\n', 1)
                response = json.loads(response_data.decode('utf-8'))
                return response
            except Exception:
                raise e
    
    def Set(self, key: str, value: str) -> bool:
        """Set a key-value pair"""
        request = {
            'command': 'set',
            'key': key,
            'value': value
        }
        response = self._send_request(request)
        return response.get('status') == 'ok'
    
    def Get(self, key: str) -> Optional[str]:
        """Get value for a key"""
        request = {
            'command': 'get',
            'key': key
        }
        response = self._send_request(request)
        if response.get('status') == 'ok':
            return response.get('value')
        return None
    
    def Delete(self, key: str) -> bool:
        """Delete a key"""
        request = {
            'command': 'delete',
            'key': key
        }
        response = self._send_request(request)
        return response.get('status') == 'ok'
    
    def BulkSet(self, items: List[Tuple[str, str]]) -> bool:
        """Bulk set multiple key-value pairs"""
        request = {
            'command': 'bulk_set',
            'items': items
        }
        response = self._send_request(request)
        return response.get('status') == 'ok'
    
    def get_all_keys(self) -> List[str]:
        """Get all keys (helper method for testing)"""
        request = {
            'command': 'get_all_keys'
        }
        response = self._send_request(request)
        if response.get('status') == 'ok':
            return response.get('keys', [])
        return []
    
    def checkpoint(self) -> bool:
        """Force a checkpoint (helper method for testing)"""
        request = {
            'command': 'checkpoint'
        }
        response = self._send_request(request)
        return response.get('status') == 'ok'
    
    def close(self) -> None:
        """Close the connection"""
        if self.socket:
            try:
                self.socket.close()
            except:
                pass
            self.socket = None
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()


if __name__ == '__main__':
    # Example usage
    client = KVStoreClient()
    
    # Set operation
    print("Setting key1=value1")
    client.Set('key1', 'value1')
    
    # Get operation
    print(f"Getting key1: {client.Get('key1')}")
    
    # Bulk set
    print("Bulk setting multiple keys")
    client.BulkSet([('key2', 'value2'), ('key3', 'value3')])
    
    # Get all keys
    print(f"All keys: {client.get_all_keys()}")
    
    # Delete operation
    print("Deleting key2")
    client.Delete('key2')
    
    print(f"All keys after delete: {client.get_all_keys()}")
    
    client.close()
