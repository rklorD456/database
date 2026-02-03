"""
Client for Replicated Key-Value Store Cluster
Automatically connects to primary and handles redirects
"""

import socket
import json
from typing import Optional, List, Tuple


class ReplicatedKVStoreClient:
    """Client for replicated KV store cluster"""
    
    def __init__(self, cluster_addresses: List[Tuple[str, int]]):
        """
        Initialize client with cluster addresses
        
        Args:
            cluster_addresses: List of (host, port) tuples for all nodes
        """
        self.cluster_addresses = cluster_addresses
        self.primary_address = None
        self.socket = None
        self._find_primary()
    
    def _find_primary(self) -> None:
        """Find the current primary node"""
        for host, port in self.cluster_addresses:
            try:
                status = self._get_node_status(host, port)
                if status and status.get('is_primary'):
                    self.primary_address = (host, port)
                    print(f"Found primary at {host}:{port}")
                    self._connect_to_primary()
                    return
                elif status and status.get('primary_id') is not None:
                    # This node knows who the primary is
                    # Try to connect to it
                    pass
            except Exception:
                continue
        
        # If no primary found, connect to first available node
        # and let redirect handle it
        if not self.primary_address:
            self.primary_address = self.cluster_addresses[0]
            self._connect_to_primary()
    
    def _get_node_status(self, host: str, port: int) -> Optional[dict]:
        """Get status from a node"""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(2.0)
            sock.connect((host, port))
            
            request = {'command': 'get_status'}
            request_data = json.dumps(request) + '\n'
            sock.sendall(request_data.encode('utf-8'))
            
            buffer = b""
            while b'\n' not in buffer:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                buffer += chunk
            
            if b'\n' in buffer:
                response_data, _ = buffer.split(b'\n', 1)
                response = json.loads(response_data.decode('utf-8'))
                sock.close()
                return response
            
            sock.close()
            return None
            
        except Exception:
            return None
    
    def _connect_to_primary(self) -> None:
        """Connect to primary node"""
        if self.socket:
            try:
                self.socket.close()
            except:
                pass
        
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.connect(self.primary_address)
    
    def _send_request(self, request: dict) -> dict:
        """Send request to primary and handle redirects"""
        max_redirects = 3
        redirects = 0
        
        while redirects < max_redirects:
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
                
                # Handle redirect
                if response.get('status') == 'redirect':
                    primary_address = response.get('primary_address')
                    if primary_address:
                        print(f"Redirecting to primary at {primary_address}")
                        self.primary_address = tuple(primary_address)
                        self._connect_to_primary()
                        redirects += 1
                        continue
                    else:
                        # Try to find primary
                        self._find_primary()
                        redirects += 1
                        continue
                
                return response
                
            except (socket.error, json.JSONDecodeError, ConnectionError) as e:
                # Try to reconnect and find new primary
                print(f"Connection error: {e}. Finding new primary...")
                self._find_primary()
                redirects += 1
        
        # Max redirects reached
        raise ConnectionError("Max redirects reached. Could not connect to primary.")
    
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
        """Get all keys"""
        request = {
            'command': 'get_all_keys'
        }
        response = self._send_request(request)
        if response.get('status') == 'ok':
            return response.get('keys', [])
        return []
    
    def close(self) -> None:
        """Close connection"""
        if self.socket:
            try:
                self.socket.close()
            except:
                pass
            self.socket = None


if __name__ == '__main__':
    # Example usage with 3-node cluster
    cluster = [
        ('127.0.0.1', 6000),
        ('127.0.0.1', 6001),
        ('127.0.0.1', 6002)
    ]
    
    client = ReplicatedKVStoreClient(cluster)
    
    # Test operations
    print("Setting key1=value1")
    client.Set('key1', 'value1')
    
    print(f"Getting key1: {client.Get('key1')}")
    
    print("Bulk setting keys")
    client.BulkSet([('key2', 'value2'), ('key3', 'value3')])
    
    print(f"All keys: {client.get_all_keys()}")
    
    client.close()
