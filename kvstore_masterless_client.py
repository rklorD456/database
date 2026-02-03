"""
Client for Masterless Replicated Key-Value Store
Automatically handles quorum reads and writes
"""

import socket
import json
import random
from typing import Optional, List, Tuple


class MasterlessKVStoreClient:
    """Client for masterless KV store cluster"""
    
    def __init__(self, cluster_addresses: List[Tuple[str, int]]):
        """
        Initialize client with cluster addresses
        
        Args:
            cluster_addresses: List of (host, port) tuples for all nodes
        """
        self.cluster_addresses = cluster_addresses
        self.current_node = random.choice(cluster_addresses)
    
    def _get_connection(self) -> socket.socket:
        """Get connection to a random node"""
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5.0)
        sock.connect(self.current_node)
        return sock
    
    def _send_request(self, request: dict, retry: bool = True) -> dict:
        """Send request to cluster"""
        try:
            sock = self._get_connection()
            
            # Send request
            request_data = json.dumps(request) + '\n'
            sock.sendall(request_data.encode('utf-8'))
            
            # Receive response
            buffer = b""
            while b'\n' not in buffer:
                chunk = sock.recv(4096)
                if not chunk:
                    raise ConnectionError("Connection closed")
                buffer += chunk
            
            response_data, _ = buffer.split(b'\n', 1)
            response = json.loads(response_data.decode('utf-8'))
            
            sock.close()
            return response
            
        except Exception as e:
            if retry:
                # Try another node
                old_node = self.current_node
                available_nodes = [n for n in self.cluster_addresses if n != old_node]
                if available_nodes:
                    self.current_node = random.choice(available_nodes)
                    return self._send_request(request, retry=False)
            raise e
    
    def Set(self, key: str, value: str) -> bool:
        """Set a key-value pair with quorum write"""
        request = {
            'command': 'set',
            'key': key,
            'value': value,
            'use_quorum': True
        }
        try:
            response = self._send_request(request)
            return response.get('status') == 'ok'
        except Exception as e:
            print(f"Error setting {key}: {e}")
            return False
    
    def Get(self, key: str) -> Optional[str]:
        """Get value for a key with quorum read"""
        request = {
            'command': 'get',
            'key': key,
            'use_quorum': True
        }
        try:
            response = self._send_request(request)
            if response.get('status') == 'ok':
                return response.get('value')
            return None
        except Exception as e:
            print(f"Error getting {key}: {e}")
            return None
    
    def Delete(self, key: str) -> bool:
        """Delete a key with quorum write"""
        request = {
            'command': 'delete',
            'key': key,
            'use_quorum': True
        }
        try:
            response = self._send_request(request)
            return response.get('status') == 'ok'
        except Exception as e:
            print(f"Error deleting {key}: {e}")
            return False
    
    def BulkSet(self, items: List[Tuple[str, str]]) -> bool:
        """Bulk set multiple key-value pairs"""
        request = {
            'command': 'bulk_set',
            'items': items
        }
        try:
            response = self._send_request(request)
            return response.get('status') in ['ok', 'partial']
        except Exception as e:
            print(f"Error bulk setting: {e}")
            return False


if __name__ == '__main__':
    # Example usage
    cluster_addresses = [
        ('127.0.0.1', 7100),
        ('127.0.0.1', 7101),
        ('127.0.0.1', 7102)
    ]
    
    client = MasterlessKVStoreClient(cluster_addresses)
    
    # Set some keys
    print("Setting keys...")
    client.Set('key1', 'value1')
    client.Set('key2', 'value2')
    client.Set('key3', 'value3')
    
    # Get keys
    print("\nGetting keys...")
    print(f"key1 = {client.Get('key1')}")
    print(f"key2 = {client.Get('key2')}")
    print(f"key3 = {client.Get('key3')}")
    
    # Update a key
    print("\nUpdating key1...")
    client.Set('key1', 'updated_value1')
    print(f"key1 = {client.Get('key1')}")
    
    # Delete a key
    print("\nDeleting key2...")
    client.Delete('key2')
    print(f"key2 = {client.Get('key2')}")
    
    # Bulk set
    print("\nBulk setting...")
    client.BulkSet([('bulk1', 'bvalue1'), ('bulk2', 'bvalue2')])
    print(f"bulk1 = {client.Get('bulk1')}")
    print(f"bulk2 = {client.Get('bulk2')}")
