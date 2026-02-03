"""
Client for Indexed Key-Value Store
Supports full-text search and semantic search
"""

import socket
import json
from typing import Optional, List, Tuple


class IndexedKVStoreClient:
    """Client for Indexed KV Store"""
    
    def __init__(self, host: str = '127.0.0.1', port: int = 5565):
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
    
    def SearchFullText(self, query: str, mode: str = 'and') -> List[str]:
        """Full-text search for keys containing query words"""
        request = {
            'command': 'search_fulltext',
            'query': query,
            'mode': mode
        }
        response = self._send_request(request)
        if response.get('status') == 'ok':
            return response.get('keys', [])
        return []
    
    def SearchSemantic(self, query: str, top_k: int = 10, threshold: float = 0.3) -> List[Tuple[str, float]]:
        """Semantic search for similar values"""
        request = {
            'command': 'search_semantic',
            'query': query,
            'top_k': top_k,
            'threshold': threshold
        }
        response = self._send_request(request)
        if response.get('status') == 'ok':
            results = response.get('results', [])
            return [(r[0], r[1]) for r in results]
        return []
    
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
    client = IndexedKVStoreClient()
    
    # Set some documents
    print("Setting documents...")
    client.Set('doc1', 'The quick brown fox jumps over the lazy dog')
    client.Set('doc2', 'A fast brown fox leaps over a sleeping canine')
    client.Set('doc3', 'Python is a great programming language')
    client.Set('doc4', 'Java and Python are popular programming languages')
    
    # Full-text search
    print("\nFull-text search for 'brown fox':")
    results = client.SearchFullText('brown fox', mode='and')
    for key in results:
        print(f"  {key}: {client.Get(key)}")
    
    # Semantic search
    print("\nSemantic search for 'quick animal':")
    results = client.SearchSemantic('quick animal', top_k=5)
    for key, score in results:
        print(f"  {key} (score: {score:.3f}): {client.Get(key)}")
    
    print("\nSemantic search for 'programming':")
    results = client.SearchSemantic('programming', top_k=5)
    for key, score in results:
        print(f"  {key} (score: {score:.3f}): {client.Get(key)}")
    
    client.close()
