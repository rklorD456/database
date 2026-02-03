"""
Indexed Key-Value Store with Full-Text Search and Word Embeddings
Supports inverted index and semantic search on values
"""

import socket
import threading
import json
import os
import time
import re
from typing import Dict, Any, Optional, List, Tuple, Set
from collections import defaultdict
from kvstore_server import KVStore, WriteAheadLog
import math


class InvertedIndex:
    """Inverted index for full-text search"""
    
    def __init__(self):
        # word -> set of keys containing that word
        self.index: Dict[str, Set[str]] = defaultdict(set)
        self.key_to_words: Dict[str, Set[str]] = defaultdict(set)
        self.lock = threading.RLock()
    
    def tokenize(self, text: str) -> List[str]:
        """Tokenize text into words"""
        # Convert to lowercase and split on non-alphanumeric
        words = re.findall(r'\b\w+\b', text.lower())
        return words
    
    def add_document(self, key: str, value: str) -> None:
        """Add a document to the index"""
        with self.lock:
            # Remove old words for this key if it exists
            self.remove_document(key)
            
            # Tokenize and add to index
            words = self.tokenize(value)
            for word in words:
                self.index[word].add(key)
                self.key_to_words[key].add(word)
    
    def remove_document(self, key: str) -> None:
        """Remove a document from the index"""
        with self.lock:
            if key in self.key_to_words:
                for word in self.key_to_words[key]:
                    self.index[word].discard(key)
                    if not self.index[word]:
                        del self.index[word]
                del self.key_to_words[key]
    
    def search(self, query: str) -> Set[str]:
        """Search for keys containing query words"""
        with self.lock:
            words = self.tokenize(query)
            if not words:
                return set()
            
            # Start with keys matching first word
            result = self.index.get(words[0], set()).copy()
            
            # Intersect with keys matching other words (AND search)
            for word in words[1:]:
                result &= self.index.get(word, set())
            
            return result
    
    def search_or(self, query: str) -> Set[str]:
        """Search for keys containing any query words (OR search)"""
        with self.lock:
            words = self.tokenize(query)
            result = set()
            
            for word in words:
                result |= self.index.get(word, set())
            
            return result


class SimpleEmbedding:
    """Simple word embedding using character-based hashing"""
    
    def __init__(self, dimension: int = 50):
        self.dimension = dimension
        self.cache: Dict[str, List[float]] = {}
    
    def embed(self, text: str) -> List[float]:
        """Generate embedding for text"""
        if text in self.cache:
            return self.cache[text]
        
        # Simple embedding: character frequency + bigrams
        vector = [0.0] * self.dimension
        
        # Character frequencies (normalized)
        text_lower = text.lower()
        for i, char in enumerate(text_lower):
            if char.isalnum():
                idx = (ord(char) + i) % self.dimension
                vector[idx] += 1.0
        
        # Normalize
        magnitude = math.sqrt(sum(x*x for x in vector))
        if magnitude > 0:
            vector = [x / magnitude for x in vector]
        
        self.cache[text] = vector
        return vector
    
    def cosine_similarity(self, vec1: List[float], vec2: List[float]) -> float:
        """Calculate cosine similarity between two vectors"""
        dot_product = sum(a * b for a, b in zip(vec1, vec2))
        return dot_product  # Vectors are already normalized


class SemanticIndex:
    """Semantic index using embeddings"""
    
    def __init__(self, dimension: int = 50):
        self.embedder = SimpleEmbedding(dimension)
        self.key_to_embedding: Dict[str, List[float]] = {}
        self.lock = threading.RLock()
    
    def add_document(self, key: str, value: str) -> None:
        """Add document embedding to index"""
        with self.lock:
            embedding = self.embedder.embed(value)
            self.key_to_embedding[key] = embedding
    
    def remove_document(self, key: str) -> None:
        """Remove document from index"""
        with self.lock:
            self.key_to_embedding.pop(key, None)
    
    def search(self, query: str, top_k: int = 10, threshold: float = 0.3) -> List[Tuple[str, float]]:
        """Search for similar documents using semantic similarity"""
        with self.lock:
            query_embedding = self.embedder.embed(query)
            
            # Calculate similarity scores
            scores = []
            for key, embedding in self.key_to_embedding.items():
                similarity = self.embedder.cosine_similarity(query_embedding, embedding)
                if similarity >= threshold:
                    scores.append((key, similarity))
            
            # Sort by similarity (descending)
            scores.sort(key=lambda x: x[1], reverse=True)
            
            return scores[:top_k]


class IndexedKVStore:
    """KV Store with full-text and semantic indexing"""
    
    def __init__(self, data_file: str, wal_file: str, debug_mode: bool = False):
        self.store = KVStore(data_file, wal_file, debug_mode)
        self.inverted_index = InvertedIndex()
        self.semantic_index = SemanticIndex()
        self._lock = threading.RLock()
        
        # Rebuild indexes from existing data
        self._rebuild_indexes()
    
    def _rebuild_indexes(self) -> None:
        """Rebuild indexes from existing data"""
        print("Rebuilding indexes from existing data...")
        all_keys = self.store.get_all_keys()
        for key in all_keys:
            value = self.store.get(key)
            if value:
                self.inverted_index.add_document(key, value)
                self.semantic_index.add_document(key, value)
        print(f"Indexed {len(all_keys)} documents")
    
    def set(self, key: str, value: str) -> bool:
        """Set a key-value pair and update indexes"""
        with self._lock:
            success = self.store.set(key, value)
            if success:
                self.inverted_index.add_document(key, value)
                self.semantic_index.add_document(key, value)
            return success
    
    def get(self, key: str) -> Optional[str]:
        """Get value for a key"""
        return self.store.get(key)
    
    def delete(self, key: str) -> bool:
        """Delete a key and remove from indexes"""
        with self._lock:
            success = self.store.delete(key)
            if success:
                self.inverted_index.remove_document(key)
                self.semantic_index.remove_document(key)
            return success
    
    def bulk_set(self, items: List[Tuple[str, str]]) -> bool:
        """Bulk set with index updates"""
        with self._lock:
            success = self.store.bulk_set(items)
            if success:
                for key, value in items:
                    self.inverted_index.add_document(key, value)
                    self.semantic_index.add_document(key, value)
            return success
    
    def search_fulltext(self, query: str, mode: str = 'and') -> List[str]:
        """Full-text search in values"""
        if mode == 'and':
            keys = self.inverted_index.search(query)
        else:  # 'or'
            keys = self.inverted_index.search_or(query)
        return list(keys)
    
    def search_semantic(self, query: str, top_k: int = 10, threshold: float = 0.3) -> List[Tuple[str, float]]:
        """Semantic search using embeddings"""
        return self.semantic_index.search(query, top_k, threshold)
    
    def get_all_keys(self) -> List[str]:
        """Get all keys"""
        return self.store.get_all_keys()
    
    def checkpoint(self) -> None:
        """Force checkpoint"""
        self.store.checkpoint()


class IndexedKVStoreServer:
    """TCP Server for Indexed KV Store"""
    
    def __init__(self, host: str = '127.0.0.1', port: int = 5565, 
                 data_dir: str = './indexed_data', debug_mode: bool = False):
        self.host = host
        self.port = port
        self.data_dir = data_dir
        self.debug_mode = debug_mode
        
        # Create data directory
        os.makedirs(data_dir, exist_ok=True)
        
        # Initialize indexed store
        data_file = os.path.join(data_dir, 'kvstore.json')
        wal_file = os.path.join(data_dir, 'wal.log')
        self.store = IndexedKVStore(data_file, wal_file, debug_mode)
        
        # Server socket
        self.server_socket = None
        self.running = False
    
    def start(self) -> None:
        """Start the server"""
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(5)
        self.running = True
        
        print(f"Indexed KVStore Server started on {self.host}:{self.port}")
        print(f"Data directory: {self.data_dir}")
        
        while self.running:
            try:
                self.server_socket.settimeout(1.0)
                client_socket, address = self.server_socket.accept()
                
                threading.Thread(
                    target=self._handle_client,
                    args=(client_socket,),
                    daemon=True
                ).start()
                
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
        
        elif command == 'search_fulltext':
            query = request.get('query')
            mode = request.get('mode', 'and')
            if not query:
                return {'status': 'error', 'message': 'Missing query'}
            
            keys = self.store.search_fulltext(query, mode)
            return {'status': 'ok', 'keys': keys}
        
        elif command == 'search_semantic':
            query = request.get('query')
            top_k = request.get('top_k', 10)
            threshold = request.get('threshold', 0.3)
            if not query:
                return {'status': 'error', 'message': 'Missing query'}
            
            results = self.store.search_semantic(query, top_k, threshold)
            return {'status': 'ok', 'results': results}
        
        elif command == 'get_all_keys':
            keys = self.store.get_all_keys()
            return {'status': 'ok', 'keys': keys}
        
        else:
            return {'status': 'error', 'message': f'Unknown command: {command}'}
    
    def stop(self) -> None:
        """Stop the server"""
        print("Stopping indexed server...")
        self.running = False
        
        self.store.checkpoint()
        
        if self.server_socket:
            self.server_socket.close()
        
        print("Indexed server stopped")


def main():
    """Main entry point"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Indexed Key-Value Store Server')
    parser.add_argument('--host', default='127.0.0.1', help='Host to bind to')
    parser.add_argument('--port', type=int, default=5565, help='Port to bind to')
    parser.add_argument('--data-dir', default='./indexed_data', help='Data directory')
    parser.add_argument('--debug', action='store_true', help='Enable debug mode')
    
    args = parser.parse_args()
    
    server = IndexedKVStoreServer(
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
