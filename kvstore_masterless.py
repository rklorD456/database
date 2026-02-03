"""
Masterless Replicated Key-Value Store (Dynamo-style)
Supports quorum-based reads and writes with no single primary
"""

import socket
import threading
import json
import os
import time
import hashlib
from typing import Dict, Any, Optional, List, Tuple, Set
from kvstore_server import KVStore, WriteAheadLog


class VectorClock:
    """Vector clock for conflict resolution"""
    
    def __init__(self, node_id: int):
        self.node_id = node_id
        self.clock: Dict[int, int] = {node_id: 0}
    
    def increment(self) -> None:
        """Increment this node's clock"""
        self.clock[self.node_id] = self.clock.get(self.node_id, 0) + 1
    
    def update(self, other_clock: Dict[int, int]) -> None:
        """Update with another clock (merge)"""
        for node_id, timestamp in other_clock.items():
            self.clock[node_id] = max(self.clock.get(node_id, 0), timestamp)
        self.increment()
    
    def happens_before(self, other_clock: Dict[int, int]) -> bool:
        """Check if this clock happens before another"""
        for node_id in self.clock:
            if self.clock[node_id] > other_clock.get(node_id, 0):
                return False
        return any(self.clock.get(node_id, 0) < other_clock.get(node_id, 0) 
                  for node_id in other_clock)
    
    def to_dict(self) -> Dict[int, int]:
        """Convert to dictionary"""
        return self.clock.copy()
    
    @staticmethod
    def from_dict(data: Dict[int, int]) -> 'VectorClock':
        """Create from dictionary"""
        vc = VectorClock(0)
        vc.clock = data.copy()
        return vc


class VersionedValue:
    """Value with vector clock version"""
    
    def __init__(self, value: str, vector_clock: Dict[int, int]):
        self.value = value
        self.vector_clock = vector_clock
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            'value': self.value,
            'vector_clock': self.vector_clock
        }
    
    @staticmethod
    def from_dict(data: Dict[str, Any]) -> 'VersionedValue':
        return VersionedValue(data['value'], data['vector_clock'])


class MasterlessNode:
    """Node in masterless replicated cluster"""
    
    def __init__(self, node_id: int, host: str, port: int, 
                 peer_addresses: List[Tuple[str, int]], data_dir: str,
                 replication_factor: int = 3, read_quorum: int = 2, write_quorum: int = 2):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.peer_addresses = peer_addresses
        self.data_dir = data_dir
        self.replication_factor = replication_factor
        self.read_quorum = read_quorum
        self.write_quorum = write_quorum
        
        # Create data directory
        os.makedirs(data_dir, exist_ok=True)
        
        # Initialize store with versioned data
        data_file = os.path.join(data_dir, f'kvstore_masterless_{node_id}.json')
        wal_file = os.path.join(data_dir, f'wal_masterless_{node_id}.log')
        self.store = KVStore(data_file, wal_file, False)
        
        # Version tracking
        self.vector_clock = VectorClock(node_id)
        self.versioned_data: Dict[str, List[VersionedValue]] = {}  # key -> list of versions
        self._load_versioned_data()
        
        # Server socket
        self.server_socket = None
        self.running = False
        self.lock = threading.RLock()
        
        print(f"[MasterlessNode {node_id}] Initialized on {host}:{port}")
        print(f"  Replication factor: {replication_factor}")
        print(f"  Read quorum: {read_quorum}, Write quorum: {write_quorum}")
    
    def _load_versioned_data(self) -> None:
        """Load versioned data from disk"""
        version_file = os.path.join(self.data_dir, f'versions_{self.node_id}.json')
        if os.path.exists(version_file):
            try:
                with open(version_file, 'r') as f:
                    data = json.load(f)
                    for key, versions_data in data.items():
                        self.versioned_data[key] = [
                            VersionedValue.from_dict(v) for v in versions_data
                        ]
                print(f"[Node {self.node_id}] Loaded versioned data for {len(self.versioned_data)} keys")
            except Exception as e:
                print(f"[Node {self.node_id}] Error loading versioned data: {e}")
    
    def _save_versioned_data(self) -> None:
        """Save versioned data to disk"""
        version_file = os.path.join(self.data_dir, f'versions_{self.node_id}.json')
        try:
            data = {
                key: [v.to_dict() for v in versions]
                for key, versions in self.versioned_data.items()
            }
            with open(version_file, 'w') as f:
                json.dump(data, f)
        except Exception as e:
            print(f"[Node {self.node_id}] Error saving versioned data: {e}")
    
    def _get_preferred_nodes(self, key: str) -> List[Tuple[str, int]]:
        """Get preferred nodes for a key using consistent hashing"""
        # Hash the key
        key_hash = int(hashlib.md5(key.encode()).hexdigest(), 16)
        
        # All nodes including self
        all_nodes = [(self.host, self.port)] + self.peer_addresses
        
        # Sort nodes by distance from key hash
        def node_distance(node):
            node_hash = int(hashlib.md5(f"{node[0]}:{node[1]}".encode()).hexdigest(), 16)
            return abs(node_hash - key_hash)
        
        sorted_nodes = sorted(all_nodes, key=node_distance)
        return sorted_nodes[:self.replication_factor]
    
    def start(self) -> None:
        """Start the node"""
        self.running = True
        
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(10)
        
        print(f"[MasterlessNode {self.node_id}] Server started on {self.host}:{self.port}")
        
        threading.Thread(target=self._accept_connections, daemon=True).start()
        threading.Thread(target=self._periodic_save, daemon=True).start()
    
    def _periodic_save(self) -> None:
        """Periodically save versioned data"""
        while self.running:
            time.sleep(10)
            self._save_versioned_data()
    
    def _accept_connections(self) -> None:
        """Accept connections"""
        while self.running:
            try:
                self.server_socket.settimeout(1.0)
                client_socket, address = self.server_socket.accept()
                threading.Thread(
                    target=self._handle_connection,
                    args=(client_socket,),
                    daemon=True
                ).start()
            except socket.timeout:
                continue
            except OSError:
                break
    
    def _handle_connection(self, client_socket: socket.socket) -> None:
        """Handle connection"""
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
        
        except Exception:
            pass
        finally:
            client_socket.close()
    
    def _process_request(self, request: Dict[str, Any]) -> Dict[str, Any]:
        """Process request"""
        command = request.get('command')
        
        if command == 'set':
            # Client write request
            key = request.get('key')
            value = request.get('value')
            use_quorum = request.get('use_quorum', True)
            
            if use_quorum:
                # Coordinate write with quorum
                return self._coordinate_write(key, value)
            else:
                # Local write (from coordinator)
                vector_clock = request.get('vector_clock', {})
                return self._local_write(key, value, vector_clock)
        
        elif command == 'get':
            # Client read request
            key = request.get('key')
            use_quorum = request.get('use_quorum', True)
            
            if use_quorum:
                # Coordinate read with quorum
                return self._coordinate_read(key)
            else:
                # Local read (from coordinator)
                return self._local_read(key)
        
        elif command == 'delete':
            key = request.get('key')
            use_quorum = request.get('use_quorum', True)
            
            if use_quorum:
                # Write with tombstone
                return self._coordinate_write(key, None)
            else:
                vector_clock = request.get('vector_clock', {})
                return self._local_write(key, None, vector_clock)
        
        elif command == 'bulk_set':
            items = request.get('items', [])
            results = []
            for key, value in items:
                result = self._coordinate_write(key, value)
                results.append(result.get('status') == 'ok')
            return {'status': 'ok' if all(results) else 'partial'}
        
        else:
            return {'status': 'error', 'message': f'Unknown command: {command}'}
    
    def _coordinate_write(self, key: str, value: Optional[str]) -> Dict[str, Any]:
        """Coordinate write with quorum"""
        with self.lock:
            # Increment vector clock
            self.vector_clock.increment()
            vector_clock_dict = self.vector_clock.to_dict()
            
            # Get preferred nodes
            preferred_nodes = self._get_preferred_nodes(key)
            
            # Write to local if we're a preferred node
            responses = []
            is_local_write = (self.host, self.port) in preferred_nodes
            
            if is_local_write:
                local_response = self._local_write(key, value, vector_clock_dict)
                if local_response.get('status') == 'ok':
                    responses.append(True)
            
            # Write to peer nodes
            for node_host, node_port in preferred_nodes:
                if (node_host, node_port) == (self.host, self.port):
                    continue
                
                try:
                    request = {
                        'command': 'set',
                        'key': key,
                        'value': value,
                        'use_quorum': False,
                        'vector_clock': vector_clock_dict
                    }
                    response = self._send_to_peer(node_host, node_port, request, timeout=2.0)
                    if response and response.get('status') == 'ok':
                        responses.append(True)
                except Exception:
                    pass
            
            # Check if we achieved write quorum
            if len(responses) >= self.write_quorum:
                return {'status': 'ok'}
            else:
                return {'status': 'error', 'message': f'Write quorum not met ({len(responses)}/{self.write_quorum})'}
    
    def _coordinate_read(self, key: str) -> Dict[str, Any]:
        """Coordinate read with quorum"""
        # Get preferred nodes
        preferred_nodes = self._get_preferred_nodes(key)
        
        # Read from nodes
        versions = []
        is_local_read = (self.host, self.port) in preferred_nodes
        
        if is_local_read:
            local_response = self._local_read(key)
            if local_response.get('status') == 'ok' and local_response.get('versions'):
                versions.extend(local_response['versions'])
        
        # Read from peer nodes
        for node_host, node_port in preferred_nodes:
            if (node_host, node_port) == (self.host, self.port):
                continue
            
            try:
                request = {
                    'command': 'get',
                    'key': key,
                    'use_quorum': False
                }
                response = self._send_to_peer(node_host, node_port, request, timeout=2.0)
                if response and response.get('status') == 'ok' and response.get('versions'):
                    versions.extend(response['versions'])
            except Exception:
                pass
        
        # Check if we achieved read quorum
        if len(versions) < self.read_quorum:
            return {'status': 'error', 'message': f'Read quorum not met'}
        
        # Resolve conflicts (last-write-wins based on vector clocks)
        resolved_value = self._resolve_conflicts(versions)
        
        if resolved_value is None:
            return {'status': 'not_found'}
        
        return {'status': 'ok', 'value': resolved_value}
    
    def _local_write(self, key: str, value: Optional[str], vector_clock: Dict[int, int]) -> Dict[str, Any]:
        """Local write with versioning"""
        with self.lock:
            # Create versioned value
            versioned = VersionedValue(value, vector_clock)
            
            # Store version
            if key not in self.versioned_data:
                self.versioned_data[key] = []
            
            # Add new version (keep multiple versions for conflict resolution)
            self.versioned_data[key].append(versioned)
            
            # Prune old versions (keep last 5)
            if len(self.versioned_data[key]) > 5:
                self.versioned_data[key] = self.versioned_data[key][-5:]
            
            # Also update simple store for compatibility
            if value is not None:
                self.store.set(key, value)
            else:
                self.store.delete(key)
            
            return {'status': 'ok'}
    
    def _local_read(self, key: str) -> Dict[str, Any]:
        """Local read with all versions"""
        with self.lock:
            if key in self.versioned_data:
                versions_data = [v.to_dict() for v in self.versioned_data[key]]
                return {'status': 'ok', 'versions': versions_data}
            return {'status': 'not_found'}
    
    def _resolve_conflicts(self, versions_data: List[Dict[str, Any]]) -> Optional[str]:
        """Resolve conflicts using vector clocks (last-write-wins)"""
        if not versions_data:
            return None
        
        # Convert to VersionedValue objects
        versions = [VersionedValue.from_dict(v) for v in versions_data]
        
        # Find the most recent version(s)
        latest = versions[0]
        for v in versions[1:]:
            v_clock = VectorClock.from_dict(v.vector_clock)
            latest_clock = VectorClock.from_dict(latest.vector_clock)
            
            if v_clock.happens_before(latest_clock.to_dict()):
                # latest is newer
                pass
            elif latest_clock.happens_before(v_clock.to_dict()):
                # v is newer
                latest = v
            else:
                # Concurrent writes - use sum of clock values as tiebreaker
                if sum(v.vector_clock.values()) > sum(latest.vector_clock.values()):
                    latest = v
        
        return latest.value
    
    def _send_to_peer(self, host: str, port: int, request: Dict[str, Any], timeout: float = 2.0) -> Optional[Dict[str, Any]]:
        """Send request to peer"""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(timeout)
            sock.connect((host, port))
            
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
    
    def stop(self) -> None:
        """Stop the node"""
        print(f"[MasterlessNode {self.node_id}] Stopping...")
        self.running = False
        
        self._save_versioned_data()
        
        if self.server_socket:
            self.server_socket.close()
        
        self.store.checkpoint()
        
        print(f"[MasterlessNode {self.node_id}] Stopped")


def main():
    """Start a masterless node"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Masterless Replicated KV Store Node')
    parser.add_argument('--node-id', type=int, required=True, help='Node ID')
    parser.add_argument('--host', default='127.0.0.1', help='Host to bind to')
    parser.add_argument('--port', type=int, required=True, help='Port to bind to')
    parser.add_argument('--peers', required=True, help='Peer addresses (host:port,host:port)')
    parser.add_argument('--data-dir', default='./masterless_data', help='Data directory')
    parser.add_argument('--replication-factor', type=int, default=3, help='Replication factor')
    parser.add_argument('--read-quorum', type=int, default=2, help='Read quorum')
    parser.add_argument('--write-quorum', type=int, default=2, help='Write quorum')
    
    args = parser.parse_args()
    
    # Parse peer addresses
    peer_addresses = []
    for peer in args.peers.split(','):
        host, port = peer.split(':')
        peer_addresses.append((host, int(port)))
    
    node = MasterlessNode(
        node_id=args.node_id,
        host=args.host,
        port=args.port,
        peer_addresses=peer_addresses,
        data_dir=args.data_dir,
        replication_factor=args.replication_factor,
        read_quorum=args.read_quorum,
        write_quorum=args.write_quorum
    )
    
    try:
        node.start()
        
        # Keep running
        while True:
            time.sleep(1)
    
    except KeyboardInterrupt:
        node.stop()


if __name__ == '__main__':
    main()
