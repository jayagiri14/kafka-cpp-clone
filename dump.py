import socket
import struct
import sys

def encode_varint(value):
    out = bytearray()
    while (value & 0xffffff80) != 0:
        out.append((value & 0x7f) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)

def encode_compact_string(s):
    if s is None: return encode_varint(0)
    encoded = s.encode('utf-8')
    return encode_varint(len(encoded) + 1) + encoded

def build_request_frame(api_key, api_version, correlation_id, body_bytes):
    header = struct.pack('>hhi', api_key, api_version, correlation_id)
    header += struct.pack('>h', -1) + b'\x00' 
    payload = header + body_bytes
    return struct.pack('>i', len(payload)) + payload

def fetch_data(topic_name, partition):
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.connect(('localhost', 9092))
    
    topic_id = b'\x00' * 16
    partition_fetch = struct.pack('>iiqqi', partition, -1, 0, 0, 300*1024*1024) + b'\x00'
    topic_fetch_body = topic_id + encode_compact_string(topic_name) + encode_varint(2) + partition_fetch + b'\x00'
    fetch_body = struct.pack('>iiibi', 0, 1, 300*1024*1024, 0, 0) + struct.pack('>i', 0) + encode_varint(2) + topic_fetch_body + encode_varint(1) + b'\x00'
    
    req = build_request_frame(1, 11, 2, fetch_body)
    sock.sendall(req)
    
    length_bytes = sock.recv(4)
    if not length_bytes:
        return b""
    length = struct.unpack('>i', length_bytes)[0]
    response = bytearray()
    while len(response) < length:
        chunk = sock.recv(length - len(response))
        if not chunk: break
        response.extend(chunk)
    sock.close()
    return bytes(response)

if __name__ == "__main__":
    topic = "stress-topic-1782638746" 
    print(f"[*] Fetching raw memory contents for '{topic}'...")
    raw_bytes = fetch_data(topic, 0)
    with open("memory_dump.txt", "wb") as f:
        f.write(raw_bytes)
    print(f"[+] Successfully extracted {len(raw_bytes)} bytes of data from C++ memory!")
    print("[+] Saved to 'memory_dump.txt'. You can open it to see the raw Kafka protocol bytes and your messages.")
