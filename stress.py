import socket
import struct
import threading
import time

# --- Encoding/Decoding Utilities ---
def encode_varint(value):
    out = bytearray()
    while (value & 0xffffff80) != 0:
        out.append((value & 0x7f) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)

def decode_varint(data, offset):
    value = 0
    shift = 0
    while True:
        b = data[offset]
        offset += 1
        value |= (b & 0x7F) << shift
        if (b & 0x80) == 0:
            break
        shift += 7
    return value, offset

def encode_compact_string(s):
    if s is None:
        return encode_varint(0)
    encoded = s.encode('utf-8')
    return encode_varint(len(encoded) + 1) + encoded

def encode_nullable_string(s):
    if s is None:
        return struct.pack('>h', -1)
    encoded = s.encode('utf-8')
    return struct.pack('>h', len(encoded)) + encoded

def build_request_frame(api_key, api_version, correlation_id, body_bytes):
    header = struct.pack('>hhi', api_key, api_version, correlation_id)
    if api_key != 18: 
        header += encode_nullable_string("stress-client")
        header += b'\x00' 
    payload = header + body_bytes
    return struct.pack('>i', len(payload)) + payload

def send_and_receive(sock, request_bytes):
    sock.sendall(request_bytes)
    length_bytes = sock.recv(4)
    if not length_bytes:
        raise ConnectionError("Broker closed connection")
    length = struct.unpack('>i', length_bytes)[0]
    
    response = bytearray()
    while len(response) < length:
        chunk = sock.recv(length - len(response))
        if not chunk:
            raise ConnectionError("Broker closed connection prematurely")
        response.extend(chunk)
    return bytes(response)

# --- Action Methods ---
def create_topic(sock, topic_name):
    topic_body = encode_compact_string(topic_name) + struct.pack('>ih', 1, 1) + encode_varint(1) + encode_varint(1) + b'\x00'
    create_topics_body = encode_varint(2) + topic_body + struct.pack('>iB', 1000, 0) + b'\x00'
    req = build_request_frame(19, 5, 1, create_topics_body)
    send_and_receive(sock, req)

def produce_message(sock, topic_name, partition, message_content, corr_id):
    records_payload = message_content.encode('utf-8')
    partition_body = struct.pack('>i', partition) + encode_varint(len(records_payload) + 1) + records_payload + b'\x00'
    topic_produce_body = encode_compact_string(topic_name) + encode_varint(2) + partition_body + b'\x00'
    produce_body = encode_varint(0) + struct.pack('>hi', 1, 1000) + encode_varint(2) + topic_produce_body + b'\x00' + b'\x00'
    
    req = build_request_frame(0, 11, corr_id, produce_body)
    send_and_receive(sock, req)

def fetch_all(sock, topic_name, partition):
    topic_id = b'\x00' * 16
    # Ask for up to 250MB of data (250*1024*1024) to ensure we get all messages in one go
    partition_fetch = struct.pack('>iiqqi', partition, -1, 0, 0, 250*1024*1024) + b'\x00'
    topic_fetch_body = topic_id + encode_compact_string(topic_name) + encode_varint(2) + partition_fetch + b'\x00'
    fetch_body = struct.pack('>iiibi', 0, 1, 250*1024*1024, 0, 0) + struct.pack('>i', 0) + encode_varint(2) + topic_fetch_body + encode_varint(1) + b'\x00'
    
    req = build_request_frame(1, 11, 2, fetch_body)
    return send_and_receive(sock, req)

# --- Thread Logic ---
def client_worker(thread_id, topic_name, num_messages):
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect(('localhost', 9092))
        
        for i in range(num_messages):
            msg = f"[T{thread_id}-M{i}]"
            produce_message(sock, topic_name, 0, msg, thread_id * 1000 + i)
            
        sock.close()
        print(f"[Thread {thread_id:02d}] Successfully produced {num_messages} messages.")
    except Exception as e:
        print(f"[Thread {thread_id:02d}] FAILED: {e}")

def run_stress_test():
    TOPIC_NAME = f"stress-topic-{int(time.time())}"
    NUM_THREADS = 15
    MSGS_PER_THREAD = 20
    
    print("=" * 60)
    print("    KAFKA C++ CLONE MULTI-THREADING STRESS TEST")
    print("=" * 60)
    
    print("[*] Setting up topic...")
    setup_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        setup_sock.connect(('localhost', 9092))
    except ConnectionRefusedError:
        print("[-] Could not connect to broker. Is it running?")
        return
        
    create_topic(setup_sock, TOPIC_NAME)
    setup_sock.close()
    print(f"[+] Topic '{TOPIC_NAME}' ready.")
    
    print(f"\n[*] Launching {NUM_THREADS} concurrent threads. Each will produce {MSGS_PER_THREAD} messages...")
    threads = []
    start_time = time.time()
    
    for i in range(NUM_THREADS):
        t = threading.Thread(target=client_worker, args=(i, TOPIC_NAME, MSGS_PER_THREAD))
        threads.append(t)
        t.start()
        
    for t in threads:
        t.join()
        
    duration = time.time() - start_time
    total_messages = NUM_THREADS * MSGS_PER_THREAD
    print(f"\n[+] Stress test completed in {duration:.2f} seconds!")
    print(f"[*] Expected total messages in partition: {total_messages}")
    
    print("\n[*] Verifying data integrity by fetching all messages...")
    verify_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    verify_sock.connect(('localhost', 9092))
    resp = fetch_all(verify_sock, TOPIC_NAME, 0)
    verify_sock.close()
    
    try:
        raw_str = resp.decode('utf-8', errors='ignore')
        # We prefixed every message with '[T', so we can easily count them in the raw payload
        actual_messages = raw_str.count('[T')
        print(f"[*] Found exactly {actual_messages} messages in the partition payload.")
        if actual_messages == total_messages:
            print("\n[+] SUCCESS! The C++ broker safely handled concurrent connections without data loss.")
        else:
            print("\n[-] WARNING: Message count mismatch. Data corruption occurred!")
    except Exception as e:
        print(f"[-] Verification failed: {e}")

if __name__ == '__main__':
    run_stress_test()
