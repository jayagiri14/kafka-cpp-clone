import os
import socket
import struct
import time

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

def decode_compact_string(data, offset):
    length_plus_one, offset = decode_varint(data, offset)
    if length_plus_one <= 1:
        return "", offset
    length = length_plus_one - 1
    s = data[offset:offset+length].decode('utf-8')
    return s, offset + length

def encode_nullable_string(s):
    if s is None:
        return struct.pack('>h', -1)
    encoded = s.encode('utf-8')
    return struct.pack('>h', len(encoded)) + encoded

def build_request_frame(api_key, api_version, correlation_id, body_bytes):
    header = struct.pack('>hhi', api_key, api_version, correlation_id)
    header += encode_nullable_string("test-client")
    header += b'\x00' # Tag buffer (empty)
    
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

def run_test():
    # 1. Create the fake directory on the hard drive
    log_dir = "/tmp/kraft-combined-logs/persisted-disk-topic-0"
    os.makedirs(log_dir, exist_ok=True)
    print(f"[*] Created mock KRaft metadata log directory: {log_dir}")
    print("[*] The C++ Broker should automatically discover 'persisted-disk-topic' on boot.")
    
    # 2. Give the server a second to boot up (if started concurrently)
    time.sleep(1)
    
    broker_address = ('localhost', 9092)
    print(f"[*] Connecting to C++ Broker at {broker_address[0]}:{broker_address[1]}...")
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect(broker_address)
        print("[+] Connected successfully!\n")
    except Exception as e:
        print(f"[-] Failed to connect: {e}")
        return

    # 3. Produce to the topic (WITHOUT creating it first)
    topic_name = "persisted-disk-topic"
    message_content = "This data is being written to a topic initialized from disk!"
    print(f"[*] Sending Produce Request for '{topic_name}'...")
    print(f"    (If the server crashes or returns Error 3, the disk parser failed!)")
    
    records_payload = message_content.encode('utf-8')
    partition_body = struct.pack('>i', 0) + encode_varint(len(records_payload) + 1) + records_payload + b'\x00'
    topic_produce_body = encode_compact_string(topic_name) + encode_varint(2) + partition_body + b'\x00'
    produce_body = encode_varint(0) + struct.pack('>hi', 1, 1000) + encode_varint(2) + topic_produce_body + b'\x00' + b'\x00'
    
    req = build_request_frame(0, 11, 102, produce_body)
    resp = send_and_receive(sock, req)
    
    corr_id = struct.unpack('>i', resp[:4])[0]
    offset = 4
    _, offset = decode_varint(resp, offset)
    topics_count, offset = decode_varint(resp, offset)
    topics_count -= 1
    
    success = False
    for _ in range(topics_count):
        t_name, offset = decode_compact_string(resp, offset)
        parts_count, offset = decode_varint(resp, offset)
        parts_count -= 1
        for _ in range(parts_count):
            p_index, err, base_offset = struct.unpack('>ihq', resp[offset:offset+14])[0:3]
            offset += 22
            _, offset = decode_varint(resp, offset)
            _, offset = decode_varint(resp, offset)
            if err == 0:
                print(f"[SUCCESS] Produce succeeded! Error: {err}")
                print(f"[SUCCESS] The broker successfully read the topic from disk on boot!")
                success = True
            else:
                print(f"[-] Produce Failed! Error Code: {err} (Expected 0)")
        _, offset = decode_varint(resp, offset)

    sock.close()
    
    if not success:
        exit(1)

if __name__ == "__main__":
    run_test()
