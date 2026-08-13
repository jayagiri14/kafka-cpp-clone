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
    if api_key != 18: # ApiVersions uses Header v0 (no client_id, no tag buffer)
        header += encode_nullable_string("demo-client")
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

# Mapping of API Keys to Names for nice printing
API_KEY_NAMES = {
    0: "Produce",
    1: "Fetch",
    2: "ListOffsets",
    18: "ApiVersions",
    19: "CreateTopics",
    75: "DescribeTopicPartitions"
}

def run_demo():
    print("=" * 65)
    print("      KAFKA C++ CLONE LIVE INTERACTIVE DEMO (EXTENDED)")
    print("=" * 65)
    
    broker_address = ('localhost', 9092)
    print(f"[*] Connecting to C++ Broker at {broker_address[0]}:{broker_address[1]}...")
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect(broker_address)
        print("[+] Connected successfully!\n")
    except Exception as e:
        print(f"[-] Failed to connect: {e}")
        return

    # 1. API VERSIONS (HANDSHAKE)
    print(f"[*] [STEP 1] Sending ApiVersions Request to query supported APIs...")
    api_versions_body = encode_compact_string("python-demo") + encode_compact_string("1.0") + b'\x00'
    req = build_request_frame(18, 4, 100, api_versions_body)
    resp = send_and_receive(sock, req)
    
    corr_id, err_code = struct.unpack('>ih', resp[:6])
    offset = 6
    keys_count, offset = decode_varint(resp, offset)
    keys_count -= 1
    print(f"    [Response] Broker supports {keys_count} APIs:")
    for _ in range(keys_count):
        api_key, min_v, max_v = struct.unpack('>hhh', resp[offset:offset+6])
        offset += 6
        _, offset = decode_varint(resp, offset)
        api_name = API_KEY_NAMES.get(api_key, f"Unknown ({api_key})")
        print(f"      - {api_name} (Key {api_key}): v{min_v} to v{max_v}")
    print()

    # 2. CREATE TOPIC
    topic_name = "demo-topic"
    print(f"[*] [STEP 2] Sending CreateTopics Request for topic '{topic_name}'...")
    topic_body = encode_compact_string(topic_name) + struct.pack('>ih', 2, 1) + encode_varint(1) + encode_varint(1) + b'\x00'
    create_topics_body = encode_varint(2) + topic_body + struct.pack('>iB', 1000, 0) + b'\x00'
    
    req = build_request_frame(19, 5, 101, create_topics_body)
    resp = send_and_receive(sock, req)
    
    corr_id = struct.unpack('>i', resp[:4])[0]
    offset = 4
    _, offset = decode_varint(resp, offset)
    throttle_time = struct.unpack('>i', resp[offset:offset+4])[0]
    offset += 4
    topics_count, offset = decode_varint(resp, offset)
    topics_count -= 1
    
    for _ in range(topics_count):
        t_name, offset = decode_compact_string(resp, offset)
        error_code = struct.unpack('>h', resp[offset:offset+2])[0]
        offset += 2
        _, offset = decode_varint(resp, offset)
        num_parts, repl_factor = struct.unpack('>ih', resp[offset:offset+6])
        offset += 6
        _, offset = decode_varint(resp, offset)
        _, offset = decode_varint(resp, offset)
        status = "Created Successfully" if error_code == 0 else f"Error Code: {error_code} (36 = TopicAlreadyExists)"
        print(f"    [Topic Result] Name: {t_name} | Partitions: {num_parts} | Status: {status}")
    print()

    # 3. PRODUCE MESSAGE
    message_content = "Hello from Python live demo!"
    print(f"[*] [STEP 3] Sending Produce Request (writing payload: '{message_content}')...")
    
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
    for _ in range(topics_count):
        t_name, offset = decode_compact_string(resp, offset)
        parts_count, offset = decode_varint(resp, offset)
        parts_count -= 1
        for _ in range(parts_count):
            p_index, err, base_offset = struct.unpack('>ihq', resp[offset:offset+14])[0:3]
            offset += 22
            _, offset = decode_varint(resp, offset)
            _, offset = decode_varint(resp, offset)
            print(f"    [Produce Result] Partition: {p_index} | Offset Appended At: {base_offset} | Error: {err}")
        _, offset = decode_varint(resp, offset)
    print()

    # 4. LIST OFFSETS
    print(f"[*] [STEP 4] Sending ListOffsets Request to check high-water mark...")
    partition_body = struct.pack('>iq', 0, -1) + b'\x00' # timestamp -1 means latest offset
    topic_body = encode_compact_string(topic_name) + encode_varint(2) + partition_body + b'\x00'
    list_offsets_body = struct.pack('>ib', -1, 0) + encode_varint(2) + topic_body + b'\x00'
    
    req = build_request_frame(2, 7, 103, list_offsets_body)
    resp = send_and_receive(sock, req)
    
    corr_id = struct.unpack('>i', resp[:4])[0]
    offset = 4
    _, offset = decode_varint(resp, offset) # tag buffer
    throttle_time = struct.unpack('>i', resp[offset:offset+4])[0]
    offset += 4
    topics_count, offset = decode_varint(resp, offset)
    topics_count -= 1
    
    for _ in range(topics_count):
        t_name, offset = decode_compact_string(resp, offset)
        parts_count, offset = decode_varint(resp, offset)
        parts_count -= 1
        for _ in range(parts_count):
            p_index, err, timestamp, latest_offset = struct.unpack('>ihqq', resp[offset:offset+22])
            offset += 22
            _, offset = decode_varint(resp, offset)
            print(f"    [ListOffsets Result] Partition {p_index} High Watermark Offset is: {latest_offset}")
        _, offset = decode_varint(resp, offset)
    print()

    # 5. FETCH MESSAGE
    print(f"[*] [STEP 5] Sending Fetch Request to retrieve messages from partition 0...")
    topic_id = b'\x00' * 16
    partition_fetch = struct.pack('>iiqqi', 0, -1, 0, 0, 1024) + b'\x00'
    topic_fetch_body = topic_id + encode_compact_string(topic_name) + encode_varint(2) + partition_fetch + b'\x00'
    fetch_body = struct.pack('>iiibi', 0, 1, 1024, 0, 0) + struct.pack('>i', 0) + encode_varint(2) + topic_fetch_body + encode_varint(1) + b'\x00'
    
    req = build_request_frame(1, 11, 104, fetch_body)
    resp = send_and_receive(sock, req)
    
    corr_id = struct.unpack('>i', resp[:4])[0]
    offset = 4
    _, offset = decode_varint(resp, offset)
    throttle_time, err_code, sess_id = struct.unpack('>ihi', resp[offset:offset+10])
    offset += 10
    topics_count, offset = decode_varint(resp, offset)
    topics_count -= 1
    
    for _ in range(topics_count):
        offset += 16
        t_name, offset = decode_compact_string(resp, offset)
        parts_count, offset = decode_varint(resp, offset)
        parts_count -= 1
        for _ in range(parts_count):
            p_index, p_err, high_water, last_stable = struct.unpack('>ihqq', resp[offset:offset+22])[0:4]
            offset += 30
            _, offset = decode_varint(resp, offset)
            rec_len_plus_one, offset = decode_varint(resp, offset)
            records = b""
            if rec_len_plus_one > 1:
                rec_len = rec_len_plus_one - 1
                records = resp[offset:offset+rec_len]
                offset += rec_len
            _, offset = decode_varint(resp, offset)
            print(f"    [Fetch Result] Partition: {p_index} | Extracted Records: '{records.decode('utf-8', errors='ignore')}'")
        _, offset = decode_varint(resp, offset)

    print("\n" + "=" * 65)
    print("               DEMO COMPLETED SUCCESSFULLY!")
    print("=" * 65)
    sock.close()

if __name__ == "__main__":
    run_demo()
