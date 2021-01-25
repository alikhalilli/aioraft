##############
# transport.py
# 
# @akhalilli
# 2021 
###############

import struct
from socket import *

"""
    [header][body]
    [version][size][body]
"""

version = 0b1


def _recv_by(sock, sz:int) -> bytes:
    final_payload = bytearray()
    while sz > 0:
        payload = sock.recv(sz)
        if not payload:
            raise EOFError()
        final_payload.extend(payload)
        sz -= len(payload)
    return final_payload

def send_message(s, msg: bytes):
    encoded = bytearray()
    encoded[0:] = struct.pack('>B', version)
    encoded[1:] = struct.pack('>I', len(msg))
    encoded[5:] = msg
    s.sendall(encoded)

def recv_message(s) -> bytes:
    msg = _recv_by(s, 10)
    version = struct.unpack('>B', msg[:1])
    sz = struct.unpack('>I', msg[1:5])
    body = struct.unpack('>{sz}s', msg[5:sz])
    return body

def accept_connection(addr):
    sock = socket(AF_INET, SOCK_STREAM)
    sock.setsockopt(SOL_SOCKET, SO_REUSEADDR, True)
    sock.bind(addr)
    sock.listen()
    client, addr = sock.accept()
    sock.close()
    return client

def make_connection(addr):
    sock = socket(AF_INET, SOCK_STREAM)
    sock.connect(addr)
    return sock

def message_test():
    import threading
    import time

    def server():
        s = accept_connection(('', 15000))
        try:
            while True:
                msg = recv_message(s)
                send_message(s, msg)
        except EOFError:
            pass

    threading.Thread(target=server).start()
    time.sleep(1)
    
    s = make_connection(('localhost', 15000))

    for n in range(0, 9):
        print("Testing: ", 10**n)
        msg = b'x'*(10**n)
        send_message(s, msg)
        resp = recv_message(s)
        assert msg == resp
    s.close()

if __name__ == "__main__":
    message_test()