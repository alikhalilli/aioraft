from socket import *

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

