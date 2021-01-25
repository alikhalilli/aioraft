# kvserv.py
# @akhalilli
# A key-value server
####################


import transport
from socket import *
import json

def receive_request(sock):
    msg = transport.recv_message(sock)
    return json.loads(msg.decode('utf-8'))

def send_response(sock, resp):
    msg = json.dumps({'result': resp}).encode('utf-8')
    return transport.send_message(sock, msg)

class KVServer:
    def __init__(self, address):
        self.address = address
        
    def get(self, key):
        return self.data.get(key)
    
    def set(self, key, value):
        self.data[key] = value
        
    def delete(self, key):
        if key in self.data:
            del self.data[key]
        
    
    
    # Client/network implementation
    def handle_client(self, client):
        request = receive_request(client)
        method = request['method']
        resp = b'Error'
        if method == 'get':
            resp = self.get(request['key'])
        elif method == 'set':
            resp = self.set(request['key'], request['value'])
        elif method == 'delete':
            resp = self.delete(request['key'])
        print(f"Response: {resp}")
        send_response(client, resp)
        client.close()
        
        
    def run(self, address):
        sock = socket(AF_INET, SOCK_STREAM)
        sock.setsockopt(SOL_SOCKET, SO_REUSEADDR, True)
        sock.bind(address)
        sock.listen(1)
        while True:
            client, addr = sock.accept()
            print(f"Connection from {addr}")
            self.handle_client(client)
            
            
if __name__ ==  "__main__":
    serv = KVServer()
    serv.run(('', 15000))