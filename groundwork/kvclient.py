# kvclient.py
# @akhalilli
# KV client
####################


import transport
from socket import *
import json

def send_request(sock, request):
    msg = json.dumps({'result': request}).encode('utf-8')
    return transport.send_message(sock, msg)

def recv_response(sock):
    msg = transport.recv_message(sock)
    resp =  json.loads(msg.decode('utf-8'))
    return resp['result']


class KVClient:
    def __init__(self, address):
        self.address = address
        
    def do_rpc(self, request):
        s = transport.make_connection(self.address)
        send_request(s, request)
        resp = recv_response(s)
        s.close()
        return resp
    
    def get(self, key):
        request = {'method': 'get', 'key': key}
        return self.do_rpc(request)

    def set(self, key, value):
        request = {'method': 'set', 'key': key, 'value':value}
        return self.do_rpc(request)

    def delete(self, key):
        request = {'method': 'delete', 'key': key}
        return self.do_rpc(request)


def main(argv):
    if len(argv) == 1:
        raise SystemExit("Usage: kvclient.py [get|set|delete] key [value]")
    kv = KVClient(('localhost', 15000))
    if argv[1] == 'get':
        resp = kv.get(argv[2])
    elif argv[1] == 'set':
        resp = kv.set(argv[2], argv[3])
    elif argv[1] == 'delete':
        resp = kv.delete(argv[1])
    else:
        raise SystemExit("Bad Command")
    
    if resp:
        print(resp)

if __name__ == "__main__":
    import sys
    main(sys.argv)