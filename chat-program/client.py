"""
To ensure mutiple connections are being handled concurrently,
selector modules is used here to allow high level mutiplexing
"""

import socket
import sys
import selectors
import types

# HOST = "127.0.0.1" #server's hostname or IP address
# PORT = 7777 #server's port

sel = selectors.DefaultSelector()
def start_connections(HOST, PORT): 
    server_addr = (HOST, PORT)
    #create one socket per connection 
    
    print(f"Starting connection to {server_addr}")
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setblocking(False)
    #.connect would raise a BlockingIOError exception
    sock.connect_ex(server_addr)
    events = selectors.EVENT_READ | selectors.EVENT_WRITE
    data = types.SimpleNamespace(client_id=None, inb=b"", outb=b"")
    sel.register(sock, events, data=data)
    sel.register(sys.stdin, selectors.EVENT_READ, data="stdin")

    try:
        while True:
            events = sel.select(timeout=None)
            for key, mask in events:
                if key.data == "stdin":
                    msg = sys.stdin.readline().strip()
                    data.outb += f"{msg}\n".encode("utf-8")
                    sel.modify(sock, selectors.EVENT_READ | selectors.EVENT_WRITE, data=data)
                    sys.stdout.write(f"client{data.client_id}> ")
                    sys.stdout.flush()
                else:
                     service_connection(key, mask)
    except KeyboardInterrupt:
        print("Caught keyboard interrupt, exiting")
    finally:
        sel.close()       
        sock.close()

"""
    In order to close the connection, the client keeps track of the
    number of bytes received from the server.
    If the client doesn't close its end of the connection, the server
    doesn't close it as well.
"""

def service_connection(key, mask):
    sock = key.fileobj
    data = key.data
    if (mask & selectors.EVENT_READ):
        recv_data = sock.recv(1024)
        recv_data = recv_data.decode("utf-8").strip()
        if recv_data:
            text = recv_data
            if (text.startswith("ID: ")):
                data.client_id = text.split(":", 1)[1].strip()
                sys.stdout.write(f"client{data.client_id}> ")
                sys.stdout.flush()
            else:
                sys.stdout.write(f"\r{recv_data}\nclient{data.client_id}> ")
                sys.stdout.flush()
        else:
            print(f"Closing connection!")
            sel.unregister(sock)
            sock.close()
            sys.exit(0)
    if (mask & selectors.EVENT_WRITE):
        if (data.outb):
            #to discard the bytes sent
            sent = sock.send(data.outb)
            data.outb = data.outb[sent:]
        if (not data.outb):
            #stop watching for event_write, once the buffer is empty
            sel.modify(sock, selectors.EVENT_READ, data=data)

HOST, PORT = sys.argv[1], int(sys.argv[2])
start_connections(HOST, PORT)
