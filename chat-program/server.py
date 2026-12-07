import socket
import sys
import selectors
import types

#sel keeps track of sockets and tells the program when they're ready for reading and writing
sel = selectors.DefaultSelector()

# HOST = "127.0.0.1"
# PORT = 7777

HOST, PORT = sys.argv[1], int(sys.argv[2])
clients = {} #{sock: data}
id = 1

"""
    create and register the listening socket for new connections
    registering it for event_read means that the selector will report when a client is ready to be accepted
"""
lsock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
lsock.bind((HOST, PORT))
lsock.listen()
print(f"Listening on {(HOST, PORT)}")

"""
    to configure the socket in non-blocking mode so that
    they return immediately
"""
lsock.setblocking(False)
sel.register(lsock, selectors.EVENT_READ, data=None)

"""
    accept a new client
    conn is the new socket for the new client
    conn is to be registered for both reading and writing
"""
def accept_wrapper(sock):
    conn, addr = sock.accept()
    global id
    client_id = id
    id += 1
    print(f"Accepted connection from client{client_id}: {addr}")
    conn.setblocking(False)
    #using byte string b"" because sockets send and receive bytes
    data = types.SimpleNamespace(client_id=client_id, addr = addr, outb= f"ID: {client_id}\n".encode("utf-8"))
    events = selectors.EVENT_READ | selectors.EVENT_WRITE
    sel.register(conn, events, data=data)
    clients[conn] = data

def service_connection(key, mask): 
    sock = key.fileobj
    data = key.data
    if (mask & selectors.EVENT_READ):
        #append any data, that is to be read to data.outb to send later
        recv_data = sock.recv(1024)  
        if recv_data:
            formatted_data = f"client{data.client_id}: {recv_data.decode("utf-8").strip()}\n".encode("utf-8")
            broadcast(sock, formatted_data)
        else:
            """
                if no data is received, closer the server socket as
                client has closed their socket as well.
                to avoid monitoring by .select(), call sel.unregister() before closing
            """
            print(f"Closing connection to client{data.client_id}: {data.addr}")
            clients.pop(sock, None)
            sel.unregister(sock)
            sock.close()
    if (mask & selectors.EVENT_WRITE):
        if (data.outb):
            #to discard the bytes sent
            sent = sock.send(data.outb)
            data.outb = data.outb[sent:]
        if (not data.outb):
            #stop watching for event_write, once the buffer is empty
            sel.modify(sock, selectors.EVENT_READ, data=data)

#for sending messages to every client except the sender
def broadcast(sender, message):
    for sock, data in clients.items():
        if sock is not sender:
            data.outb += message
            #tell the selector to notify when this client is ready to receive
            sel.modify(sock, selectors.EVENT_READ | selectors.EVENT_WRITE, data=data)

try:
    while True:
        """
            sel.select() blocks until there are sockets ready for i/o.
            it returns a list of tuples, one for each socket.
            each tuple contains (key, mask).

            key.fileobj is the socket object,
            mask is the event bitmask of the operations that are ready
        """
        events = sel.select(timeout=None)
        for key, mask in events:
            if key.data is None:
                #when the ready socket is the listener
                accept_wrapper(key.fileobj)
            else:
                #for a client socket that has already been accepted
                service_connection(key,mask)
except KeyboardInterrupt:
    print("Caught keyboard interrupt, exiting")
finally:
    sel.close()