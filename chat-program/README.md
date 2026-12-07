# CLI chat program
This is a simpleCLI chat application built using slectors module in python. The server accepts multiple clients and assigns each on an ID. The server then broadcasts each client's message to all the other connected clients.

The server is using an IPv4 TCP socket. To connect clients on the same host, use 127.0.0.1 as the IP address.

## Run the server
```bash
python3 server.py <ip> <port>
```

## Run a client
```bash
python3 client.py <ip> <port>
```