import zmq

context = zmq.Context()
poller = zmq.Poller()

frontend = context.socket(zmq.ROUTER)
frontend.bind("tcp://*:5555")
poller.register(frontend, zmq.POLLIN)

backend = context.socket(zmq.DEALER)
backend.bind("tcp://*:5556")
poller.register(backend, zmq.POLLIN)

print("[BROKER] frontend=tcp://*:5555  backend=tcp://*:5556", flush=True)

while True:
    socks = dict(poller.poll())

    if socks.get(frontend) == zmq.POLLIN:
        message = frontend.recv_multipart()
        backend.send_multipart(message)

    if socks.get(backend) == zmq.POLLIN:
        message = backend.recv_multipart()
        frontend.send_multipart(message)
