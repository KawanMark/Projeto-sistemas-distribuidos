import zmq


def main():
    context = zmq.Context()
    xsub = context.socket(zmq.XSUB)
    xpub = context.socket(zmq.XPUB)

    xsub.bind("tcp://*:5557")
    xpub.bind("tcp://*:5558")

    print("[PUBSUB_PROXY] xsub=tcp://*:5557 xpub=tcp://*:5558", flush=True)
    zmq.proxy(xsub, xpub)


if __name__ == "__main__":
    main()
