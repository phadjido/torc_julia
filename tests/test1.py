import time
import torcpy as torc
import threading

def work(x):
    time.sleep(0.02)
    y = x**2
    print(f"work inp={x}, out={y} ... on node {torc.node_id()} worker {torc.worker_id()} thread {threading.get_ident()}")
    return y

def main():
    ntasks = 128
    sequence = range(1, ntasks + 1)

    task_objects = []
    for i in sequence:
        t = torc.submit(work, i)
        task_objects.append(t)

    torc.wait()

torc.start(main)
