from time import perf_counter as time_
import time
import torcpy as torc
import threading

def work(x):
    time.sleep(0.2)
    y = x**2
    print(f"work inp={x}, out={y} ... on node {torc.node_id()} worker {torc.worker_id()} thread {threading.get_ident()}")
    return y

def main():
    ntasks = 512
    sequence = range(1, ntasks + 1)

    t1 = time_()
    task_objects = []
    for i in sequence:
        t = torc.submit(work, i)
        task_objects.append(t)

    torc.wait()

    print(f"Total time: {time_() - t1}")

torc.start(main)
