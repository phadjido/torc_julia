import time
import numpy
import torc
import math
from functools import partial

def slave(inp):
    time.sleep(1)
    out=math.sqrt(inp)
    print("slave inp={:.3f}, out={:.3f} ...on node {:d}".format(inp, out, torc.torc_node_id()), flush=True)
    return out

def main():
    t_all = []

    t0=torc.torc_gettime()
    ntasks = 4

    sequence = range(1,ntasks+1)

    #t_all = list([torc.torc_task(-1, slave, x) for x in sequence])
    #t_all = list(map(partial(torc.torc_task,-1,slave),sequence))

    for i in sequence:
        task = torc.torc_task(-1, slave, i)
        t_all.append(task)

    torc.torc_waitall()
    t1=torc.torc_gettime()

    for task in t_all:
        print("Received: sqrt({0:.3f})={1:.3f}".format(task["inp"], task["out"]))

    print("Elapsed time={:.2f} s".format(t1-t0))

if __name__ == '__main__':

    torc.torc_init()
    torc.torc_launch(main)
    torc.torc_finalize()
