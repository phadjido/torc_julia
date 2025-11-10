import numpy
import torcpy as torc
from mpi4py import MPI

N = 10
A = numpy.zeros(N, dtype = numpy.int64)


def bcast_task():
    global A
    comm = MPI.COMM_WORLD
    comm.Bcast([A, MPI.DOUBLE])


def work():
    global A
    print(f"node: {torc.node_id()} -> A = {A}")


def main():
    global A

    for i in range(0, N):
        A[i] = 100*i

    torc.spmd(bcast_task) 

    torc.spmd(work)


if __name__ == '__main__':
    torc.start(main)