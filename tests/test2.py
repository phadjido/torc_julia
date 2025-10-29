import torcpy as torc
from time import perf_counter as time_  


def fib(n):
    if n == 0:
        result = 0
    elif n == 1:
        result = 1
    else:
        n_1 = n - 1
        n_2 = n - 2
        if n < 30:
            result1 = fib(n_1)
            result2 = fib(n_2)
            result = result1 + result2
        else:
            task1 = torc.submit(fib, n_1)
            task2 = torc.submit(fib, n_2)
            torc.wait()
            result = task1.result() + task2.result()
    
    

    return result


def main():
    n = 40
    t1 = time_()
    result = fib(n)
    print(f"total time for fib({n}) = {time_() - t1:.4f} sec")
    print(f"fib({n}) = {result}")


if __name__ == "__main__":
    torc.start(main)