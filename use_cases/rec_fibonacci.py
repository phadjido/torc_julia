import torcpy as torc
from time import perf_counter as time

FIBONACCI_NUMS = 42
THRES = 30

def fib(n: int) -> int:
    if n == 0:
        return 0
    elif n == 1:
        return 1
    elif n < THRES:
        return fib(n - 1) + fib(n - 2)
    else:
        task1 = torc.submit(fib, n - 1)
        task2 = torc.submit(fib, n - 2)
        torc.wait()
        return task1.result() + task2.result()

def main():
    start_time = time()
    result = fib(FIBONACCI_NUMS)
    end_time = time()

    print(f"fib({FIBONACCI_NUMS}) -> {result}")
    print(f"total time: {end_time - start_time:.5f} secs")

if __name__ == "__main__":
    torc.start(main)
