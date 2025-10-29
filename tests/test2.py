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
    n = 42
    start_time = time_()
    result = fib(n)
    end_time = time_()
    print(f"Result {{fib({n})}}: {result}")
    print(f"Total time {{fib({n})}}: {end_time - start_time:.5f} seconds")
    



if __name__ == "__main__":
    torc.start(main)