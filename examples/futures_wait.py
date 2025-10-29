# shows that wait returns the same Future objects as submit
# in torcpy, wait() creates new (TaskT) objects; it should return the same future objects as submit (see comment -> wait funcs [runtime.jl])
# # this is already supported in torcjulia (see comment -> wait funcs [runtime.jl])
from concurrent.futures import ThreadPoolExecutor, wait

def square(x):
    import time
    time.sleep(1)
    return x**2

with ThreadPoolExecutor() as executor:
    fut1 = executor.submit(square, 3)
    fut2 = executor.submit(square, 5)

    print(f"future 1: {fut1} with id {hex(id(fut1))}")

    done, not_done = wait([fut1])
    done_fut = next(iter(done))
    print(f"response of wait for future 1: {done_fut} with id {hex(id(done_fut))}")