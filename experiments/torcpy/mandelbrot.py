import torcpy as torc
import numpy as np
import matplotlib.pyplot as plt
from matplotlib import colors
from time import perf_counter as time

WIDTH = 1400
HEIGHT = 1000
MAX_ITER = 10000
NUM_TASKS = 150
ROWS_PER_TASK = HEIGHT // NUM_TASKS

def block_mandelbrot(y_start, y_end, width, height, max_iter = 5000):
    x = np.linspace(-2.0, 1.0, width)
    y = np.linspace(-1.0, 1.0, height)[y_start:y_end]
    block = np.zeros((y_end - y_start, width))

    for i, yi in enumerate(y):
        for j, xj in enumerate(x):
            z = 0
            c = complex(xj, yi)
            count = 0
            while abs(z) <= 2 and count < max_iter:
                z = z*z + c
                count += 1
           
            if count < max_iter:
                block[i, j] = count + 1 - np.log(np.log(abs(z)))/np.log(2)
            else:
                block[i, j] = count
    return block

def main():

    tasks = []

    st_time = time()

    for i in range(NUM_TASKS):
        y_start = i * ROWS_PER_TASK
        y_end = (i + 1) * ROWS_PER_TASK if i < NUM_TASKS - 1 else HEIGHT
        task = torc.submit(block_mandelbrot, y_start, y_end, WIDTH, HEIGHT, MAX_ITER)
        tasks.append(task)

    torc.wait()
    end_time = time()

    blocks = [t.result() for t in tasks]
    image = np.vstack(blocks)

    gy, gx = np.gradient(image)
    intensity = np.sqrt(gx**2 + gy**2)
    shaded = np.clip(image - 0.5 * intensity, 0, MAX_ITER)

    cmap = plt.get_cmap('magma')
    norm = colors.Normalize(vmin = 0, vmax = shaded.max())
    mapper = plt.cm.ScalarMappable(norm = norm, cmap = cmap)
    colored_image = mapper.to_rgba(shaded, bytes = True)

    plt.imsave("mandelbrot_python.png", colored_image)

    print(f"img saved successfully -> 'mandelbrot_python.png'")
    print(f"total time: {end_time - st_time:.3f} secs")

torc.start(main)