# torcjulia: Supporting hybrid task-based parallelism in Julia 🚀 

**torcjulia** is a **high-level**, **platform-agnostic**, and **adaptive load balancing** framework for efficient and flexible **task parallelism** in Julia. Built on top of **MPI** and **Julia's multithreading**, torcjulia supports both shared and distributed memory systems. Inspired by Python’s [concurrent.futures][concurrent-futures-link] module, its modern and intuitive API allows engineers from diverse fields (e.g., Data Science, Machine Learning) to easily leverage Julia’s parallelism, scaling seamlessly from a single workstation to clusters and supercomputers.

## Table of Contents
* [About](#about)
  * [Task Parallelism](#task-parallelism)
  * [Parallel Programming in Julia and Related Work](#parallel-programming-in-julia-and-related-work)
  * [torcjulia](#torcjulia)
* [Installation](#installation)

## About

### Task Parallelism
As the silicon semiconductor technology approaches its physical limits, the ever-growing demand for processing power has made multicore processors the de-facto standard. **Task-based parallelism** has been established as one of the two primary paradigms for code parallelization, where asynchronous tasks, whether completely decoupled or part of an algorithm, irregular or not, are launched at different levels of parallelism and distributed across the available processing units of a local machine, a cluster or a supercomputer. 

The runtime task scheduler takes the responsibility of assigning the spawned tasks to these units, allowing programmers to concentrate on expressing the **inherent parallelism** of algorithms without needing to consider the underlying hardware details. Therefore, as hardware and software heterogeneity continuously increases in modern parallel computing platforms, task parallelism, and more specifally **nested fork-join parallelism**, provides a simple and intuitive way to express **dynamic parallelism at a fine-grained level** across their hierarchical architectures, making it particularly well-suited for heterogeneous workloads.

Typical use cases for task-based parallelism include:

- Applying the same function to different data
- Parametric and grid searching (e.g., hyperparameter tuning in ML)
- Algorithms in numerical optimization and Bayesian uncertainty quantification
- Monte Carlo simulations and ensemble-based computations
- Parallel data fetching and preprocessing of large-scale image, video, or tabular datasets
- Real-time data analytics and streaming computations

### Parallel Programming in Julia and Related Work
Although Julia is a **flexible dynamic language**, some of its supported features such as **type inference**, **multiple dispatch** and **interoperability** along with the **just-in-time (JIT) compilation** (thanks to the **LLVM compiler** infrastructure), and optional **ahead-of-time (AOT) compilation** allow it to achieve performance close to that of traditional statically-typed languages. 

Therefore, Julia provides a unified environment suitable for rapid prototyping as well as performance-critical applications, **making it one of the preferred choices for scientific computing**. It remains accessible to users familiar with high-level languages/platforms such as Python, R, and MATLAB, and, as a consequence, its user community has grown rapidly in recent years. Given its focus on high-performance computing, Julia is **inherently designed to support various parallel computing paradigms**, offering a powerful platform for developing **scalable**, **flexible** and **user-friendly task-based runtime systems**. 

For **shared-memory programming**, Julia provides **multithreading** through the [Threads][Threads-link] submodule, which is included in the [Base][Base-link] standard module. Tasks are launched with the [@spawn][Threads-spawn-link] macro and their completion can be awaited using the [wait][wait-link] function. Alternatively, calling [fetch()][fetch-link] will wait for the corresponding task to complete and return its result. This makes task-based parallelism **straightforward** to implement for shared-memory programming in Julia, facilitating easy concurrency **without explicit management of thread creation and synchronization**. Threads' pinning are handled automatically by Julia’s scheduler, but libraries like [ThreadPinning][ThreadPinning-link] allow for explicit control when needed.

Regarding **distributed-memory computing**, Julia provides the [Distributed][Distributed-link] module, as part of its standard library, that enables **parallel computing across multiple processes**, either on a **single machine** or across **a network of machines**. Its core functionality is based on two primitives: (a) **remote references** and (b) **remote calls**, with communication implemented using a **one-sided message passing** pattern. Task-based parallelism is directly supported via the [@spawnat][Distributed-spawnat-link] macro and the corresponding [fetch][fetch-link] and [wait][wait-link] functions. Task execution is handled by **worker processes**. By convention, all processes in Julia except the one that corresponds to the interactive session are considered workers.

However, the aforementioned paradigms follow **different parallelism approaches** and employ **different APIs**, which can pose challenges when used in **heterogeneous computing environments**. As a result, combining multithreading and multiprocessing efficiently within the context of task-based parallelism becomes quite difficult, making it **inaccessible for users without HPC expertise**. 

To address this, in 2024, ***Rabab Alomairy et al.*** released [Dagger][Dagger-link], an open-source unified framework for task scheduling and execution across heterogeneous environments. Implemented on top of Distributed module, Dagger **simplifies the development of computational workflows in Julia**, particularly for distributed systems with diverse accelerators. Heavily inspired by [Dask][Dask-link], its core functionality relies on a **directed acyclic graph (DAG)** task scheduler that allocates tasks **dynamically**.  

Nevertheless, Dagger exhibits several shortcomings, particularly with respect to performance. First, our experiments revealed that its automatically generated DAG is **not always computationally optimal**. Furthermore, it does not efficiently support **hybrid task-based parallelism**. Moreover, although Dagger provides mechanisms for pinning tasks to available workers, it lacks support for **task prioritization**. In addition, Dagger lacks native support for the **traditional MPI-based Single Program Multiple Data (SPMD) model** and, apart from the Map operation, does not provide other well-established **parallel algorithmic skeletons** (e.g., MapReduce, MapPairs, Scan).

### torcjulia
The proposed framework, **torcjulia**, constitutes a **platform-agnostic**, **adaptive load balancing** library that orchestrates the scheduling of tasks on both **shared and distributed memory platforms**, adopting a **hybrid multi-level nested paralllelism scheme**. Unlike Dagger, which is built on the Distributed module, torcjulia is implemented on top of the [MPI.jl][MPI.jl-link] package, the standard Julia wrapper for the portable MPI message passing system. For multithreading, it leverages the capabilities provided by Julia’s [Threads][Threads-link] submodule. To our knowledge, torcjulia is the first task-based engine written entirely in Julia, built on top of MPI, that supports **hybrid parallelism** and offers a **Pythonic API** inspired by established frameworks.

The key features of the proposed task-based runtime system are as follows:

- Offers a unified approach for expressing and executing hybrid task-based parallelism on both shared and distributed memory platforms, including clusters and supercomputers

- Supports lightweight multi-level nested parallelism

- Employs a sequential programming model, allowing developers to write straightforward Julia code annotated for asynchronous parallel tasks

- Supports both task pinning and task prioritization, enabling tasks to be executed according to user-defined requirements

- Supports adaptive load balancing via a task stealing mechanism at all levels of parallelism

- Supports a wide range of parallel algorithmic skeletons, including Map (also AsyncMap), Filter, Reduce, MapReduce, and MapPairs

- Takes advantage of MPI internally in a transparent to the user way but also allows the use of legacy MPI code at the application level

- Automatically detects and handles data dependencies between tasks 

- Supports inter-process communication via explicit MPI calls or Distributed Shared Memory: MPI Windows are used for intra-node (single-node) cases, while [argoDSM][argoDSM-link] integration allows inter-node (multi-node) shared memory. All associated complexity is fully abstracted from the user

- Allows direct switching to the typical SPMD execution mode that is natively supported by MPI

- Adopts an API similar to that of [Python Enhancement Proposal (PEP) 3148][PEP3148-link], allowing tasks to be spawned and joined with the submit and wait calls 

## Installation and Usage

### Installation 

Prerequisites: **Julia 1.6** or newer (recommended 1.10 – 1.11)

Begin by cloning the repository to your local machine and navigate to project's root folder:
```bash
git clone https://github.com/phadjido/torc_julia.git
cd torc_julia
``` 

Now, dependencies of torcjulia can be installed using the Julia package manager. Enter the Pkg REPL mode by typing "]" in the Julia REPL and then run:
```julia
pkg> activate .
pkg> instantiate
```

>[!NOTE]
> The main dependencies of torcjulia are ConcurrentCollections, Crayons, DataStructures, Match, MPI, and ThreadPinning. Colors, ColorScheme, Dagger, Distributions, FileIO, Images, and LoggingExtras are required by some examples and test cases.






[concurrent-futures-link]: https://docs.python.org/3/library/concurrent.futures.html#module-concurrent.futures
[Threads-link]: https://docs.julialang.org/en/v1/base/multi-threading/
[Base-link]: https://docs.julialang.org/en/v1/base/base/#Base
[Threads-spawn-link]: https://docs.julialang.org/en/v1/base/multi-threading/#Base.Threads.@spawn
[wait-link]: https://docs.julialang.org/en/v1/base/parallel/#Base.wait
[fetch-link]: https://docs.julialang.org/en/v1/base/parallel/#Base.fetch-Tuple{Task}
[ThreadPinning-link]: https://carstenbauer.github.io/ThreadPinning.jl/stable/
[Distributed-Link]: https://docs.julialang.org/en/v1/stdlib/Distributed/#man-distributed
[Distributed-spawnat-link]: https://docs.julialang.org/en/v1/stdlib/Distributed/#Distributed.@spawnat
[Dagger-link]: https://ieeexplore.ieee.org/document/10938467
[Dask-link]: https://github.com/dask/dask
[MPI.jl-link]: https://juliaparallel.org/MPI.jl/stable/
[argoDSM-link]: https://github.com/etascale/argodsm
[PEP3148-link]: https://peps.python.org/pep-3148/