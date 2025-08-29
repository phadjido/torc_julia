### implementing torc for julia

#### examples: becoming familiar with julia 
#### torc: implementation of the runtime library
#### demo: torc examples


### Installation of required Julia packages

```
import Pkg; 
Pkg.add("ConcurrentCollections");
Pkg.add("MPI")
```

### Execution of examples

`julia ex00_masterworker.jl`: one process, one worker thread
`mpirun -n 1 julia -t 1 ex00_masterworker.jl`: one process, one worker thread
`mpirun -n 2 julia -t 2 ex00_masterworker.jl`: two processes, server thread + one worker thread
`mpirun -n 2 julia -t 3 ex00_masterworker.jl`: two processes, server thread + two worker threads
`mpirun -n 2 julia -t 1 ex00_masterworker.jl`: two processes, server thread: invalid case



