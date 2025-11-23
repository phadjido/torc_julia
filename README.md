## Build ArgoDSM

To build the ArgoDSM library:

```bash
cd argoDSM
chmod +x build.sh
./build.sh
```

The compiled libs will be placed in:

```
src/argodsm/lib/
```

---

## Run Examples
```bash
export ARGO_PRINT_STATISTICS=0 # optionally disable argoDSM runtime statistics
mpiexecjl -np <num_procs> julia --project=~/<project_name> --threads <num_threads> ./julia/examples/<example>.jl
```

Replace:

* `<num_procs>`/`<num_threads>` with the desired procs_num/threads_num
* `<project_name>` with the dir containing your `Project.toml`
* `<example>.jl` with the example filename (e.g., `argo_dsm.jl`)
