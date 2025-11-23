module argoSDMBindings

export argo_init, argo_finalize, argo_node_id, argo_number_of_nodes, argo_barrier, collective_alloc, argoDSM_INITIALIZED

using Base: Ptr, Csize_t, Cint, Cvoid
using Libdl

const libargo_path   = joinpath(@__DIR__, "lib", "libargo.so")
const libbackend_path = joinpath(@__DIR__, "lib", "libargobackend-mpi.so")

const _libargo_loaded = Ref(false)
const argoDSM_INITIALIZED = Ref(false)

function ld_libargo()
    if !_libargo_loaded[]
        Libdl.dlopen(libbackend_path, Libdl.RTLD_GLOBAL)
        Libdl.dlopen(libargo_path, Libdl.RTLD_GLOBAL)
        _libargo_loaded[] = true
    end
end

function argo_init(mem::Int, cache::Int)
    ld_libargo()
    if !argoDSM_INITIALIZED[]
        ccall((:argo_init, libargo_path), Cvoid, (Csize_t, Csize_t), mem, cache)
         argoDSM_INITIALIZED[] = true
    end
end

function argo_finalize()
    if argoDSM_INITIALIZED[]
        ccall((:argo_finalize, libargo_path), Cvoid, ())
       argoDSM_INITIALIZED[]  = false
    end
end
atexit(argo_finalize)


function argo_node_id()::Int
    ld_libargo()
    ccall((:argo_node_id, libargo_path), Cint, ())
end

function argo_number_of_nodes()::Int
    ld_libargo()
    ccall((:argo_number_of_nodes, libargo_path), Cint, ())
end

function argo_barrier(tag::Int)
    ld_libargo()
    ccall((:argo_barrier, libargo_path), Cvoid, (Cint,), tag)
end

function collective_alloc(bytes::Int)::Ptr{Cvoid}
    ld_libargo()
    ptr = ccall((:collective_alloc, libargo_path), Ptr{Cvoid}, (Csize_t,), bytes)
    if ptr == C_NULL
        error("ArgoDSM collective allocation failed for $bytes bytes")
    end
    return ptr
end

end