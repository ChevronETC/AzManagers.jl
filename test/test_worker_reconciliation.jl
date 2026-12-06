using AzManagers, Dates, Distributed, JSON, Logging, Test

module WorkerRecoveryFixture
using AzManagers: ScaleSet
using Distributed: ProcessExitedException
using Logging

mutable struct Worker
    id::Int
    config::NamedTuple
    state::Symbol
end

const registry = Dict{Int,Worker}()
const removed = Int[]
const pending_calls = Dict{Int,Channel{Nothing}}()

module Distributed
using ..WorkerRecoveryFixture: Worker, registry, removed, pending_calls, ProcessExitedException
const map_pid_wrkr = registry
const W_TERMINATED = :terminated
const W_TERMINATING = :terminating
set_worker_state(worker, state) = (worker.state = state)
function deregister_worker(pid)
    pop!(registry, pid)
    push!(removed, pid)
    pending = pop!(pending_calls, pid, nothing)
    pending === nothing || close(pending, ProcessExitedException(pid))
    nothing
end
nprocs() = length(registry) + 1
end

mutable struct Manager
    scalesets::Dict{ScaleSet,Int}
    pending_down::Dict{ScaleSet,Set{String}}
    lock::ReentrantLock
    nretry::Int
    verbose::Int
end

const manager = Manager(Dict{ScaleSet,Int}(), Dict{ScaleSet,Set{String}}(), ReentrantLock(), 1, 0)
const inventory = Dict{ScaleSet,Vector{Dict{String,Any}}}()
const capacities = Dict{ScaleSet,Int}()
const queries = Ref(0)
const fail_capacity = Ref(false)
const before_list = Ref{Function}(() -> nothing)
azmanager() = manager
scalesets(value) = value.scalesets
pending_down(value) = value.pending_down
nprocs() = Distributed.nprocs()
nworkers_provisioned() = sum(values(manager.scalesets))
logerror(error, level) = @logmsg level "fixture capacity query failed" exception=error
function list_scaleset_vms(value, scaleset)
    before_list[]()
    inventory[scaleset]
end
function scaleset_capacity(value, subscription, group, name, nretry, verbose)
    queries[] += 1
    fail_capacity[] && error("injected Azure capacity failure")
    capacities[ScaleSet(subscription, group, name)]
end
end

const RECOVERY = WorkerRecoveryFixture
source = Meta.parse(read(joinpath(@__DIR__, "..", "src", "AzManagers.jl"), String))
for statement in source.args[3].args
    definition = statement isa Expr && statement.head === :macrocall &&
        statement.args[end] isa Expr && statement.args[end].head === :function ?
        statement.args[end] : statement
    if definition isa Expr && definition.head === :function &&
            definition.args[1] isa Expr && definition.args[1].head === :call &&
            definition.args[1].args[1] in (:prune_cluster, :scaleset_sync)
        Core.eval(RECOVERY, definition)
    end
end

function recovery_fixture()
    empty!(RECOVERY.registry)
    empty!(RECOVERY.removed)
    empty!(RECOVERY.pending_calls)
    empty!(RECOVERY.manager.scalesets)
    empty!(RECOVERY.manager.pending_down)
    empty!(RECOVERY.inventory)
    empty!(RECOVERY.capacities)
    RECOVERY.queries[] = 0
    RECOVERY.fail_capacity[] = false
    RECOVERY.before_list[] = () -> nothing
    scaleset = AzManagers.ScaleSet("test-subscription", "test-group", "test-scaleset")
    RECOVERY.manager.scalesets[scaleset] = 2
    RECOVERY.capacities[scaleset] = 1
    RECOVERY.inventory[scaleset] = [Dict{String,Any}("name" => "healthy-vm",
        "properties" => Dict("provisioningState" => "Succeeded"))]
    scaleset
end

function worker_metadata(name, instance; decoded=true, group="test-group")
    metadata = Dict("subscriptionid" => "test-subscription", "resourcegroup" => group,
        "scalesetname" => "test-scaleset", "instanceid" => instance, "name" => name)
    decoded ? JSON.parse(JSON.json(metadata)) : metadata
end

@testset "Worker pruning accepts JSON metadata and wakes pending calls" begin
    for decoded in (false, true)
        recovery_fixture()
        healthy = worker_metadata("healthy-vm", "1"; decoded)
        missing = worker_metadata("missing-vm", "2"; decoded)
        unrelated = worker_metadata("unrelated-vm", "3"; group="other-group")
        RECOVERY.registry[2] = RECOVERY.Worker(2, (; userdata=healthy), :running)
        RECOVERY.registry[3] = RECOVERY.Worker(3, (; userdata=missing), :running)
        RECOVERY.registry[4] = RECOVERY.Worker(4, (; userdata=unrelated), :running)
        pending = Channel{Nothing}(1)
        RECOVERY.pending_calls[3] = pending
        with_logger(NullLogger()) do
            RECOVERY.prune_cluster()
        end
        @test RECOVERY.removed == [3]
        @test Set(keys(RECOVERY.registry)) == Set([2, 4])
        @test !isopen(pending)
        if !isopen(pending)
            @test_throws ProcessExitedException take!(pending)
        end
        @test RECOVERY.registry[2].config.userdata === healthy
        @test RECOVERY.registry[4].config.userdata === unrelated
    end
end

@testset "Worker pruning tolerates concurrent deregistration" begin
    recovery_fixture()
    RECOVERY.registry[2] = RECOVERY.Worker(2, (; userdata=worker_metadata("healthy-vm", "1")), :running)
    RECOVERY.registry[3] = RECOVERY.Worker(3, (; userdata=worker_metadata("missing-vm", "2")), :running)
    RECOVERY.before_list[] = () -> RECOVERY.Distributed.deregister_worker(3)
    with_logger(NullLogger()) do
        RECOVERY.prune_cluster()
    end
    @test RECOVERY.removed == [3]
    @test Set(keys(RECOVERY.registry)) == Set([2])
end

@testset "Forced capacity refresh bypasses matching stale bookkeeping" begin
    scaleset = recovery_fixture()
    RECOVERY.registry[2] = RECOVERY.Worker(2, (; userdata=worker_metadata("healthy-vm", "1")), :running)
    RECOVERY.manager.pending_down[scaleset] = Set(["2"])
    RECOVERY.scaleset_sync()
    @test RECOVERY.queries[] == 0
    @test RECOVERY.manager.scalesets[scaleset] == 2
    RECOVERY.scaleset_sync(; force=true)
    @test RECOVERY.queries[] == 1
    @test RECOVERY.manager.scalesets[scaleset] == 1

    RECOVERY.manager.scalesets[scaleset] = 2
    RECOVERY.fail_capacity[] = true
    logger = Test.TestLogger(min_level=Logging.Error)
    with_logger(logger) do
        @test_throws ErrorException RECOVERY.scaleset_sync(; force=true)
    end
    @test RECOVERY.manager.scalesets[scaleset] == 2
    @test !islocked(RECOVERY.manager.lock)
    @test any(record -> record.level == Logging.Error, logger.logs)
end
