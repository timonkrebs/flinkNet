/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

using FlinkNet.Runtime.Rpc.Local;

namespace FlinkNet.Runtime.Rpc;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// This interface serves as a factory interface for RPC services.
///
/// <code>
/// using IRpcSystem rpcSystem = IRpcSystem.Load();
/// await using IRpcService rpcService = rpcSystem.LocalServiceBuilder(configuration).CreateAndStart();
/// </code>
///
/// <para>PORT NOTE: only services within a process are ported so far. Those that are reachable from other
/// machines need a format for messages between .NET processes, since Java uses its own serialization for
/// them.</para>
/// </summary>
public interface IRpcSystem : IDisposable
{
    /// <summary>
    /// Returns a builder for an <see cref="IRpcService"/> that is only reachable from within this process.
    /// </summary>
    /// <param name="configuration">Flink configuration</param>
    /// <returns>rpc service builder</returns>
    IRpcServiceBuilder LocalServiceBuilder(Configuration configuration);

    /// <summary>Hook to cleanup resources, like common thread pools.</summary>
    void IDisposable.Dispose()
    {
    }

    /// <summary>
    /// Loads the RpcSystem.
    /// </summary>
    /// <returns>loaded RpcSystem</returns>
    static IRpcSystem Load() => Load(new Configuration());

    /// <summary>
    /// Loads the RpcSystem.
    /// </summary>
    /// <param name="config">Flink configuration</param>
    /// <returns>loaded RpcSystem</returns>
    static IRpcSystem Load(Configuration config)
    {
        ArgumentNullException.ThrowIfNull(config);
        return new LocalRpcSystem();
    }

    /// <summary>Builder for <see cref="IRpcService"/>.</summary>
    public interface IRpcServiceBuilder
    {
        /// <summary>Sets the name of the service. It is part of the addresses of its endpoints, and of the
        /// names of its threads.</summary>
        IRpcServiceBuilder WithComponentName(string name);

        /// <summary>Sets the number of threads that execute the calls, and their priority.</summary>
        IRpcServiceBuilder WithExecutorConfiguration(
            FixedThreadPoolExecutorConfiguration executorConfiguration);

        /// <summary>Sets the number of threads that execute the calls. It depends on the number of
        /// processors. Without this method, the configuration determines it.</summary>
        IRpcServiceBuilder WithExecutorConfiguration(ForkJoinExecutorConfiguration executorConfiguration);

        IRpcService CreateAndStart();
    }

    /// <summary>Descriptor for creating a fork-join thread-pool.</summary>
    /// <param name="parallelismFactor">The number of threads per processor</param>
    /// <param name="minParallelism">The minimum number of threads</param>
    /// <param name="maxParallelism">The maximum number of threads</param>
    public sealed class ForkJoinExecutorConfiguration(
        double parallelismFactor, int minParallelism, int maxParallelism)
    {
        public double ParallelismFactor { get; } = parallelismFactor;

        public int MinParallelism { get; } = minParallelism;

        public int MaxParallelism { get; } = maxParallelism;
    }

    /// <summary>Descriptor for creating a thread-pool with a fixed number of threads.</summary>
    public sealed class FixedThreadPoolExecutorConfiguration
    {
        private const int MinPriority = 1;
        private const int MaxPriority = 10;

        /// <param name="minNumThreads">The minimum number of threads. There are three threads per processor
        /// if that is between the minimum and the maximum.</param>
        /// <param name="maxNumThreads">The maximum number of threads</param>
        /// <param name="threadPriority">The priority of the threads from 1 to 10, as in Java. The normal
        /// priority is 5.</param>
        public FixedThreadPoolExecutorConfiguration(int minNumThreads, int maxNumThreads, int threadPriority)
        {
            if (threadPriority is < MinPriority or > MaxPriority)
            {
                throw new ArgumentException(
                    $"The thread priority must be within ({MinPriority}, {MaxPriority}) but it was "
                    + $"{threadPriority}.");
            }
            MinNumThreads = minNumThreads;
            MaxNumThreads = maxNumThreads;
            ThreadPriority = threadPriority;
        }

        public int MinNumThreads { get; }

        public int MaxNumThreads { get; }

        public int ThreadPriority { get; }
    }
}
