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

using FlinkNet.Configuration;

namespace FlinkNet.Runtime.Rpc.Local;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary><see cref="IRpcSystem"/> implementation for services within a process.</summary>
internal sealed class LocalRpcSystem : IRpcSystem
{
    public IRpcSystem.IRpcServiceBuilder LocalServiceBuilder(Configuration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        return new Builder(configuration);
    }

    private sealed class Builder : IRpcSystem.IRpcServiceBuilder
    {
        /// <summary>The threads per processor of a
        /// <see cref="IRpcSystem.FixedThreadPoolExecutorConfiguration"/>. This is the default value of
        /// Pekko.</summary>
        private const double FixedThreadPoolFactor = 3.0;

        private readonly Configuration _configuration;
        private string _componentName = "flink";
        private int _numThreads;
        private ThreadPriority _threadPriority = ThreadPriority.Normal;

        public Builder(Configuration configuration)
        {
            _configuration = configuration;
            _numThreads = GetNumThreads(
                configuration.Get(RpcOptions.ForkJoinExecutorParallelismFactor),
                configuration.Get(RpcOptions.ForkJoinExecutorParallelismMin),
                configuration.Get(RpcOptions.ForkJoinExecutorParallelismMax));
        }

        public IRpcSystem.IRpcServiceBuilder WithComponentName(string name)
        {
            ArgumentNullException.ThrowIfNull(name);
            _componentName = name;
            return this;
        }

        public IRpcSystem.IRpcServiceBuilder WithExecutorConfiguration(
            IRpcSystem.FixedThreadPoolExecutorConfiguration executorConfiguration)
        {
            _numThreads = GetNumThreads(
                FixedThreadPoolFactor,
                executorConfiguration.MinNumThreads,
                executorConfiguration.MaxNumThreads);
            // .NET has five priorities instead of ten
            _threadPriority = (ThreadPriority)((executorConfiguration.ThreadPriority - 1) / 2);
            return this;
        }

        public IRpcSystem.IRpcServiceBuilder WithExecutorConfiguration(
            IRpcSystem.ForkJoinExecutorConfiguration executorConfiguration)
        {
            _numThreads = GetNumThreads(
                executorConfiguration.ParallelismFactor,
                executorConfiguration.MinParallelism,
                executorConfiguration.MaxParallelism);
            _threadPriority = ThreadPriority.Normal;
            return this;
        }

        public IRpcService CreateAndStart()
        {
            if (_numThreads < 1)
            {
                throw new ArgumentException(
                    $"An rpc service needs at least one thread, but the configuration allows {_numThreads}.");
            }
            var dispatcher = new RpcDispatcher(_componentName, _numThreads, _threadPriority);
            return new LocalRpcService(_configuration, _componentName, dispatcher);
        }

        private static int GetNumThreads(double perProcessor, int min, int max) =>
            (int)Math.Min(Math.Max(Math.Ceiling(Environment.ProcessorCount * perProcessor), min), max);
    }
}
