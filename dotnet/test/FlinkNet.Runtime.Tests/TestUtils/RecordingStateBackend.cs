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

using System.Reflection;
using FlinkNet.Api.Common.State;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;

namespace FlinkNet.Tests.TestUtils;

/// <summary>Keeps state in memory, and records what its backends hear about checkpoints and when they are
/// closed.</summary>
public sealed class RecordingStateBackend : IStateBackend
{
    private readonly HashMapStateBackend _stateBackend = new();

    /// <summary>The calls of all backends for keyed state.</summary>
    public List<string> Calls { get; } = [];

    /// <summary>The calls of all backends for the state of an operator.</summary>
    public List<string> OperatorStateBackendCalls { get; } = [];

    /// <summary>Whether the operators have to write the timers themselves, as with Java's RocksDB backend if
    /// it keeps the timers in memory.</summary>
    public bool RequiresLegacySynchronousTimerSnapshots { get; init; }

    public bool UseManagedMemory { get; init; }

    public IOperatorStateBackend CreateOperatorStateBackend(OperatorStateBackendParameters parameters) =>
        Record<IOperatorStateBackend>(
            _stateBackend.CreateOperatorStateBackend(parameters), OperatorStateBackendCalls);

    public ICheckpointableKeyedStateBackend<TKey> CreateKeyedStateBackend<TKey>(
        KeyedStateBackendParameters<TKey> parameters) =>
        Record<IRecordingKeyedStateBackend<TKey>>(
            _stateBackend.CreateKeyedStateBackend(parameters), Calls);

    private T Record<T>(object backend, List<string> calls)
        where T : class
    {
        T proxy = DispatchProxy.Create<T, RecordingProxy>();
        ((RecordingProxy)(object)proxy).Initialize(this, backend, calls);
        return proxy;
    }

    /// <summary>What the backends for keyed state implement.</summary>
    public interface IRecordingKeyedStateBackend<TKey>
        : ICheckpointableKeyedStateBackend<TKey>, ICheckpointListener;

    /// <summary>Forwards everything else to a backend in memory.</summary>
    public class RecordingProxy : DispatchProxy
    {
        private RecordingStateBackend _owner = null!;

        private object _backend = null!;
        private List<string> _calls = null!;

        public void Initialize(RecordingStateBackend owner, object backend, List<string> calls)
        {
            _owner = owner;
            _backend = backend;
            _calls = calls;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            switch (targetMethod!.Name)
            {
                case nameof(ICheckpointableKeyedStateBackend.RequiresLegacySynchronousTimerSnapshots):
                    return _owner.RequiresLegacySynchronousTimerSnapshots;
                case nameof(ICheckpointListener.NotifyCheckpointComplete):
                case nameof(ICheckpointListener.NotifyCheckpointAborted):
                    _calls.Add($"{targetMethod.Name}({args![0]})");
                    return null;
                case nameof(ICloseableBackend.Close):
                case nameof(IDisposable.Dispose):
                    _calls.Add(targetMethod.Name);
                    break;
            }

            return targetMethod.Invoke(
                _backend, BindingFlags.DoNotWrapExceptions, binder: null, args, culture: null);
        }
    }
}
