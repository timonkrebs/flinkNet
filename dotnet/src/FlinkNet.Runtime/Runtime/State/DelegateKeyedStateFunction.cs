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

using FlinkNet.Api.Common.State;

namespace FlinkNet.Runtime.State;

/// <summary>An <see cref="IKeyedStateFunction{TKey, TState}"/> that calls a delegate.</summary>
/// <typeparam name="TKey">The type of key.</typeparam>
/// <typeparam name="TState">The type of state.</typeparam>
internal sealed class DelegateKeyedStateFunction<TKey, TState> : IKeyedStateFunction<TKey, TState>
    where TState : IState
{
    private readonly Action<TKey, TState> _function;

    public DelegateKeyedStateFunction(Action<TKey, TState> function)
    {
        ArgumentNullException.ThrowIfNull(function);
        _function = function;
    }

    /// <inheritdoc/>
    public void Process(TKey key, TState state) => _function(key, state);
}
