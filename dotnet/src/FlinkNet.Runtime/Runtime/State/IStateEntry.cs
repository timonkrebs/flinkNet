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

namespace FlinkNet.Runtime.State;

/// <summary>Interface of entries in a state backend. Entries are triple of key, namespace, and
/// state.</summary>
/// <typeparam name="TKey">type of key.</typeparam>
/// <typeparam name="TNamespace">type of namespace.</typeparam>
/// <typeparam name="TState">type of state.</typeparam>
public interface IStateEntry<out TKey, out TNamespace, out TState>
{
    /// <summary>The key of this entry.</summary>
    TKey Key { get; }

    /// <summary>The namespace of this entry.</summary>
    TNamespace Namespace { get; }

    /// <summary>The state of this entry.</summary>
    TState State { get; }
}
