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

using FlinkNet.Annotations;
using FlinkNet.Runtime.State;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// Any <see cref="IInternalTimer{TKey, TNamespace}"/>.
///
/// <para>PORT NOTE: stands in for Java's <c>InternalTimer&lt;?, ?&gt;</c>.</para>
/// </summary>
[Internal]
public interface IInternalTimer : IPriorityComparable<IInternalTimer>, IKeyed
{
    /// <summary>The timestamp of the timer. This value determines the point in time when the timer will
    /// fire.</summary>
    long Timestamp { get; }
}

/// <summary>Internal interface for in-flight timers.</summary>
/// <typeparam name="TKey">Type of the keys to which timers are scoped.</typeparam>
/// <typeparam name="TNamespace">Type of the namespace to which timers are scoped.</typeparam>
[Internal]
public interface IInternalTimer<out TKey, out TNamespace> : IInternalTimer, IKeyed<TKey>
{
    /// <summary>The namespace that is bound to this timer.</summary>
    TNamespace Namespace { get; }
}
