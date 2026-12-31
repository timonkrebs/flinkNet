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

namespace FlinkNet.Api.Common.State;

/// <summary>
/// Any <see cref="MapStateDescriptor{TKey, TValue}"/>. The states of a broadcast stream are described with a
/// list of them, for example.
///
/// <para>PORT NOTE: stands in for Java's <c>MapStateDescriptor&lt;?, ?&gt;</c>. It is an interface, since the
/// descriptors already have another base class.</para>
/// </summary>
[PublicEvolving]
public interface IMapStateDescriptor
{
    /// <summary>The name of the state.</summary>
    string Name { get; }

    /// <inheritdoc cref="StateDescriptor.Accept{TResult}"/>
    internal TResult Accept<TResult>(IStateDescriptorVisitor<TResult> visitor);
}
