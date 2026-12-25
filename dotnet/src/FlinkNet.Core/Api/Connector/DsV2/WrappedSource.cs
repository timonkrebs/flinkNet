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
using FlinkNet.Api.Connector.Source;

namespace FlinkNet.Api.Connector.DsV2;

/// <summary>
/// A simple <see cref="ISource{T}"/> implementation that wraps an
/// <see cref="ISource{T, TSplit, TEnumChk}"/>.
///
/// <para>PORT NOTE: C# has no wildcards, so this also has the types of the splits and of the enumerator
/// checkpoints.</para>
/// </summary>
/// <typeparam name="T">The type of records produced by the source.</typeparam>
/// <typeparam name="TSplit">The type of splits handled by the source.</typeparam>
/// <typeparam name="TEnumChk">The type of the enumerator checkpoints.</typeparam>
[Internal]
public class WrappedSource<T, TSplit, TEnumChk>(ISource<T, TSplit, TEnumChk> source) : ISource<T>
    where TSplit : ISourceSplit
{
    /// <summary>The wrapped source.</summary>
    public ISource<T, TSplit, TEnumChk> Source => source;
}
