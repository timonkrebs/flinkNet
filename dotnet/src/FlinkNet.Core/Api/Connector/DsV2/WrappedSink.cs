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

namespace FlinkNet.Api.Connector.DsV2;

/// <summary>A simple <see cref="ISink{T}"/> implementation that wraps a
/// <see cref="Sink2.ISink{T}"/>.</summary>
/// <typeparam name="T">The type of the sink's input.</typeparam>
[Internal]
public class WrappedSink<T>(Sink2.ISink<T> sink) : ISink<T>
{
    /// <summary>The wrapped sink.</summary>
    public Sink2.ISink<T> Sink => sink;
}
