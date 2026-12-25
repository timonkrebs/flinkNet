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

/// <summary>Utils to create the DataStream V2 supported <see cref="ISink{T}"/>.</summary>
[Experimental]
public static class DataStreamV2SinkUtils
{
    /// <summary>
    /// Wrap a <see cref="Sink2.ISink{T}"/> to a DataStream V2 supported sink.
    /// </summary>
    /// <param name="sink">The sink to wrap.</param>
    /// <returns>The DataStream V2 supported sink.</returns>
    public static ISink<T> WrapSink<T>(Sink2.ISink<T> sink) => new WrappedSink<T>(sink);
}
