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

/// <summary>Utils to create the DataStream V2 supported <see cref="ISource{T}"/>.</summary>
[Experimental]
public static class DataStreamV2SourceUtils
{
    /// <summary>
    /// Wrap an <see cref="ISource{T, TSplit, TEnumChk}"/> to a DataStream V2 supported source.
    /// </summary>
    /// <param name="source">The source to wrap.</param>
    /// <returns>The DataStream V2 supported source.</returns>
    public static ISource<T> WrapSource<T, TSplit, TEnumChk>(ISource<T, TSplit, TEnumChk> source)
        where TSplit : ISourceSplit =>
        new WrappedSource<T, TSplit, TEnumChk>(source);

    /// <summary>
    /// Creates a source that contains the given elements. The type of the data stream is that of the
    /// elements in the collection.
    /// </summary>
    /// <param name="data">The collection of elements to create the source from.</param>
    /// <typeparam name="T">The generic type of the returned data stream.</typeparam>
    /// <returns>The source representing the given collection.</returns>
    public static ISource<T> FromData<T>(ICollection<T> data)
    {
        ArgumentNullException.ThrowIfNull(data);
        return new FromDataSource<T>(data);
    }
}
