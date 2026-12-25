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

namespace FlinkNet.Api.Connector.Source;

/// <summary>
/// A factory for creating source reader instances.
/// </summary>
/// <typeparam name="T">The type of the output elements.</typeparam>
/// <typeparam name="TSplit">The type of the source splits.</typeparam>
[Public]
public interface ISourceReaderFactory<T, TSplit>
    where TSplit : ISourceSplit
{
    /// <summary>
    /// Creates a new reader to read data from the splits it gets assigned. The reader starts fresh and does
    /// not have any state to resume.
    /// </summary>
    /// <param name="readerContext">The context for the source reader.</param>
    /// <returns>A new source reader.</returns>
    /// <exception cref="Exception">The implementor is free to forward all exceptions directly. Exceptions
    /// thrown from this method cause task failure/recovery.</exception>
    ISourceReader<T, TSplit> CreateReader(ISourceReaderContext readerContext);
}
