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

using FlinkNet.Api.Connector.Source;
using FlinkNet.Core.Io;

namespace FlinkNet.Tests.Api.Connector.Source.Mocks;

/// <summary>A mock <see cref="ISource{T, TSplit, TEnumChk}"/> for unit tests. It has no enumerator yet: the
/// tests assign the splits themselves.</summary>
/// <param name="boundedness">Whether the source ends.</param>
/// <param name="createReader">Creates the readers. By default, these are
/// <see cref="MockSourceReader"/>s.</param>
public sealed class MockSource(
    Boundedness boundedness,
    Func<ISourceReaderContext, ISourceReader<int, MockSourceSplit>>? createReader = null)
    : ISource<int, MockSourceSplit, HashSet<MockSourceSplit>>
{
    public Boundedness Boundedness => boundedness;

    public ISourceReader<int, MockSourceSplit> CreateReader(ISourceReaderContext readerContext) =>
        createReader is null ? new MockSourceReader() : createReader(readerContext);

    public ISplitEnumerator<MockSourceSplit, HashSet<MockSourceSplit>> CreateEnumerator(
        ISplitEnumeratorContext<MockSourceSplit> enumContext) =>
        throw new NotSupportedException("The mock has no enumerator.");

    public ISplitEnumerator<MockSourceSplit, HashSet<MockSourceSplit>> RestoreEnumerator(
        ISplitEnumeratorContext<MockSourceSplit> enumContext, HashSet<MockSourceSplit> checkpoint) =>
        throw new NotSupportedException("The mock has no enumerator.");

    public ISimpleVersionedSerializer<MockSourceSplit> GetSplitSerializer() =>
        new MockSourceSplitSerializer();

    public ISimpleVersionedSerializer<HashSet<MockSourceSplit>> GetEnumeratorCheckpointSerializer() =>
        throw new NotSupportedException("The mock has no enumerator.");
}
