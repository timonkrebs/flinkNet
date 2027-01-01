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

using FlinkNet.Streaming.Runtime.Io;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Io;

/// <summary>Test for <see cref="RecordAttributesCombiner"/>.</summary>
public class RecordAttributesCombinerTest
{
    private static readonly RecordAttributes Backlog =
        new RecordAttributesBuilder([]).SetBacklog(true).Build();

    private static readonly RecordAttributes NonBacklog =
        new RecordAttributesBuilder([]).SetBacklog(false).Build();

    private readonly CollectingDataOutput<object> _output = new();

    [Fact]
    public void TestCombineRecordAttributes()
    {
        var combiner = new RecordAttributesCombiner(3);

        // Switch from null to backlog
        combiner.InputRecordAttributes(Backlog, 0, _output);
        combiner.InputRecordAttributes(NonBacklog, 0, _output);
        combiner.InputRecordAttributes(NonBacklog, 0, _output);
        combiner.InputRecordAttributes(Backlog, 1, _output);
        combiner.InputRecordAttributes(Backlog, 2, _output);

        // Switch from backlog to non-backlog
        combiner.InputRecordAttributes(NonBacklog, 1, _output);
        combiner.InputRecordAttributes(NonBacklog, 2, _output);

        // Switch from non-backlog to backlog
        combiner.InputRecordAttributes(Backlog, 1, _output);

        Assert.Equal([Backlog, NonBacklog, Backlog], _output.Events);
    }

    [Fact]
    public void TestCombinerOnlyOutputNonBacklogWhenAllInputChannelAreNonBacklog()
    {
        var combiner = new RecordAttributesCombiner(2);

        combiner.InputRecordAttributes(NonBacklog, 0, _output);
        Assert.Empty(_output.Events);

        combiner.InputRecordAttributes(Backlog, 0, _output);
        combiner.InputRecordAttributes(NonBacklog, 1, _output);
        Assert.Equal([Backlog], _output.Events);

        combiner.InputRecordAttributes(NonBacklog, 0, _output);
        Assert.Equal([Backlog, NonBacklog], _output.Events);
    }
}
