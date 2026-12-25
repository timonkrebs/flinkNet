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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Connector.Sink2;
using FlinkNet.Core.Io;
using FlinkNet.Metrics.Groups;
using Xunit;

namespace FlinkNet.Tests.Api.Connector.Sink2;

/// <summary>Tests for the methods that a sink does not have to implement, and for a sink that implements all
/// interfaces.</summary>
public class SinkInterfacesTest
{
    [Fact]
    public void TestMinimalWriter()
    {
        ISink<object> sink = new MinimalSink();

        // a sink for all objects can also write strings
        ISink<string> stringSink = sink;
        using ISinkWriter<string> writer = stringSink.CreateWriter(new TestingWriterInitContext());

        writer.Write("a", new TestingContext());
        writer.WriteWatermark(new Watermark(1));
        writer.Flush(true);
    }

    [Fact]
    public void TestInitContext()
    {
        IWriterInitContext context = new TestingWriterInitContext();

        Assert.Null(context.MetadataConsumer<string>());
        Assert.Equal(1, IInitContext.InitialCheckpointId);
    }

    [Fact]
    public void TestTwoPhaseCommit()
    {
        var sink = new TwoPhaseSink();
        var context = new TestingWriterInitContext();

        using IStatefulSinkWriter<string, string> writer = sink.RestoreWriter(context, ["a", "b"]);
        writer.Write("c", new TestingContext());
        writer.Flush(false);
        ICollection<string> committables = ((ICommittingSinkWriter<string, string>)writer).PrepareCommit();
        Assert.Equal(["a,b,c"], committables);
        Assert.Empty(writer.SnapshotState(1));

        using ICommitter<string> committer = sink.CreateCommitter(null!);
        var requests = committables.Select(committable => new TestingCommitRequest(committable)).ToArray();
        committer.Commit(requests);
        Assert.Equal(["a,b,c"], TwoPhaseSink.Committed);
        Assert.False(requests[0].IsAlreadyCommitted);

        // after a failure, the same data is committed again
        committer.Commit(requests);
        Assert.Equal(["a,b,c"], TwoPhaseSink.Committed);
        Assert.True(requests[0].IsAlreadyCommitted);
    }

    private sealed class MinimalSink : ISink<object>
    {
        public ISinkWriter<object> CreateWriter(IWriterInitContext context) => new Writer();

        private sealed class Writer : ISinkWriter<object>
        {
            public void Write(object element, SinkWriter.IContext context) => Assert.Null(context.Timestamp);

            public void Flush(bool endOfInput)
            {
            }

            public void Dispose()
            {
            }
        }
    }

    private sealed class TwoPhaseSink
        : ISink<string>, ISupportsWriterState<string, string>, ISupportsCommitter<string>,
            SupportsWriterState.IWithCompatibleState
    {
        public static List<string> Committed { get; } = [];

        public ICollection<string> CompatibleWriterStateNames => ["old"];

        public ISinkWriter<string> CreateWriter(IWriterInitContext context) => RestoreWriter(context, []);

        public IStatefulSinkWriter<string, string> RestoreWriter(
            IWriterInitContext context, ICollection<string> recoveredState) => new Writer(recoveredState);

        public ICommitter<string> CreateCommitter(ICommitterInitContext context) => new TestingCommitter();

        public ISimpleVersionedSerializer<string> GetWriterStateSerializer() =>
            throw new NotSupportedException();

        public ISimpleVersionedSerializer<string> GetCommittableSerializer() =>
            throw new NotSupportedException();

        private sealed class Writer(ICollection<string> recoveredState)
            : IStatefulSinkWriter<string, string>, ICommittingSinkWriter<string, string>
        {
            private readonly List<string> _elements = [.. recoveredState];

            public void Write(string element, SinkWriter.IContext context) => _elements.Add(element);

            public void Flush(bool endOfInput)
            {
            }

            public ICollection<string> PrepareCommit()
            {
                string committable = string.Join(',', _elements);
                _elements.Clear();
                return [committable];
            }

            public IList<string> SnapshotState(long checkpointId) => _elements;

            public void Dispose()
            {
            }
        }

        private sealed class TestingCommitter : ICommitter<string>
        {
            public void Commit(ICollection<Committer.ICommitRequest<string>> committables)
            {
                foreach (Committer.ICommitRequest<string> request in committables)
                {
                    if (Committed.Contains(request.Committable))
                    {
                        request.SignalAlreadyCommitted();
                    }
                    else
                    {
                        Committed.Add(request.Committable);
                    }
                }
            }

            public void Dispose()
            {
            }
        }
    }

    private sealed class TestingCommitRequest(string committable) : Committer.ICommitRequest<string>
    {
        public string Committable => committable;

        public int NumberOfRetries => 0;

        public bool IsAlreadyCommitted { get; private set; }

        public void SignalFailedWithKnownReason(Exception e) => throw new NotSupportedException();

        public void SignalFailedWithUnknownReason(Exception e) => throw new NotSupportedException();

        public void RetryLater() => throw new NotSupportedException();

        public void UpdateAndRetryLater(string committable) => throw new NotSupportedException();

        public void SignalAlreadyCommitted() => IsAlreadyCommitted = true;
    }

    private sealed class TestingContext : SinkWriter.IContext
    {
        public long CurrentWatermark => long.MinValue;

        public long? Timestamp => null;
    }

    private sealed class TestingWriterInitContext : IWriterInitContext
    {
        public long? RestoredCheckpointId => null;

        public bool IsObjectReuseEnabled => false;

        public IJobInfo GetJobInfo() => throw new NotSupportedException();

        public ITaskInfo GetTaskInfo() => throw new NotSupportedException();

        public IMailboxExecutor GetMailboxExecutor() => throw new NotSupportedException();

        public IProcessingTimeService GetProcessingTimeService() => throw new NotSupportedException();

        public ISinkWriterMetricGroup GetMetricGroup() =>
            UnregisteredMetricsGroup.CreateSinkWriterMetricGroup();

        public SerializationSchema.IInitializationContext AsSerializationSchemaInitializationContext() =>
            throw new NotSupportedException();

        public TypeSerializer<TIn> CreateInputSerializer<TIn>() => throw new NotSupportedException();
    }
}
