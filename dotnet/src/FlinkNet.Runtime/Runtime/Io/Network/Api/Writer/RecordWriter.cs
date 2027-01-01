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
using FlinkNet.Configuration;
using FlinkNet.Core.Io;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Metrics.Groups;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Api.Writer;

/// <summary>The parts of <see cref="RecordWriter{T}"/> that do not depend on the type of the
/// records.</summary>
public static class RecordWriter
{
    /// <summary>Default name for the output flush thread, if no name with a task reference is
    /// given.</summary>
    [VisibleForTesting]
    public const string DefaultOutputFlushThreadName = "OutputFlusher";

    /// <summary>Serializes a record, with its length in front of it.</summary>
    /// <returns>the bytes of the record. They are valid until the serializer is used again.</returns>
    [VisibleForTesting]
    public static ReadOnlySpan<byte> SerializeRecord(
        DataOutputSerializer serializer, IIOReadableWritable record)
    {
        // the initial capacity should be no less than 4 bytes
        serializer.SetPositionUnsafe(4);

        // write data
        record.Write(serializer);

        // write length
        serializer.WriteIntUnsafe(serializer.Length - 4, 0);

        return serializer.GetSharedBuffer().AsSpan(0, serializer.Length);
    }
}

/// <summary>
/// An abstract record-oriented runtime result writer.
///
/// <para>The RecordWriter wraps the runtime's <see cref="IResultPartitionWriter"/> and takes care of
/// subpartition selection and serializing records into bytes.</para>
/// </summary>
/// <typeparam name="T">the type of the record that can be emitted with this record writer</typeparam>
public abstract class RecordWriter<T> : IAvailabilityProvider, IDisposable
    where T : IIOReadableWritable
{
    private const int VolatileFlusherExceptionMaxCheckSkipCount = 100;

    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(RecordWriter));

    private readonly Random _rng = new();

    /// <summary>The thread that periodically flushes the output, to give an upper latency bound.</summary>
    private readonly OutputFlusher? _outputFlusher;

    /// <summary>To avoid synchronization overhead on the critical path, best-effort error tracking is enough
    /// here.</summary>
    private Exception? _flusherException;

    private volatile Exception? _volatileFlusherException;

    private int _volatileFlusherExceptionCheckSkipCount;

    private protected RecordWriter(IResultPartitionWriter writer, long timeout, string? taskName)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(timeout, ExecutionOptions.DisabledNetworkBufferTimeout);
        TargetPartition = writer;
        NumberOfSubpartitions = writer.NumberOfSubpartitions;
        FlushAlways = timeout == ExecutionOptions.FlushAfterEveryRecord;
        if (timeout != ExecutionOptions.DisabledNetworkBufferTimeout && !FlushAlways)
        {
            string threadName = taskName is null
                ? RecordWriter.DefaultOutputFlushThreadName
                : RecordWriter.DefaultOutputFlushThreadName + " for " + taskName;

            _outputFlusher = new OutputFlusher(this, threadName, timeout);
            _outputFlusher.Start();
        }
    }

    [VisibleForTesting]
    protected internal IResultPartitionWriter TargetPartition { get; }

    public int NumberOfSubpartitions { get; }

    protected DataOutputSerializer Serializer { get; } = new(128);

    protected bool FlushAlways { get; }

    /// <summary>Whether the subpartition where an element comes from can be derived from the existing
    /// information. If false, the caller of this writer should attach the subpartition information onto an
    /// element before writing it to a subpartition, if the element needs this information
    /// afterward.</summary>
    public bool IsSubpartitionDerivable =>
        TargetPartition is not ResultPartition { IsNumberOfPartitionConsumerUndefined: true };

    /// <summary>This is used to send regular records.</summary>
    public abstract void Emit(T record);

    /// <summary>This is used to broadcast streaming Watermarks in-band with records.</summary>
    public abstract void BroadcastEmit(T record);

    public void Emit(T record, int targetSubpartition)
    {
        CheckErroneous();

        TargetPartition.EmitRecord(RecordWriter.SerializeRecord(Serializer, record), targetSubpartition);

        if (FlushAlways)
        {
            TargetPartition.Flush(targetSubpartition);
        }
    }

    protected void Emit(ReadOnlySpan<byte> record, int targetSubpartition)
    {
        CheckErroneous();

        TargetPartition.EmitRecord(record, targetSubpartition);

        if (FlushAlways)
        {
            TargetPartition.Flush(targetSubpartition);
        }
    }

    /// <summary>This is used to send LatencyMarks to a random target subpartition.</summary>
    public void RandomEmit(T record)
    {
        CheckErroneous();

        Emit(record, _rng.Next(NumberOfSubpartitions));
    }

    public void BroadcastEvent(AbstractEvent @event, bool isPriorityEvent = false)
    {
        TargetPartition.BroadcastEvent(@event, isPriorityEvent);

        if (FlushAlways)
        {
            FlushAll();
        }
    }

    public void AlignedBarrierTimeout(long checkpointId) =>
        TargetPartition.AlignedBarrierTimeout(checkpointId);

    public void AbortCheckpoint(long checkpointId, CheckpointException cause) =>
        TargetPartition.AbortCheckpoint(checkpointId, cause);

    public void FlushAll() => TargetPartition.FlushAll();

    /// <summary>Sets the metric group for this RecordWriter.</summary>
    public void SetMetricGroup(TaskIOMetricGroup metrics) => TargetPartition.SetMetricGroup(metrics);

    /// <summary>Sets the max overdraft buffer size of per gate.</summary>
    public void SetMaxOverdraftBuffersPerGate(int maxOverdraftBuffersPerGate) =>
        TargetPartition.SetMaxOverdraftBuffersPerGate(maxOverdraftBuffersPerGate);

    public Task GetAvailableFuture() => TargetPartition.GetAvailableFuture();

    public bool IsAvailable() => TargetPartition.IsAvailable();

    public bool IsApproximatelyAvailable() => TargetPartition.IsApproximatelyAvailable();

    /// <summary>Closes the writer. This stops the flushing thread (if there is one).</summary>
    public void Dispose()
    {
        // make sure we terminate the thread in any case
        _outputFlusher?.Terminate();
        GC.SuppressFinalize(this);
    }

    /// <summary>Notifies the writer that the output flusher thread encountered an exception.</summary>
    /// <param name="exception">The exception to report.</param>
    private void NotifyFlusherException(Exception exception)
    {
        if (_flusherException is null)
        {
            Log.LogError(exception, "An exception happened while flushing the outputs");
            _flusherException = exception;
            _volatileFlusherException = exception;
        }
    }

    protected void CheckErroneous()
    {
        // For performance reasons, we are not checking volatile field every single time.
        if (_flusherException is not null
            || (_volatileFlusherExceptionCheckSkipCount >= VolatileFlusherExceptionMaxCheckSkipCount
                && _volatileFlusherException is not null))
        {
            throw new IOException(
                "An exception happened while flushing the outputs", _volatileFlusherException);
        }
        if (++_volatileFlusherExceptionCheckSkipCount >= VolatileFlusherExceptionMaxCheckSkipCount)
        {
            _volatileFlusherExceptionCheckSkipCount = 0;
        }
    }

    // ------------------------------------------------------------------------

    /// <summary>
    /// A dedicated thread that periodically flushes the output buffers, to set upper latency bounds.
    ///
    /// <para>The thread is a background thread, because it is only a utility thread.</para>
    /// </summary>
    private sealed class OutputFlusher
    {
        private readonly RecordWriter<T> _writer;

        private readonly TimeSpan _timeout;

        private readonly Thread _thread;

        private readonly ManualResetEventSlim _terminated = new();

        internal OutputFlusher(RecordWriter<T> writer, string name, long timeout)
        {
            _writer = writer;
            _timeout = TimeSpan.FromMilliseconds(Math.Min(timeout, int.MaxValue));
            _thread = new Thread(Run) { Name = name, IsBackground = true };
        }

        internal void Start() => _thread.UnsafeStart();

        internal void Terminate()
        {
            try
            {
                _terminated.Set();
                _thread.Join();
            }
            catch (ThreadInterruptedException)
            {
                // ignore on close
                // restore interrupt flag to fast exit further blocking calls
                Interruption.Restore();
            }
        }

        private void Run()
        {
            try
            {
                bool isTerminated;
                do
                {
                    isTerminated = _terminated.Wait(_timeout);

                    // any errors here should let the thread come to a halt and be
                    // recognized by the writer
                    _writer.FlushAll();
                }
                while (!isTerminated);
            }
            catch (Exception e)
            {
                _writer.NotifyFlusherException(e);
            }
        }
    }
}
