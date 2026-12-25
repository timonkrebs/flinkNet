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
using FlinkNet.Core.Io;

namespace FlinkNet.Api.Connector.Source.Util.RateLimit;

/// <summary>
/// Wraps the actual <see cref="ISourceReader{T, TSplit}"/> and rate limits its data emission.
///
/// <para>PORT NOTE: the actual reader gets all calls. In Java, it does not get completed checkpoints, aborted
/// checkpoints and custom events, and its splits cannot be paused.</para>
/// </summary>
/// <typeparam name="T">The type of the record emitted by the source reader.</typeparam>
/// <typeparam name="TSplit">The type of the source splits.</typeparam>
[Experimental]
public class RateLimitedSourceReader<T, TSplit> : ISourceReader<T, TSplit>
    where TSplit : ISourceSplit
{
    private readonly ISourceReader<T, TSplit> _sourceReader;
    private readonly IRateLimiter<TSplit> _rateLimiter;
    private Task? _availability;

    /// <summary>
    /// Instantiates a new rate-limited source reader.
    /// </summary>
    /// <param name="sourceReader">The actual source reader.</param>
    /// <param name="rateLimiter">The rate limiter.</param>
    public RateLimitedSourceReader(ISourceReader<T, TSplit> sourceReader, IRateLimiter<TSplit> rateLimiter)
    {
        ArgumentNullException.ThrowIfNull(sourceReader);
        ArgumentNullException.ThrowIfNull(rateLimiter);
        _sourceReader = sourceReader;
        _rateLimiter = rateLimiter;
    }

    // ------------------------------------------------------------------------

    /// <inheritdoc/>
    public virtual void Start() => _sourceReader.Start();

    /// <inheritdoc/>
    public virtual InputStatus PollNext(IReaderOutput<T> output)
    {
        if (_availability is null)
        {
            // force IsAvailable() to be called first to evaluate rate-limiting
            return InputStatus.NothingAvailable;
        }

        // reset because the next record may hit the rate limit
        _availability = null;
        InputStatus inputStatus = _sourceReader.PollNext(output);

        // if more is available, force another go through IsAvailable() to evaluate rate-limiting
        return inputStatus == InputStatus.MoreAvailable ? InputStatus.NothingAvailable : inputStatus;
    }

    /// <inheritdoc/>
    public virtual Task IsAvailable() =>
        _availability ??= Task.WhenAll(_rateLimiter.Acquire(), _sourceReader.IsAvailable());

    /// <inheritdoc/>
    public virtual void AddSplits(IList<TSplit> splits) => _sourceReader.AddSplits(splits);

    /// <inheritdoc/>
    public virtual void NotifyNoMoreSplits() => _sourceReader.NotifyNoMoreSplits();

    /// <inheritdoc/>
    public virtual IList<TSplit> SnapshotState(long checkpointId) =>
        _sourceReader.SnapshotState(checkpointId);

    /// <inheritdoc/>
    public virtual void HandleSourceEvents(ISourceEvent sourceEvent) =>
        _sourceReader.HandleSourceEvents(sourceEvent);

    /// <inheritdoc/>
    public virtual void PauseOrResumeSplits(
        ICollection<string> splitsToPause, ICollection<string> splitsToResume) =>
        _sourceReader.PauseOrResumeSplits(splitsToPause, splitsToResume);

    /// <inheritdoc/>
    public virtual void NotifyCheckpointComplete(long checkpointId)
    {
        _sourceReader.NotifyCheckpointComplete(checkpointId);
        _rateLimiter.NotifyCheckpointComplete(checkpointId);
    }

    /// <inheritdoc/>
    public virtual void NotifyCheckpointAborted(long checkpointId) =>
        _sourceReader.NotifyCheckpointAborted(checkpointId);

    /// <inheritdoc/>
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <summary>Disposes of the actual reader.</summary>
    protected virtual void Dispose(bool disposing)
    {
        if (disposing)
        {
            _sourceReader.Dispose();
        }
    }
}
