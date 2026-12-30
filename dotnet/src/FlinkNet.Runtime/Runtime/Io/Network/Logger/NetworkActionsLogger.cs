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

using FlinkNet.Runtime.Checkpoint.Channel;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Logger;

/// <summary>
/// Utility class for logging actions that happened in the network stack for debugging purposes.
///
/// <para>Action parameter typically includes class and method names.</para>
///
/// <para>PORT NOTE: Java's <c>measureIO</c> follows with the code that writes the state of channels.</para>
/// </summary>
public static class NetworkActionsLogger
{
    private const bool IncludeHash = true;

    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(NetworkActionsLogger));

    public static void TraceInput(
        string action,
        IBuffer buffer,
        string taskName,
        InputChannelInfo channelInfo,
        ChannelStatePersister channelStatePersister,
        int sequenceNumber)
    {
        if (Log.IsEnabled(LogLevel.Trace))
        {
            Log.LogTrace(
                "[{TaskName}] {Action} {Buffer}, seq {SequenceNumber}, {Persister} @ {ChannelInfo}",
                taskName,
                action,
                buffer.ToDebugString(IncludeHash),
                sequenceNumber,
                channelStatePersister,
                channelInfo);
        }
    }

    public static void TraceOutput(
        string action, IBuffer buffer, string taskName, ResultSubpartitionInfo channelInfo)
    {
        if (Log.IsEnabled(LogLevel.Trace))
        {
            Log.LogTrace(
                "[{TaskName}] {Action} {Buffer} @ {ChannelInfo}",
                taskName,
                action,
                buffer.ToDebugString(IncludeHash),
                channelInfo);
        }
    }

    public static void TraceRecover(
        string action, IBuffer buffer, string taskName, InputChannelInfo channelInfo)
    {
        if (Log.IsEnabled(LogLevel.Trace))
        {
            Log.LogTrace(
                "[{TaskName}] {Action} {Buffer} @ {ChannelInfo}",
                taskName,
                action,
                buffer.ToDebugString(IncludeHash),
                channelInfo);
        }
    }

    public static void TraceRecover(
        string action, BufferConsumer bufferConsumer, string taskName, ResultSubpartitionInfo channelInfo)
    {
        if (Log.IsEnabled(LogLevel.Trace))
        {
            Log.LogTrace(
                "[{TaskName}] {Action} {Buffer} @ {ChannelInfo}",
                taskName,
                action,
                bufferConsumer.ToDebugString(IncludeHash),
                channelInfo);
        }
    }

    public static void TracePersist(string action, IBuffer buffer, object channelInfo, long checkpointId)
    {
        if (Log.IsEnabled(LogLevel.Trace))
        {
            Log.LogTrace(
                "{Action} {Buffer}, checkpoint {CheckpointId} @ {ChannelInfo}",
                action,
                buffer.ToDebugString(IncludeHash),
                checkpointId,
                channelInfo);
        }
    }
}
