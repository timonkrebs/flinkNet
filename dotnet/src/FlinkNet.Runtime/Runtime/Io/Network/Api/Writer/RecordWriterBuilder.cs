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

using FlinkNet.Configuration;
using FlinkNet.Core.Io;

namespace FlinkNet.Runtime.Io.Network.Api.Writer;

/// <summary>Utility class to encapsulate the logic of building a <see cref="RecordWriter{T}"/>
/// instance.</summary>
public class RecordWriterBuilder<T>
    where T : IIOReadableWritable
{
    private IChannelSelector<T> _selector = new RoundRobinChannelSelector<T>();

    private long _timeout = -1;

    private string? _taskName = "test";

    private bool _enabledAdaptivePartitioner;

    private int _maxTraverseSize =
        NettyShuffleEnvironmentOptions.AdaptivePartitionerMaxTraverseSize.DefaultValue;

    public RecordWriterBuilder<T> SetChannelSelector(IChannelSelector<T> selector)
    {
        _selector = selector;
        return this;
    }

    public RecordWriterBuilder<T> SetTimeout(long timeout)
    {
        _timeout = timeout;
        return this;
    }

    public RecordWriterBuilder<T> SetTaskName(string? taskName)
    {
        _taskName = taskName;
        return this;
    }

    public RecordWriterBuilder<T> SetEnabledAdaptivePartitioner(bool enabledAdaptivePartitioner)
    {
        _enabledAdaptivePartitioner = enabledAdaptivePartitioner;
        return this;
    }

    public RecordWriterBuilder<T> SetMaxTraverseSize(int maxTraverseSize)
    {
        _maxTraverseSize = maxTraverseSize;
        return this;
    }

    public RecordWriter<T> Build(IResultPartitionWriter writer)
    {
        if (_selector.IsBroadcast)
        {
            return new BroadcastRecordWriter<T>(writer, _timeout, _taskName);
        }
        return _enabledAdaptivePartitioner
            ? new AdaptiveLoadBasedRecordWriter<T>(writer, _timeout, _taskName, _maxTraverseSize)
            : new ChannelSelectorRecordWriter<T>(writer, _selector, _timeout, _taskName);
    }
}
