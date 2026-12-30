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

using FlinkNet.Core.Io;

namespace FlinkNet.Runtime.Io.Network.Api.Writer;

/// <summary>This is the default implementation of the <see cref="IChannelSelector{T}"/> interface. It
/// represents a simple round-robin strategy, i.e. regardless of the record every attached exactly one output
/// channel is selected at a time.</summary>
/// <typeparam name="T">the type of record which is sent through the attached output gate</typeparam>
public class RoundRobinChannelSelector<T> : IChannelSelector<T>
    where T : IIOReadableWritable
{
    /// <summary>Stores the index of the channel to send the next record to.</summary>
    private int _nextChannelToSendTo = -1;

    private int _numberOfChannels;

    public bool IsBroadcast => false;

    public void Setup(int numberOfChannels) => _numberOfChannels = numberOfChannels;

    public int SelectChannel(T record)
    {
        _nextChannelToSendTo = (_nextChannelToSendTo + 1) % _numberOfChannels;
        return _nextChannelToSendTo;
    }
}
