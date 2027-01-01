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

using FlinkNet.Streaming.Runtime.StreamRecords;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>RecordAttributesValve combine RecordAttributes from different input channels.</summary>
/// <param name="numInputChannels">The number of input channels.</param>
public class RecordAttributesCombiner(int numInputChannels)
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(RecordAttributesCombiner));

    private readonly RecordAttributes?[] _allChannelRecordAttributes =
        new RecordAttributes?[numInputChannels];

    private int _backlogChannelCount;

    private int _backlogUndefinedChannelCount = numInputChannels;

    private RecordAttributes? _lastOutputAttributes;

    public void InputRecordAttributes(RecordAttributes recordAttributes, int channelIndex, IDataOutput output)
    {
        Log.LogDebug(
            "RecordAttributes: {RecordAttributes} from channel idx: {ChannelIndex}",
            recordAttributes,
            channelIndex);
        RecordAttributes? lastChannelRecordAttributes = _allChannelRecordAttributes[channelIndex];
        _allChannelRecordAttributes[channelIndex] = recordAttributes;

        // skip if the input RecordAttributes of the input channel is the same as the last.
        if (recordAttributes.Equals(lastChannelRecordAttributes))
        {
            return;
        }

        if ((CombineIsBacklog(lastChannelRecordAttributes, recordAttributes)
                ?? _lastOutputAttributes?.IsBacklog) is not { } isBacklog)
        {
            return;
        }

        RecordAttributes outputAttributes = new RecordAttributesBuilder([]).SetBacklog(isBacklog).Build();
        if (!outputAttributes.Equals(_lastOutputAttributes))
        {
            output.EmitRecordAttributes(outputAttributes);
            _lastOutputAttributes = outputAttributes;
        }
    }

    /// <summary>If any of the input channels is backlog, the combined RecordAttributes is backlog. Return
    /// null if the isBacklog cannot be determined, i.e. when none of the input channel is processing backlog
    /// and some input channels are undefined.</summary>
    private bool? CombineIsBacklog(RecordAttributes? lastRecordAttributes, RecordAttributes recordAttributes)
    {
        if (lastRecordAttributes is null)
        {
            _backlogUndefinedChannelCount--;
            if (recordAttributes.IsBacklog)
            {
                _backlogChannelCount++;
            }
        }
        else if (lastRecordAttributes.IsBacklog != recordAttributes.IsBacklog)
        {
            _backlogChannelCount += recordAttributes.IsBacklog ? 1 : -1;
        }

        // The input is processing backlog if any channel is processing backlog
        if (_backlogChannelCount > 0)
        {
            return true;
        }

        // None of the input channel is processing backlog: it is unknown as long as some are undefined
        return _backlogUndefinedChannelCount > 0 ? null : false;
    }
}
