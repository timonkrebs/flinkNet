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

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>A <see cref="ISubpartitionSelector{T}"/> that selects all subpartitions in round-robin
/// order.</summary>
public class RoundRobinSubpartitionSelector<T> : ISubpartitionSelector<T>
    where T : class
{
    private readonly DeduplicatedQueue<T> _subpartitions = new();

    private T? _lastReturnedSubpartition;

    private bool _isLastBufferPartialRecord;

    public bool IsMoreSubpartitionSwitchable => !_isLastBufferPartialRecord && !_subpartitions.IsEmpty;

    public bool NotifyDataAvailable(T subpartition) => _subpartitions.Add(subpartition);

    public T? GetNextSubpartitionToConsume()
    {
        if (_isLastBufferPartialRecord)
        {
            return _lastReturnedSubpartition;
        }

        if (!_subpartitions.TryPoll(out T? subpartition))
        {
            return null;
        }
        if (subpartition.Equals(_lastReturnedSubpartition))
        {
            _subpartitions.Add(subpartition);
            _subpartitions.TryPoll(out subpartition);
        }
        _lastReturnedSubpartition = subpartition;
        return subpartition;
    }

    public void MarkLastConsumptionStatus(bool isDataAvailable, bool isPartialRecord)
    {
        if (isDataAvailable)
        {
            _subpartitions.Add(_lastReturnedSubpartition!);
            _isLastBufferPartialRecord = isPartialRecord;
        }
        else
        {
            _subpartitions.Remove(_lastReturnedSubpartition!);
        }
    }
}
