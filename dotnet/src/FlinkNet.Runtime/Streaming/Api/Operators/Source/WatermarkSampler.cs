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
using FlinkNet.Streaming.Api.Watermarks;

namespace FlinkNet.Streaming.Api.Operators.Source;

/// <summary>
/// Allows to sample latest watermark values and store those samples in a ring buffer. Returns
/// <see cref="Watermark.Uninitialized"/> until fully initialized.
///
/// <para>Special case for capacity = 0, then sampling is not used, and then always latest value is reported
/// as oldest</para>
/// </summary>
[Internal]
public class WatermarkSampler
{
    private readonly long[] _watermarksRingBuffer;

    /// <summary>The index of the oldest sample, which is the next one to be replaced.</summary>
    private int _oldest;

    public WatermarkSampler(int capacity)
    {
        _watermarksRingBuffer = new long[capacity];
        Array.Fill(_watermarksRingBuffer, Watermark.Uninitialized.Timestamp);
    }

    public void AddLatest(long watermark) => Latest = watermark;

    public void Sample()
    {
        if (_watermarksRingBuffer.Length > 0)
        {
            _watermarksRingBuffer[_oldest] = Latest;
            _oldest = (_oldest + 1) % _watermarksRingBuffer.Length;
        }
    }

    public long Latest { get; private set; } = Watermark.Uninitialized.Timestamp;

    public long OldestSample => _watermarksRingBuffer.Length == 0 ? Latest : _watermarksRingBuffer[_oldest];
}
