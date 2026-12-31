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
using FlinkNet.Runtime.Util;

namespace FlinkNet.Runtime.State;

/// <summary>
/// This class provides access to input streams that contain data of one state partition of a partitionable
/// state.
///
/// <para>TODO use bounded stream that fail fast if the limit is exceeded on corrupted reads.</para>
/// </summary>
[PublicEvolving]
public class StatePartitionStreamProvider
{
    /// <summary>A ready-made stream that contains data for one state partition</summary>
    private readonly Stream? _stream;

    /// <summary>Holds potential exception that happened when actually trying to create the stream</summary>
    private readonly IOException? _creationException;

    public StatePartitionStreamProvider(IOException creationException)
    {
        ArgumentNullException.ThrowIfNull(creationException);
        _creationException = creationException;
    }

    public StatePartitionStreamProvider(Stream stream)
    {
        ArgumentNullException.ThrowIfNull(stream);
        _stream = new NonClosingInputStreamDecorator(stream);
    }

    /// <summary>Returns a stream with the data of one state partition.</summary>
    public Stream GetStream() =>
        _stream ?? throw new IOException(_creationException!.Message, _creationException);
}
