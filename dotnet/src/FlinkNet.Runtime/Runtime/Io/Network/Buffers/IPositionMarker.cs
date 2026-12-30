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

namespace FlinkNet.Runtime.Io.Network.Buffers;

/// <summary>
/// Holds a reference to the current writer position. Negative values indicate that writer
/// (<see cref="BufferBuilder"/>) has finished. Value <see cref="FinishedEmpty"/> represents finished empty
/// buffer. Implementations are thread safe.
/// </summary>
internal interface IPositionMarker
{
    const int FinishedEmpty = int.MinValue;

    int Get();

    static bool IsFinished(int position) => position < 0;

    static int GetAbsolute(int position) => position == FinishedEmpty ? 0 : Math.Abs(position);
}
