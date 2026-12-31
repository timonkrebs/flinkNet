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

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// Interface for setting and querying the current key of keyed operations.
///
/// <para>This is mainly used by the timer system to query the key when creating timers and to set the correct
/// key context when firing a timer.</para>
/// </summary>
public interface IKeyContext
{
    void SetCurrentKey(object key);

    /// <summary>The current key, or null if there is none.</summary>
    object? CurrentKey { get; }
}

/// <summary>
/// Interface for setting and querying the current key of keyed operations.
///
/// <para>PORT NOTE: Java only has the <see cref="IKeyContext"/>, since all of its keys are objects. This one
/// does not box a key.</para>
/// </summary>
/// <typeparam name="TKey">The type of the keys.</typeparam>
public interface IKeyContext<TKey>
{
    void SetCurrentKey(TKey newKey);

    /// <summary>The current key. It is the default value if there is none.</summary>
    TKey? CurrentKey { get; }

    /// <summary>Whether there is a current key.</summary>
    bool HasCurrentKey { get; }
}
