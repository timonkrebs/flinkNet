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

using FlinkNet.Streaming.Api.Operators;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>A key context that only stores the key.</summary>
internal sealed class TestKeyContext<TKey> : IKeyContext<TKey>
{
    public TKey? CurrentKey { get; private set; }

    public bool HasCurrentKey { get; private set; }

    public void SetCurrentKey(TKey newKey)
    {
        CurrentKey = newKey;
        HasCurrentKey = true;
    }
}
