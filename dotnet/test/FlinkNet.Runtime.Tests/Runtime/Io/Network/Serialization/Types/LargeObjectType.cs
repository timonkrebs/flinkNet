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

using FlinkNet.Core.Memory;
using FlinkNet.Tests.TestUtils.Serialization.Types;

namespace FlinkNet.Tests.Runtime.Io.Network.Serialization.Types;

/// <summary>A large <see cref="ISerializationTestType"/>, which is written to a file while it is
/// read.</summary>
public sealed record LargeObjectType(int Size) : ISerializationTestType
{
    // PORT NOTE: Java's records have 12 to 40 MB.
    private const int MinSize = 6 * 1000 * 1000;
    private const int MaxSize = 8 * 1000 * 1000;

    public LargeObjectType()
        : this(0)
    {
    }

    public int Size { get; private set; } = Size;

    public int Length => Size + 4;

    public ISerializationTestType GetRandom(Random rnd) => new LargeObjectType(rnd.Next(MinSize, MaxSize));

    public void Write(IDataOutputView output)
    {
        output.WriteInt(Size);
        for (int i = 0; i < Size / 8; i++)
        {
            output.WriteLong(i);
        }
        for (int i = 0; i < Size % 8; i++)
        {
            output.Write(i);
        }
    }

    public void Read(IDataInputView input)
    {
        Size = input.ReadInt();
        for (int i = 0; i < Size / 8; i++)
        {
            Check(input.ReadLong() == i);
        }
        for (int i = 0; i < Size % 8; i++)
        {
            Check(input.ReadByte() == i);
        }
    }

    private static void Check(bool isCorrect)
    {
        if (!isCorrect)
        {
            throw new IOException("corrupt serialization");
        }
    }
}
