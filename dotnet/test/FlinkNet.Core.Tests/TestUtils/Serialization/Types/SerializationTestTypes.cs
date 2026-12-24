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
using FlinkNet.Core.Memory;

namespace FlinkNet.Tests.TestUtils.Serialization.Types;

/// <summary>
/// A record for tests of serialization.
///
/// <para>PORT NOTE: Java has a file for each of these types. Their factory is an enum in Java.</para>
/// </summary>
public interface ISerializationTestType : IIOReadableWritable
{
    private static readonly ISerializationTestType[] Types =
    [
        new BooleanType(), new ByteArrayType(), new ByteSubArrayType(), new ByteType(), new CharType(),
        new DoubleType(), new FloatType(), new IntType(), new LongType(), new ShortType(),
        new UnsignedByteType(), new UnsignedShortType(), new AsciiStringType(),
    ];

    /// <summary>The number of bytes that are written.</summary>
    int Length { get; }

    /// <summary>Creates another record of the same type with a random value.</summary>
    ISerializationTestType GetRandom(Random rnd);

    /// <summary>Creates random records of random types.</summary>
    static IEnumerable<ISerializationTestType> RandomRecords(int numElements, Random rnd) =>
        Enumerable.Range(0, numElements).Select(_ => Types[rnd.Next(Types.Length)].GetRandom(rnd));
}

/// <summary>A random bool.</summary>
public sealed record BooleanType : ISerializationTestType
{
    private bool _value;

    public int Length => 1;

    public ISerializationTestType GetRandom(Random rnd) => new BooleanType { _value = rnd.Next(2) == 0 };

    public void Write(IDataOutputView output) => output.WriteBoolean(_value);

    public void Read(IDataInputView input) => _value = input.ReadBoolean();
}

/// <summary>A random byte array.</summary>
public sealed record ByteArrayType : ISerializationTestType
{
    private const int MaxLen = 512 * 15;

    private byte[] _data = [];

    public int Length => _data.Length + 4;

    public ISerializationTestType GetRandom(Random rnd)
    {
        var data = new byte[rnd.Next(MaxLen) + 1];
        rnd.NextBytes(data);
        return new ByteArrayType { _data = data };
    }

    public void Write(IDataOutputView output)
    {
        output.WriteInt(_data.Length);
        output.Write(_data);
    }

    public void Read(IDataInputView input)
    {
        _data = new byte[input.ReadInt()];
        input.ReadFully(_data);
    }

    public bool Equals(ByteArrayType? other) =>
        other is not null && _data.AsSpan().SequenceEqual(other._data);

    public override int GetHashCode() => _data.Length;
}

/// <summary>The first bytes of a longer array.</summary>
public sealed record ByteSubArrayType : ISerializationTestType
{
    private const int MaxLen = 512;

    private readonly byte[] _data = new byte[MaxLen];

    private int _len;

    public int Length => _len + 4;

    public ISerializationTestType GetRandom(Random rnd)
    {
        var random = new ByteSubArrayType { _len = rnd.Next(MaxLen) + 1 };
        rnd.NextBytes(random._data.AsSpan(0, random._len));
        return random;
    }

    public void Write(IDataOutputView output)
    {
        output.WriteInt(_len);
        output.Write(_data, 0, _len);
    }

    public void Read(IDataInputView input)
    {
        _len = input.ReadInt();
        input.ReadFully(_data, 0, _len);
    }

    public bool Equals(ByteSubArrayType? other) =>
        other is not null && _data.AsSpan(0, _len).SequenceEqual(other._data.AsSpan(0, other._len));

    public override int GetHashCode() => _len;
}

/// <summary>A random signed byte.</summary>
public sealed record ByteType : ISerializationTestType
{
    private sbyte _value;

    public int Length => 1;

    public ISerializationTestType GetRandom(Random rnd) =>
        new ByteType { _value = (sbyte)rnd.Next(sbyte.MinValue, sbyte.MaxValue + 1) };

    public void Write(IDataOutputView output) => output.WriteByte(_value);

    public void Read(IDataInputView input) => _value = (sbyte)input.ReadByte();
}

/// <summary>A random char.</summary>
public sealed record CharType : ISerializationTestType
{
    private char _value;

    public int Length => 2;

    public ISerializationTestType GetRandom(Random rnd) => new CharType { _value = (char)rnd.Next(10000) };

    public void Write(IDataOutputView output) => output.WriteChar(_value);

    public void Read(IDataInputView input) => _value = input.ReadChar();
}

/// <summary>A random double.</summary>
public sealed record DoubleType : ISerializationTestType
{
    private double _value;

    public int Length => 8;

    public ISerializationTestType GetRandom(Random rnd) => new DoubleType { _value = rnd.NextDouble() };

    public void Write(IDataOutputView output) => output.WriteDouble(_value);

    public void Read(IDataInputView input) => _value = input.ReadDouble();
}

/// <summary>A random float.</summary>
public sealed record FloatType : ISerializationTestType
{
    private float _value;

    public int Length => 4;

    public ISerializationTestType GetRandom(Random rnd) => new FloatType { _value = rnd.NextSingle() };

    public void Write(IDataOutputView output) => output.WriteFloat(_value);

    public void Read(IDataInputView input) => _value = input.ReadFloat();
}

/// <summary>A random int.</summary>
public sealed record IntType : ISerializationTestType
{
    private int _value;

    public int Length => 4;

    public ISerializationTestType GetRandom(Random rnd) =>
        new IntType { _value = rnd.Next(int.MinValue, int.MaxValue) };

    public void Write(IDataOutputView output) => output.WriteInt(_value);

    public void Read(IDataInputView input) => _value = input.ReadInt();
}

/// <summary>A random long.</summary>
public sealed record LongType : ISerializationTestType
{
    private long _value;

    public int Length => 8;

    public ISerializationTestType GetRandom(Random rnd) =>
        new LongType { _value = rnd.NextInt64(long.MinValue, long.MaxValue) };

    public void Write(IDataOutputView output) => output.WriteLong(_value);

    public void Read(IDataInputView input) => _value = input.ReadLong();
}

/// <summary>A random short.</summary>
public sealed record ShortType : ISerializationTestType
{
    private short _value;

    public int Length => 2;

    public ISerializationTestType GetRandom(Random rnd) =>
        new ShortType { _value = (short)rnd.Next(short.MinValue, short.MaxValue + 1) };

    public void Write(IDataOutputView output) => output.WriteShort(_value);

    public void Read(IDataInputView input) => _value = input.ReadShort();
}

/// <summary>A random byte that is negative if it is read with a sign.</summary>
public sealed record UnsignedByteType : ISerializationTestType
{
    private int _value;

    public int Length => 1;

    public ISerializationTestType GetRandom(Random rnd) =>
        new UnsignedByteType { _value = rnd.Next(128, 256) };

    public void Write(IDataOutputView output) => output.WriteByte(_value);

    public void Read(IDataInputView input) => _value = input.ReadUnsignedByte();
}

/// <summary>A random ushort that is negative if it is read with a sign.</summary>
public sealed record UnsignedShortType : ISerializationTestType
{
    private int _value;

    public int Length => 2;

    public ISerializationTestType GetRandom(Random rnd) =>
        new UnsignedShortType { _value = rnd.Next(32768, 65536) };

    public void Write(IDataOutputView output) => output.WriteShort(_value);

    public void Read(IDataInputView input) => _value = input.ReadUnsignedShort();
}

/// <summary>A random string of ASCII characters.</summary>
public sealed record AsciiStringType : ISerializationTestType
{
    private const int MaxLen = 1500;

    private string _value = "";

    public int Length => _value.Length + 2;

    public ISerializationTestType GetRandom(Random rnd)
    {
        var value = new char[rnd.Next(MaxLen + 1)];
        for (int i = 0; i < value.Length; i++)
        {
            // 1--127
            value[i] = (char)rnd.Next(1, 128);
        }
        return new AsciiStringType { _value = new string(value) };
    }

    public void Write(IDataOutputView output) => output.WriteUTF(_value);

    public void Read(IDataInputView input) => _value = input.ReadUTF();
}
