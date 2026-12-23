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
using FlinkNet.Core.Memory;

namespace FlinkNet.Util;

/// <summary>LinkedOptionalMapSerializer - A serializer of
/// <see cref="LinkedOptionalMap{TKey, TValue}"/>.</summary>
[Internal]
public static class LinkedOptionalMapSerializer
{
    /// <summary>This header is used for sanity checks on input streams.</summary>
    private const long Header = 0x4f2c69a3d70L;

    public static void WriteOptionalMap<TKey, TValue>(
        IDataOutputView output,
        LinkedOptionalMap<TKey, TValue> map,
        Action<IDataOutputView, TKey> keyWriter,
        Action<IDataOutputView, TValue> valueWriter)
        where TKey : class
        where TValue : class
    {
        output.WriteLong(Header);
        output.WriteInt(map.Count);
        foreach ((string keyName, TKey? key, TValue? value) in map)
        {
            output.WriteUTF(keyName);
            WriteOptional(output, keyWriter, key);
            WriteOptional(output, valueWriter, value);
        }
    }

    /// <summary>Reads a map. A key or value for which the reader returns null is absent.</summary>
    /// <param name="input">The input view to read from.</param>
    /// <param name="keyReader">Reads a key, given its name.</param>
    /// <param name="valueReader">Reads a value, given the name of the key.</param>
    /// <exception cref="InvalidOperationException">If there is no map in the input view.</exception>
    public static LinkedOptionalMap<TKey, TValue> ReadOptionalMap<TKey, TValue>(
        IDataInputView input,
        Func<IDataInputView, string, TKey?> keyReader,
        Func<IDataInputView, string, TValue?> valueReader)
        where TKey : class
        where TValue : class
    {
        long header = input.ReadLong();
        if (header != Header)
        {
            throw new InvalidOperationException($"Corrupted stream received header {header}");
        }

        int mapSize = input.ReadInt();
        var map = new LinkedOptionalMap<TKey, TValue>();
        for (int i = 0; i < mapSize; i++)
        {
            string keyName = input.ReadUTF();
            TKey? key = ReadOptional(input, keyName, keyReader);
            TValue? value = ReadOptional(input, keyName, valueReader);
            map.Put(keyName, key, value);
        }
        return map;
    }

    private static void WriteOptional<T>(IDataOutputView output, Action<IDataOutputView, T> writer, T? item)
        where T : class
    {
        output.WriteBoolean(item is not null);
        if (item is not null)
        {
            // the frame lets the reader continue after an item that it cannot read
            var frame = new DataOutputSerializer(64);
            writer(frame, item);
            output.WriteInt(frame.Length);
            output.Write(frame.GetSharedBuffer(), 0, frame.Length);
        }
    }

    private static T? ReadOptional<T>(
        IDataInputView input, string keyName, Func<IDataInputView, string, T?> reader)
        where T : class
    {
        if (!input.ReadBoolean())
        {
            return null;
        }
        byte[] buffer = new byte[input.ReadInt()];
        input.ReadFully(buffer);
        return reader(new DataInputDeserializer(buffer), keyName);
    }
}
