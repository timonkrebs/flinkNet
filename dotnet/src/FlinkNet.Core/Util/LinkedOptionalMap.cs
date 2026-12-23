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


using System.Collections;
using FlinkNet.Annotations;

namespace FlinkNet.Util;

/// <summary>
/// A LinkedOptionalMap is an order preserving map where keys have a unique string name, but are
/// optionally present, and the values are optional.
///
/// <para>PORT NOTE: Java's functions to merge two maps are not ported, since only its Kryo serializer
/// uses them. Neither is <c>unwrapOptionals</c>: its exception does not tell why a key or a value is
/// absent.</para>
/// </summary>
/// <typeparam name="TKey">The type of the keys.</typeparam>
/// <typeparam name="TValue">The type of the values.</typeparam>
[Internal]
public sealed class LinkedOptionalMap<TKey, TValue> : IEnumerable<LinkedOptionalMap<TKey, TValue>.Entry>
    where TKey : class
    where TValue : class
{
    private readonly List<Entry> _entries = [];

    private readonly Dictionary<string, int> _positions = [];

    /// <summary>An entry of the map.</summary>
    /// <param name="KeyName">The unique name of the key.</param>
    /// <param name="Key">The key, or null if it is absent.</param>
    /// <param name="Value">The value, or null if it is absent.</param>
    public sealed record Entry(string KeyName, TKey? Key, TValue? Value);

    public int Count => _entries.Count;

    /// <summary>Returns the key names added to this map.</summary>
    public IEnumerable<string> KeyNames => _entries.Select(entry => entry.KeyName);

    /// <summary>Adds an entry. If there already is one with the same name, a key or value that is not
    /// null replaces the existing one.</summary>
    public void Put(string keyName, TKey? key, TValue? value)
    {
        ArgumentNullException.ThrowIfNull(keyName);

        if (_positions.TryGetValue(keyName, out int position))
        {
            Entry entry = _entries[position];
            _entries[position] = new Entry(keyName, key ?? entry.Key, value ?? entry.Value);
        }
        else
        {
            _positions.Add(keyName, _entries.Count);
            _entries.Add(new Entry(keyName, key, value));
        }
    }

    /// <summary>Returns the key names of any keys or values that are absent.</summary>
    public IReadOnlyList<string> AbsentKeysOrValues() =>
        _entries.Where(IsKeyOrValueAbsent).Select(entry => entry.KeyName).ToArray();

    /// <summary>Checks whether there are entries with absent keys or values.</summary>
    public bool HasAbsentKeysOrValues() => _entries.Exists(IsKeyOrValueAbsent);

    private static bool IsKeyOrValueAbsent(Entry entry) => entry.Key is null || entry.Value is null;

    /// <summary>Returns the entries whose key and value are present.</summary>
    public IReadOnlyList<KeyValuePair<TKey, TValue>> GetPresentEntries() =>
        _entries.Where(entry => !IsKeyOrValueAbsent(entry))
            .Select(entry => KeyValuePair.Create(entry.Key!, entry.Value!))
            .ToArray();

    public IEnumerator<Entry> GetEnumerator() => _entries.GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}
