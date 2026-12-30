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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Configuration;

namespace FlinkNet.Runtime.State.Metainfo;

/// <summary>
/// Defines the different types of state that live in Flink backends.
///
/// <para>The values are part of the format. Java also has the type <c>KEY_VALUE_V2</c> (4), for the state of
/// the asynchronous state API.</para>
/// </summary>
public enum BackendStateType
{
    KeyValue = 0,
    Operator = 1,
    Broadcast = 2,
    PriorityQueue = 3,
}

/// <summary>Generalized snapshot for meta information about one state in a state backend (e.g.
/// <see cref="RegisteredKeyValueStateBackendMetaInfo{TNamespace, TState}"/>).</summary>
/// <param name="name">The name of the state.</param>
/// <param name="backendStateType">The type of the state.</param>
/// <param name="options">Map of options (encoded as strings) for the state.</param>
/// <param name="serializerSnapshots">The configurations of all the type serializers used with the
/// state.</param>
public sealed class StateMetaInfoSnapshot(
    string name,
    BackendStateType backendStateType,
    IReadOnlyDictionary<string, string> options,
    IReadOnlyDictionary<string, TypeSerializerSnapshot> serializerSnapshots)
{
    /// <summary>Predefined keys for the most common options in the meta info. They are part of the
    /// format.</summary>
    public static class CommonOptionsKeys
    {
        /// <summary>Key to define the <see cref="Api.Common.State.StateDescriptor.StateType"/> of a key/value
        /// keyed-state</summary>
        public const string KeyedStateType = "KEYED_STATE_TYPE";

        /// <summary>Key to define <see cref="OperatorStateMode"/>, about how operator state is distributed on
        /// restore</summary>
        public const string OperatorStateDistributionMode = "OPERATOR_STATE_DISTRIBUTION_MODE";
    }

    /// <summary>Predefined keys for the most common serializer types in the meta info. They are part of the
    /// format.</summary>
    public static class CommonSerializerKeys
    {
        public const string KeySerializer = "KEY_SERIALIZER";

        public const string NamespaceSerializer = "NAMESPACE_SERIALIZER";

        public const string ValueSerializer = "VALUE_SERIALIZER";
    }

    /// <summary>The name of the state.</summary>
    public string Name { get; } = name;

    /// <summary>The type of the state.</summary>
    public BackendStateType BackendStateType { get; } = backendStateType;

    /// <summary>Map of options (encoded as strings) for the state.</summary>
    public IReadOnlyDictionary<string, string> Options { get; } = options;

    /// <summary>The configurations of all the type serializers used with the state.</summary>
    public IReadOnlyDictionary<string, TypeSerializerSnapshot> SerializerSnapshots { get; } =
        serializerSnapshots;

    /// <summary>Returns the snapshot of one of the serializers.</summary>
    /// <param name="key">One of the <see cref="CommonSerializerKeys"/>.</param>
    /// <exception cref="IOException">If there is no such serializer.</exception>
    public TypeSerializerSnapshot GetTypeSerializerSnapshot(string key) =>
        SerializerSnapshots.GetValueOrDefault(key)
            ?? throw new IOException($"The meta information of the state '{Name}' does not contain '{key}'.");

    /// <summary>Returns the value of an option.</summary>
    /// <param name="key">One of the <see cref="CommonOptionsKeys"/>.</param>
    /// <exception cref="IOException">If there is no such option.</exception>
    internal TEnum GetOption<TEnum>(string key)
        where TEnum : struct, Enum =>
        Options.TryGetValue(key, out string? value)
            ? (TEnum)ConfigurationUtils.ConvertToEnum(value, typeof(TEnum))
            : throw new IOException($"The meta information of the state '{Name}' does not contain '{key}'.");

    /// <summary>Creates the <see cref="Options"/> with one option.</summary>
    internal static Dictionary<string, string> CreateOptions<TEnum>(string key, TEnum value)
        where TEnum : struct, Enum =>
        new() { [key] = ConfigurationUtils.GetEnumName(value).ToUpperInvariant() };
}
