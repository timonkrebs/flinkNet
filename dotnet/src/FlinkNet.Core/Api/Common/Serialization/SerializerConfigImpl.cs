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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Configuration;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.Serialization;

// inside the namespace, so that it hides the namespace FlinkNet.Configuration
using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>The default implement of <see cref="ISerializerConfig"/>.</summary>
[Internal]
public sealed class SerializerConfigImpl : ISerializerConfig
{
    private readonly Configuration _configuration;

    // ------------------------------- User code values --------------------------------------------

    // in registration order (Java: LinkedHashSet), because the POJO serializer numbers the types
    // by their position
    private readonly List<Type> _registeredPojoTypes = [];

    private readonly Dictionary<Type, Type> _registeredTypeInfoFactories = new();

    // --------------------------------------------------------------------------------------------

    public SerializerConfigImpl()
        : this(new Configuration())
    {
    }

    [Internal]
    public SerializerConfigImpl(Configuration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        _configuration = configuration;
    }

    /// <summary>
    /// Registers the given type with the serialization stack. If the type is eventually serialized
    /// as a POJO, then the type is registered with the POJO serializer.
    /// </summary>
    /// <param name="type">The class of the type to register.</param>
    public void RegisterPojoType(Type type)
    {
        if (type is null)
        {
            throw new ArgumentNullException(nameof(type), "Cannot register null type class.");
        }
        if (!_registeredPojoTypes.Contains(type))
        {
            _registeredPojoTypes.Add(type);
        }
    }

    /// <inheritdoc/>
    public IReadOnlyList<Type> RegisteredPojoTypes => _registeredPojoTypes;

    /// <inheritdoc/>
    public IReadOnlyDictionary<Type, Type> RegisteredTypeInfoFactories => _registeredTypeInfoFactories;

    /// <inheritdoc/>
    public bool HasGenericTypesDisabled => !_configuration.Get(PipelineOptions.GenericTypes);

    public void SetGenericTypes(bool genericTypes) =>
        _configuration.Set(PipelineOptions.GenericTypes, genericTypes);

    /// <inheritdoc/>
    public bool IsForceKryoEnabled => _configuration.Get(PipelineOptions.ForceKryo);

    public void SetForceKryo(bool forceKryo) =>
        _configuration.Set(PipelineOptions.ForceKryo, forceKryo);

    /// <inheritdoc/>
    public bool IsForceAvroEnabled => _configuration.Get(PipelineOptions.ForceAvro);

    public void SetForceAvro(bool forceAvro) =>
        _configuration.Set(PipelineOptions.ForceAvro, forceAvro);

    /// <inheritdoc/>
    public bool? IsForceKryoAvroEnabled =>
        _configuration.TryGet(PipelineOptions.ForceKryoAvro, out bool enabled) ? enabled : null;

    public void SetForceKryoAvro(bool forceKryoAvro) =>
        _configuration.Set(PipelineOptions.ForceKryoAvro, forceKryoAvro);

    public override bool Equals(object? obj) =>
        obj is SerializerConfigImpl other
            && _configuration.Equals(other._configuration)
            && _registeredPojoTypes.ToHashSet().SetEquals(other._registeredPojoTypes)
            && _registeredTypeInfoFactories.Count == other._registeredTypeInfoFactories.Count
            && !_registeredTypeInfoFactories.Except(other._registeredTypeInfoFactories).Any();

    public override int GetHashCode() =>
        HashCode.Combine(
            _configuration, _registeredPojoTypes.Count, _registeredTypeInfoFactories.Count);

    public override string ToString() =>
        "SerializerConfig{configuration="
            + _configuration
            + ", registeredPojoTypes=["
            + string.Join(", ", _registeredPojoTypes)
            + "], registeredTypeFactories={"
            + string.Join(", ", _registeredTypeInfoFactories.Select(e => $"{e.Key}={e.Value}"))
            + "}}";

    // ------------------------------ Utilities  ----------------------------------

    /// <inheritdoc/>
    public void Configure(IReadableConfig configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);

        ConfigureSwitches(configuration);
        configuration.IfPresent(
            PipelineOptions.SerializationConfig, ParseSerializationConfigWithExceptionHandling);
    }

    private void ConfigureSwitches(IReadableConfig configuration)
    {
        configuration.IfPresent(PipelineOptions.GenericTypes, SetGenericTypes);
        configuration.IfPresent(PipelineOptions.ForceKryo, SetForceKryo);
        configuration.IfPresent(PipelineOptions.ForceAvro, SetForceAvro);
        configuration.IfPresent(PipelineOptions.ForceKryoAvro, SetForceKryoAvro);
    }

    // PORT NOTE: a .NET type outside of FlinkNet.Core and the runtime's core library is only found
    // by a name that includes its assembly ("Example.Event, Example")
    private static Type LoadClass(string? className, string errorMessage)
    {
        try
        {
            return Type.GetType(className!, throwOnError: true)!;
        }
        catch (Exception e) when (InstantiationUtil.IsTypeNotFound(e))
        {
            throw new ArgumentException(errorMessage, e);
        }
    }

    private void ParseSerializationConfigWithExceptionHandling(IList<string> serializationConfigs)
    {
        try
        {
            ParseSerializationConfig(serializationConfigs);
        }
        catch (Exception e)
        {
            throw new ArgumentException(
                $"Could not configure serializers from [{string.Join(", ", serializationConfigs)}].", e);
        }
    }

    private void ParseSerializationConfig(IList<string> serializationConfigs)
    {
        var serializationConfigByClass = new List<(Type Type, IDictionary<string, string> Config)>();
        foreach (KeyValuePair<string, string> entry
            in serializationConfigs.SelectMany(ConfigurationUtils.ParseStringToMap))
        {
            Type type = LoadClass(entry.Key, "Could not load class for serialization config");
            if (serializationConfigByClass.Exists(e => e.Type == type))
            {
                throw new ArgumentException("Duplicated serializer for the same class.");
            }
            serializationConfigByClass.Add((type, ConfigurationUtils.ParseStringToMap(entry.Value)));
        }

        foreach ((Type type, IDictionary<string, string> config) in serializationConfigByClass)
        {
            if (!config.TryGetValue("type", out string? configType))
            {
                throw new ArgumentException("Serializer type not specified for " + type);
            }
            switch (configType)
            {
                case "pojo":
                    RegisterPojoType(type);
                    break;
                case "typeinfo":
                    ParseAndRegisterTypeFactory(type, config);
                    break;
                case "kryo":
                    // PORT NOTE: an error rather than a silently different serializer for the type
                    throw new ArgumentException(
                        $"Unsupported serializer type kryo for {type}: Kryo is a Java library and"
                            + " is not available in .NET.");
                default:
                    throw new ArgumentException($"Unsupported serializer type {configType} for {type}");
            }
        }
    }

    private void ParseAndRegisterTypeFactory(Type type, IDictionary<string, string> config)
    {
        config.TryGetValue("class", out string? factoryName);
        // PORT NOTE: Java also registers the factory in the static map of TypeExtractor, which is
        // not ported yet
        RegisterTypeWithTypeInfoFactory(
            type, LoadClass(factoryName, "Could not load TypeInfoFactory's class"));
    }

    private void RegisterTypeWithTypeInfoFactory(Type type, Type factory)
    {
        if (!typeof(TypeInfoFactory).IsAssignableFrom(factory))
        {
            throw new ArgumentException("Class is not a TypeInfoFactory.");
        }
        if (!_registeredTypeInfoFactories.TryAdd(type, factory))
        {
            throw new InvalidTypesException(
                "A TypeInfoFactory for type '" + type + "' is already registered.");
        }
    }

    /// <inheritdoc cref="ISerializerConfig.Copy"/>
    public SerializerConfigImpl Copy()
    {
        // PORT NOTE: Java's copy() first applies the serialization config of the own configuration
        // again and then adds the registrations. If that config lists a type info factory, this
        // fails with "already registered", and POJO types can end up in a different order. The
        // port only copies the registrations.
        var newSerializerConfig = new SerializerConfigImpl();
        newSerializerConfig.ConfigureSwitches(_configuration);
        newSerializerConfig._registeredPojoTypes.AddRange(_registeredPojoTypes);
        foreach ((Type type, Type factory) in _registeredTypeInfoFactories)
        {
            newSerializerConfig._registeredTypeInfoFactories.Add(type, factory);
        }
        return newSerializerConfig;
    }

    ISerializerConfig ISerializerConfig.Copy() => Copy();
}
