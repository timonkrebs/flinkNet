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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Configuration;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Serialization;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// Tests for <see cref="SerializerConfigImpl"/>.
///
/// <para>PORT NOTE: Java's tests for the registration of Kryo types use POJO types here, because
/// Kryo is not available in .NET.</para>
/// </summary>
public class SerializerConfigImplTest
{
    private const string TestClass =
        "FlinkNet.Tests.Api.Common.Serialization.SerializerConfigImplTest, FlinkNet.Core.Tests";

    private const string TestType1Class =
        "FlinkNet.Tests.Api.Common.Serialization.SerializerConfigImplTest+TestType1, FlinkNet.Core.Tests";

    private const string TestType2Class =
        "FlinkNet.Tests.Api.Common.Serialization.SerializerConfigImplTest+TestType2, FlinkNet.Core.Tests";

    private const string FactoryClass =
        "FlinkNet.Tests.Api.Common.Serialization.SerializerConfigImplTest+TestTypeInfoFactory, FlinkNet.Core.Tests";

    private const string OtherFactoryClass =
        "FlinkNet.Tests.Api.Common.Serialization.SerializerConfigImplTest+OtherTypeInfoFactory, FlinkNet.Core.Tests";

    [Fact]
    public void TestReadingDefaultConfig()
    {
        var config = new SerializerConfigImpl();

        // mutate config according to configuration
        config.Configure(new Configuration());

        Assert.Equal(new SerializerConfigImpl(), config);
    }

    [Fact]
    public void TestDoubleTypeRegistration()
    {
        var config = new SerializerConfigImpl();

        foreach (Type type in new[] { typeof(double), typeof(int), typeof(double) })
        {
            config.RegisterPojoType(type);
        }

        Assert.Equal([typeof(double), typeof(int)], config.RegisteredPojoTypes);
        Assert.Throws<ArgumentNullException>(() => config.RegisterPojoType(null!));
    }

    [Fact]
    public void TestNotOverridingRegisteredPojoTypesWithDefaultsFromConfiguration()
    {
        var config = new SerializerConfigImpl();
        config.RegisterPojoType(typeof(SerializerConfigImplTest));
        config.RegisterPojoType(typeof(TestType1));

        // mutate config according to configuration
        config.Configure(new Configuration());

        Assert.Equal([typeof(SerializerConfigImplTest), typeof(TestType1)], config.RegisteredPojoTypes);
    }

    [Fact]
    public void TestLoadingPojoTypesFromSerializationConfig()
    {
        SerializerConfigImpl serializerConfig = GetConfiguredSerializerConfig(
            $"['{TestType2Class}': {{type: pojo}}, '{TestClass}': {{type: pojo}}, '{TestType1Class}': {{type: pojo}}]");

        // in the order of the configuration, which the POJO serializer relies on
        Assert.Equal(
            [typeof(TestType2), typeof(SerializerConfigImplTest), typeof(TestType1)],
            serializerConfig.RegisteredPojoTypes);
    }

    [Fact]
    public void TestLoadingTypeInfoFactoriesFromSerializationConfig()
    {
        SerializerConfigImpl serializerConfig = GetConfiguredSerializerConfig(
            $"{{'{TestClass}': {{type: typeinfo, class: '{FactoryClass}'}}}}");

        Assert.Equal(
            new Dictionary<Type, Type> { [typeof(SerializerConfigImplTest)] = typeof(TestTypeInfoFactory) },
            serializerConfig.RegisteredTypeInfoFactories);

        // a type has one factory
        Exception exception = Assert.Throws<ArgumentException>(
            () => serializerConfig.Configure(
                Configuration.FromMap(
                    new Dictionary<string, string>
                    {
                        [PipelineOptions.SerializationConfig.Key] =
                            $"{{'{TestClass}': {{type: typeinfo, class: '{FactoryClass}'}}}}",
                    })));
        Assert.Equal(
            $"A TypeInfoFactory for type '{typeof(SerializerConfigImplTest)}' is already registered.",
            Assert.IsType<InvalidTypesException>(exception.InnerException).Message);
    }

    /// <summary>
    /// The type extraction uses the configured factories. In Java, only one config per process can
    /// contain them.
    /// </summary>
    [Fact]
    public void TestTypeExtractionUsesConfiguredTypeInfoFactories()
    {
        string serializationConfig = $"{{'{TestClass}': {{type: typeinfo, class: '{FactoryClass}'}}}}";
        GetConfiguredSerializerConfig(serializationConfig);
        GetConfiguredSerializerConfig(serializationConfig);

        // thrown by the factory
        Assert.Throws<NotSupportedException>(TypeInformation.Of<SerializerConfigImplTest>);

        AssertIllegal(
            $"{{'{TestClass}': {{type: typeinfo, class: '{OtherFactoryClass}'}}}}",
            $"A TypeInfoFactory for type '{typeof(SerializerConfigImplTest)}' is already registered.");
    }

    [Fact]
    public void TestLoadingIllegalSerializationConfig()
    {
        AssertIllegal(
            $"['{TestClass}': {{type: pojo}}, '{TestClass}': {{type: pojo}}]",
            "Duplicated serializer for the same class.");
        AssertIllegal(
            $"{{'{TestClass}': {{class: '{FactoryClass}'}}}}",
            $"Serializer type not specified for {typeof(SerializerConfigImplTest)}");
        AssertIllegal(
            $"{{'{TestClass}': {{type: random}}}}",
            $"Unsupported serializer type random for {typeof(SerializerConfigImplTest)}");

        AssertIllegal(
            "{does.not.Exist: {type: pojo}}", "Could not load class for serialization config");
        AssertIllegal(
            $"{{'{TestClass}': {{type: typeinfo, class: does.not.Exist}}}}",
            "Could not load TypeInfoFactory's class");
        AssertIllegal(
            $"{{'{TestClass}': {{type: typeinfo}}}}", "Could not load TypeInfoFactory's class");
        AssertIllegal(
            $"{{'{TestClass}': {{type: typeinfo, class: '{TestType1Class}'}}}}",
            "Class is not a TypeInfoFactory.");
    }

    /// <summary>
    /// Kryo is not available in .NET. A type must not silently get a different serializer than the
    /// one it is configured with.
    /// </summary>
    [Fact]
    public void TestKryoIsRejected()
    {
        AssertIllegal(
            $"{{'{TestClass}': {{type: kryo}}}}",
            $"Unsupported serializer type kryo for {typeof(SerializerConfigImplTest)}: Kryo is a Java"
                + " library and is not available in .NET.");
    }

    [Fact]
    public void TestEquality()
    {
        SerializerConfigImpl first = GetConfiguredSerializerConfig(
            $"['{TestType1Class}': {{type: pojo}}, '{TestType2Class}': {{type: pojo}}]");
        SerializerConfigImpl second = GetConfiguredSerializerConfig(
            $"['{TestType2Class}': {{type: pojo}}, '{TestType1Class}': {{type: pojo}}]");
        SerializerConfigImpl withFactory = GetConfiguredSerializerConfig(
            $"{{'{TestClass}': {{type: typeinfo, class: '{FactoryClass}'}}}}");

        // Java's sets and maps compare without their order
        Assert.Equal(first, second);
        Assert.Equal(first.GetHashCode(), second.GetHashCode());

        Assert.NotEqual(first, withFactory);
        Assert.NotEqual(new SerializerConfigImpl(), first);
        Assert.NotEqual(new SerializerConfigImpl(), withFactory);
        Assert.NotEqual(
            GetConfiguredSerializerConfig(
                $"{{'{TestType1Class}': {{type: typeinfo, class: '{FactoryClass}'}}}}"),
            withFactory);

        second.SetForceKryoAvro(false);
        Assert.NotEqual(first, second);
    }

    [Fact]
    public void TestCopyDefaultSerializationConfig()
    {
        var config = new SerializerConfigImpl();
        config.Configure(new Configuration());

        Assert.Equal(config, config.Copy());
    }

    [Fact]
    public void TestCopySerializerConfig()
    {
        SerializerConfigImpl serializerConfig = GetConfiguredSerializerConfig(
            $"['{TestClass}': {{type: typeinfo, class: '{FactoryClass}'}}, '{TestType1Class}': {{type: pojo}}]");
        serializerConfig.SetGenericTypes(false);
        serializerConfig.SetForceKryo(true);
        serializerConfig.SetForceAvro(true);
        serializerConfig.SetForceKryoAvro(false);

        ISerializerConfig copy = ((ISerializerConfig)serializerConfig).Copy();
        Assert.Equal(serializerConfig, copy);

        // the copy is independent
        ((SerializerConfigImpl)copy).RegisterPojoType(typeof(TestType2));
        ((SerializerConfigImpl)copy).SetForceKryo(false);
        Assert.Equal([typeof(TestType1)], serializerConfig.RegisteredPojoTypes);
        Assert.True(serializerConfig.IsForceKryoEnabled);
    }

    /// <summary>
    /// Java's <c>copy()</c> fails for a config whose own configuration lists a type info factory,
    /// which is the case for every config that an environment creates from a configuration file.
    /// </summary>
    [Fact]
    public void TestCopyConfigWithSharedConfiguration()
    {
        Configuration configuration = Configuration.FromMap(
            new Dictionary<string, string>
            {
                [PipelineOptions.SerializationConfig.Key] =
                    $"['{TestClass}': {{type: typeinfo, class: '{FactoryClass}'}}, '{TestType1Class}': {{type: pojo}}]",
            });
        var serializerConfig = new SerializerConfigImpl(configuration);
        serializerConfig.RegisterPojoType(typeof(TestType2));
        serializerConfig.Configure(configuration);

        SerializerConfigImpl copy = serializerConfig.Copy();

        Assert.Equal([typeof(TestType2), typeof(TestType1)], copy.RegisteredPojoTypes);
        Assert.Equal(serializerConfig.RegisteredTypeInfoFactories, copy.RegisteredTypeInfoFactories);
    }

    private static void AssertIllegal(string serializationConfig, string expectedMessage)
    {
        var exception = Assert.Throws<ArgumentException>(
            () => GetConfiguredSerializerConfig(serializationConfig));
        Assert.StartsWith("Could not configure serializers from [", exception.Message);
        Assert.Equal(expectedMessage, exception.InnerException!.Message);
    }

    private static SerializerConfigImpl GetConfiguredSerializerConfig(string serializationConfig)
    {
        var configuration = new Configuration();
        configuration.SetString(PipelineOptions.SerializationConfig.Key, serializationConfig);

        var serializerConfig = new SerializerConfigImpl();
        serializerConfig.Configure(configuration);
        return serializerConfig;
    }

    private sealed class TestType1;

    private sealed class TestType2;

    private class TestTypeInfoFactory : TypeInfoFactory<SerializerConfigImplTest>
    {
        public override TypeInformation<SerializerConfigImplTest> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            throw new NotSupportedException();
    }

    private sealed class OtherTypeInfoFactory : TestTypeInfoFactory;
}
