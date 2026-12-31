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

using FlinkNet.Configuration;
using FlinkNet.Core.Execution;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for the <see cref="StateBackendLoader"/>. Not in Java, which only tests it together with
/// whole jobs.</summary>
public class StateBackendLoaderTest
{
    private static IStateBackend Load(
        IStateBackend? fromApplication = null,
        Configuration? jobConfig = null,
        Configuration? clusterConfig = null) =>
        StateBackendLoader.FromApplicationOrConfigOrDefault(
            fromApplication, jobConfig ?? new Configuration(), clusterConfig ?? new Configuration(), null);

    private static Configuration ConfigWith(string stateBackend)
    {
        var config = new Configuration();
        config.Set(StateBackendOptions.StateBackend, stateBackend);
        return config;
    }

    [Fact]
    public void TestDefault()
    {
        IStateBackend backend = Load();
        Assert.IsType<HashMapStateBackend>(backend);
        Assert.Equal("HashMapStateBackend", backend.Name);
        Assert.False(backend.UseManagedMemory);
        Assert.True(backend.SupportsNoClaimRestoreMode);
        Assert.All(Enum.GetValues<SavepointFormatType>(), type => Assert.True(
            backend.SupportsSavepointFormat(type)));
    }

    [Theory]
    [InlineData("hashmap")]
    [InlineData("HashMap")]
    [InlineData("FlinkNet.Runtime.State.Hashmap.HashMapStateBackendFactory, FlinkNet.Runtime")]
    public void TestLoadHashMapStateBackend(string name) =>
        Assert.IsType<HashMapStateBackend>(Load(clusterConfig: ConfigWith(name)));

    /// <summary>The configuration of a job takes precedence over that of the cluster, and a state backend of
    /// the application over both.</summary>
    [Fact]
    public void TestPrecedence()
    {
        Configuration working = ConfigWith(typeof(WorkingFactory).AssemblyQualifiedName!);
        Configuration failing = ConfigWith(typeof(FailingFactory).AssemblyQualifiedName!);
        Assert.IsType<TestStateBackend>(Load(jobConfig: working, clusterConfig: failing));
        Assert.Throws<IllegalConfigurationException>(() => Load(jobConfig: failing, clusterConfig: working));

        var fromApplication = new TestStateBackend();
        Assert.Same(fromApplication, Load(fromApplication, failing, failing));
    }

    /// <summary>A state backend of the application is configured with the options of the cluster.</summary>
    [Fact]
    public void TestConfigureStateBackendOfApplication()
    {
        var jobConfig = new Configuration();
        var clusterConfig = new Configuration();
        jobConfig.SetString("test", "job");
        clusterConfig.SetString("test", "cluster");
        var backend = Assert.IsType<ConfigurableStateBackend>(
            Load(new ConfigurableStateBackend(null), jobConfig, clusterConfig));
        Assert.Equal("cluster", backend.Value);
    }

    [Fact]
    public void TestLoadingFails()
    {
        // not supported yet
        foreach (string name in new[] { "rocksdb", "forst" })
        {
            var notSupported =
                Assert.Throws<DynamicCodeLoadingException>(() => Load(clusterConfig: ConfigWith(name)));
            Assert.Contains($"'{name}' is not supported yet", notSupported.Message);
        }

        var config = new Configuration();
        config.Set(StateChangelogOptions.EnableStateChangeLog, true);
        Assert.Throws<DynamicCodeLoadingException>(() => Load(clusterConfig: config));

        // no factories
        Assert.Throws<DynamicCodeLoadingException>(() => Load(clusterConfig: ConfigWith("does.not.exist")));
        Assert.Throws<DynamicCodeLoadingException>(
            () => Load(clusterConfig: ConfigWith(typeof(Configuration).AssemblyQualifiedName!)));
    }

    [Fact]
    public void TestUseManagedMemory()
    {
        static bool Check(Configuration config, bool? fromApplication = null) =>
            StateBackendLoader.StateBackendFromApplicationOrConfigOrDefaultUseManagedMemory(
                config, fromApplication);

        Assert.False(Check(new Configuration()));
        Assert.True(Check(new Configuration(), true));
        Assert.True(Check(ConfigWith(typeof(WorkingFactory).AssemblyQualifiedName!)));
        Assert.False(Check(ConfigWith(typeof(WorkingFactory).AssemblyQualifiedName!), false));

        // memory is reserved if this is not known
        Assert.True(Check(ConfigWith(typeof(FailingFactory).AssemblyQualifiedName!)));
        Assert.True(Check(ConfigWith("rocksdb")));
    }

    private class TestStateBackend : IStateBackend
    {
        public bool UseManagedMemory => true;

        public ICheckpointableKeyedStateBackend<TKey> CreateKeyedStateBackend<TKey>(
            KeyedStateBackendParameters<TKey> parameters) => throw new NotSupportedException();

        public IOperatorStateBackend CreateOperatorStateBackend(OperatorStateBackendParameters parameters) =>
            throw new NotSupportedException();
    }

    private sealed class ConfigurableStateBackend(string? value) : TestStateBackend, IConfigurableStateBackend
    {
        public string? Value => value;

        public IStateBackend Configure(IReadableConfig config) =>
            new ConfigurableStateBackend(config.Get(ConfigOptions.Key("test").StringType().NoDefaultValue()));
    }

    private sealed class WorkingFactory : IStateBackendFactory<TestStateBackend>
    {
        public TestStateBackend CreateFromConfig(IReadableConfig config) => new();
    }

    private sealed class FailingFactory : IStateBackendFactory<IStateBackend>
    {
        public IStateBackend CreateFromConfig(IReadableConfig config) =>
            throw new IllegalConfigurationException("fail!");
    }
}
