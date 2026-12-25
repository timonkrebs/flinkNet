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

using System.Globalization;
using System.Text;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.Resources;
using FlinkNet.Configuration;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.Operators;

// inside the namespace, so that it hides the namespace FlinkNet.Api.Common.ExternalResource
using ExternalResource = FlinkNet.Api.Common.Resources.ExternalResource;

/// <summary>
/// Describe the different resource factors of the operator with UDF.
///
/// <para>Resource provides <see cref="Merge"/> method for chained operators when generating job
/// graph.</para>
///
/// <para>Resource provides <see cref="LessThanOrEqual"/> method to compare these fields in sequence:</para>
///
/// <list type="number">
///   <item><description>CPU cores</description></item>
///   <item><description>Task Heap Memory</description></item>
///   <item><description>Task Off-Heap Memory</description></item>
///   <item><description>Managed Memory</description></item>
///   <item><description>Extended resources</description></item>
/// </list>
/// </summary>
[Internal]
public sealed class ResourceSpec
{
    /// <summary>A ResourceSpec that indicates an unknown set of resources.</summary>
    public static readonly ResourceSpec Unknown = new();

    /// <summary>The default ResourceSpec used for operators and transformation functions. Currently equal to
    /// <see cref="Unknown"/>.</summary>
    public static readonly ResourceSpec Default = Unknown;

    /// <summary>A ResourceSpec that indicates zero amount of resources.</summary>
    public static readonly ResourceSpec Zero =
        new(new CpuResource(0.0), MemorySize.Zero, MemorySize.Zero, MemorySize.Zero, []);

    // null only for Unknown, like the memory sizes
    private readonly CpuResource? _cpuCores;
    private readonly MemorySize? _taskHeapMemory;
    private readonly MemorySize? _taskOffHeapMemory;
    private readonly MemorySize? _managedMemory;
    private readonly Dictionary<string, ExternalResource> _extendedResources;

    private ResourceSpec(
        CpuResource cpuCores,
        MemorySize taskHeapMemory,
        MemorySize taskOffHeapMemory,
        MemorySize managedMemory,
        IEnumerable<ExternalResource> extendedResources)
    {
        _cpuCores = cpuCores;
        _taskHeapMemory = taskHeapMemory;
        _taskOffHeapMemory = taskOffHeapMemory;
        _managedMemory = managedMemory;
        _extendedResources = extendedResources
            .Where(resource => !resource.IsZero)
            .ToDictionary(resource => resource.Name);
    }

    /// <summary>Creates a new ResourceSpec with all fields unknown.</summary>
    private ResourceSpec()
    {
        _extendedResources = [];
    }

    /// <summary>How many cpu cores are needed.</summary>
    /// <exception cref="NotSupportedException">If the resources are <see cref="Unknown"/>.</exception>
    public CpuResource CpuCores => _cpuCores ?? throw CreateUnknownException();

    /// <summary>How much task heap memory is needed.</summary>
    /// <exception cref="NotSupportedException">If the resources are <see cref="Unknown"/>.</exception>
    public MemorySize TaskHeapMemory => _taskHeapMemory ?? throw CreateUnknownException();

    /// <summary>How much task off-heap memory is needed.</summary>
    /// <exception cref="NotSupportedException">If the resources are <see cref="Unknown"/>.</exception>
    public MemorySize TaskOffHeapMemory => _taskOffHeapMemory ?? throw CreateUnknownException();

    /// <summary>How much managed memory is needed.</summary>
    /// <exception cref="NotSupportedException">If the resources are <see cref="Unknown"/>.</exception>
    public MemorySize ManagedMemory => _managedMemory ?? throw CreateUnknownException();

    /// <summary>The extended resources that are needed, by their names.</summary>
    /// <exception cref="NotSupportedException">If the resources are <see cref="Unknown"/>.</exception>
    public IReadOnlyDictionary<string, ExternalResource> ExtendedResources =>
        IsUnknown ? throw CreateUnknownException() : _extendedResources.AsReadOnly();

    private bool IsUnknown => _cpuCores is null;

    /// <summary>Returns the extended resource with the name, or null if none is needed.</summary>
    /// <exception cref="NotSupportedException">If the resources are <see cref="Unknown"/>.</exception>
    public ExternalResource? GetExtendedResource(string name) => ExtendedResources.GetValueOrDefault(name);

    /// <summary>
    /// Used by system internally to merge the other resources of chained operators when generating the job
    /// graph.
    /// </summary>
    /// <param name="other">Reference to resource to merge in.</param>
    /// <returns>The new resource with merged values.</returns>
    public ResourceSpec Merge(ResourceSpec other)
    {
        ArgumentNullException.ThrowIfNull(other);

        if (IsUnknown || other.IsUnknown)
        {
            return Unknown;
        }

        var resultExtendedResources = new Dictionary<string, ExternalResource>(_extendedResources);
        foreach ((string name, ExternalResource resource) in other._extendedResources)
        {
            resultExtendedResources[name] = _extendedResources.TryGetValue(name, out ExternalResource? own)
                ? own.Merge(resource)
                : resource;
        }

        return new ResourceSpec(
            CpuCores.Merge(other.CpuCores),
            TaskHeapMemory.Add(other.TaskHeapMemory),
            TaskOffHeapMemory.Add(other.TaskOffHeapMemory),
            ManagedMemory.Add(other.ManagedMemory),
            resultExtendedResources.Values);
    }

    /// <summary>Subtracts another resource spec from this one.</summary>
    /// <param name="other">The other resource spec to subtract.</param>
    /// <returns>The subtracted resource spec.</returns>
    /// <exception cref="ArgumentException">If the other resource spec is larger than this one.</exception>
    public ResourceSpec Subtract(ResourceSpec other)
    {
        ArgumentNullException.ThrowIfNull(other);

        if (IsUnknown || other.IsUnknown)
        {
            return Unknown;
        }
        if (!other.LessThanOrEqual(this))
        {
            throw new ArgumentException("Cannot subtract a larger ResourceSpec from this one.");
        }

        var resultExtendedResources = new Dictionary<string, ExternalResource>(_extendedResources);
        foreach ((string name, ExternalResource resource) in other._extendedResources)
        {
            resultExtendedResources[name] = _extendedResources[name].Subtract(resource);
        }

        return new ResourceSpec(
            CpuCores.Subtract(other.CpuCores),
            TaskHeapMemory.Subtract(other.TaskHeapMemory),
            TaskOffHeapMemory.Subtract(other.TaskOffHeapMemory),
            ManagedMemory.Subtract(other.ManagedMemory),
            resultExtendedResources.Values);
    }

    /// <summary>
    /// Checks the current resource less than or equal with the other resource by comparing all the fields in
    /// the resource.
    /// </summary>
    /// <param name="other">The resource to compare</param>
    /// <returns>True if current resource is less than or equal with the other resource, otherwise return
    /// false.</returns>
    /// <exception cref="ArgumentException">If only one of the resources is
    /// <see cref="Unknown"/>.</exception>
    public bool LessThanOrEqual(ResourceSpec other)
    {
        ArgumentNullException.ThrowIfNull(other);

        if (IsUnknown && other.IsUnknown)
        {
            return true;
        }
        if (IsUnknown || other.IsUnknown)
        {
            throw new ArgumentException("Cannot compare specified resources with UNKNOWN resources.");
        }

        return CpuCores.CompareTo(other.CpuCores) <= 0
            && TaskHeapMemory.CompareTo(other.TaskHeapMemory) <= 0
            && TaskOffHeapMemory.CompareTo(other.TaskOffHeapMemory) <= 0
            && ManagedMemory.CompareTo(other.ManagedMemory) <= 0
            && _extendedResources.Values.All(
                resource => other._extendedResources.TryGetValue(resource.Name, out ExternalResource? others)
                    && resource.CompareTo(others) <= 0);
    }

    public override bool Equals(object? obj) =>
        ReferenceEquals(this, obj)
            || (obj is ResourceSpec that
                && Equals(_cpuCores, that._cpuCores)
                && Equals(_taskHeapMemory, that._taskHeapMemory)
                && Equals(_taskOffHeapMemory, that._taskOffHeapMemory)
                && Equals(_managedMemory, that._managedMemory)
                && JavaPrimitives.ObjectEquals(_extendedResources, that._extendedResources));

    public override int GetHashCode() =>
        HashCode.Combine(
            _cpuCores,
            _taskHeapMemory,
            _taskOffHeapMemory,
            _managedMemory,
            JavaPrimitives.ObjectHashCode(_extendedResources));

    public override string ToString()
    {
        if (IsUnknown)
        {
            return "ResourceSpec{UNKNOWN}";
        }

        var result = new StringBuilder("ResourceSpec{")
            .Append(CultureInfo.InvariantCulture, $"cpuCores={CpuCores.Value}")
            .Append(", taskHeapMemory=").Append(TaskHeapMemory.ToHumanReadableString())
            .Append(", taskOffHeapMemory=").Append(TaskOffHeapMemory.ToHumanReadableString())
            .Append(", managedMemory=").Append(ManagedMemory.ToHumanReadableString());
        foreach (ExternalResource resource in _extendedResources.Values)
        {
            result.Append(CultureInfo.InvariantCulture, $", {resource.Name}={resource.Value}");
        }
        return result.Append('}').ToString();
    }

    private static NotSupportedException CreateUnknownException() => new("The resources are unknown.");

    // ------------------------------------------------------------------------
    //  builder
    // ------------------------------------------------------------------------

    public static Builder NewBuilder(double cpuCores, int taskHeapMemoryMB) =>
        NewBuilder(cpuCores, MemorySize.OfMebiBytes(taskHeapMemoryMB));

    public static Builder NewBuilder(double cpuCores, MemorySize taskHeapMemory) =>
        new(cpuCores, taskHeapMemory);

    /// <summary>Builder for the <see cref="ResourceSpec"/>.</summary>
    public class Builder
    {
        private CpuResource _cpuCores;
        private MemorySize _taskHeapMemory;
        private MemorySize _taskOffHeapMemory = MemorySize.Zero;
        private MemorySize _managedMemory = MemorySize.Zero;
        private Dictionary<string, ExternalResource> _extendedResources = [];

        internal Builder(double cpuCores, MemorySize taskHeapMemory)
        {
            ArgumentNullException.ThrowIfNull(taskHeapMemory);
            _cpuCores = new CpuResource(cpuCores);
            _taskHeapMemory = taskHeapMemory;
        }

        public Builder SetCpuCores(double cpuCores)
        {
            _cpuCores = new CpuResource(cpuCores);
            return this;
        }

        public Builder SetTaskHeapMemory(MemorySize taskHeapMemory)
        {
            ArgumentNullException.ThrowIfNull(taskHeapMemory);
            _taskHeapMemory = taskHeapMemory;
            return this;
        }

        public Builder SetTaskHeapMemoryMB(int taskHeapMemoryMB) =>
            SetTaskHeapMemory(MemorySize.OfMebiBytes(taskHeapMemoryMB));

        public Builder SetTaskOffHeapMemory(MemorySize taskOffHeapMemory)
        {
            ArgumentNullException.ThrowIfNull(taskOffHeapMemory);
            _taskOffHeapMemory = taskOffHeapMemory;
            return this;
        }

        public Builder SetTaskOffHeapMemoryMB(int taskOffHeapMemoryMB) =>
            SetTaskOffHeapMemory(MemorySize.OfMebiBytes(taskOffHeapMemoryMB));

        public Builder SetManagedMemory(MemorySize managedMemory)
        {
            ArgumentNullException.ThrowIfNull(managedMemory);
            _managedMemory = managedMemory;
            return this;
        }

        public Builder SetManagedMemoryMB(int managedMemoryMB) =>
            SetManagedMemory(MemorySize.OfMebiBytes(managedMemoryMB));

        /// <summary>Add the given extended resource. The old value with the same resource name will be
        /// replaced if present.</summary>
        public Builder SetExtendedResource(ExternalResource extendedResource)
        {
            _extendedResources[extendedResource.Name] = extendedResource;
            return this;
        }

        /// <summary>Add the given extended resources. This will discard all the previous added extended
        /// resources.</summary>
        public Builder SetExtendedResources(IEnumerable<ExternalResource> extendedResources)
        {
            _extendedResources = extendedResources.ToDictionary(resource => resource.Name);
            return this;
        }

        public ResourceSpec Build()
        {
            if (_cpuCores.IsZero)
            {
                throw new ArgumentException("The cpu cores should be positive.");
            }
            if (_taskHeapMemory.Bytes == 0)
            {
                throw new ArgumentException("The task heap memory should be positive.");
            }
            return new ResourceSpec(
                _cpuCores, _taskHeapMemory, _taskOffHeapMemory, _managedMemory, _extendedResources.Values);
        }
    }
}
