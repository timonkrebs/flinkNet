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
using FlinkNet.Api.Common.Resources;
using FlinkNet.Configuration;
using FlinkNet.Util;

namespace FlinkNet.Api.Common.Operators;

/// <summary>Describe the name and the different resource components of a slot sharing group.</summary>
[PublicEvolving]
public class SlotSharingGroup
{
    // null only if the resources are unknown, like the memory sizes
    private readonly CpuResource? _cpuCores;

    private SlotSharingGroup(
        string name,
        CpuResource? cpuCores,
        MemorySize? taskHeapMemory,
        MemorySize? taskOffHeapMemory,
        MemorySize? managedMemory,
        IReadOnlyDictionary<string, double> externalResources)
    {
        ArgumentNullException.ThrowIfNull(name);

        if (cpuCores != null && taskHeapMemory != null)
        {
            taskOffHeapMemory ??= MemorySize.Zero;
            managedMemory ??= MemorySize.Zero;
        }
        else if (cpuCores != null
            || taskHeapMemory != null
            || taskOffHeapMemory != null
            || managedMemory != null
            || externalResources.Count != 0)
        {
            throw new ArgumentException(
                "The cpu cores and task heap memory are required when specifying the resource of a slot"
                    + " sharing group. You need to explicitly configure them with positive value.");
        }

        Name = name;
        _cpuCores = cpuCores;
        TaskHeapMemory = taskHeapMemory;
        TaskOffHeapMemory = taskOffHeapMemory;
        ManagedMemory = managedMemory;
        ExternalResources = new Dictionary<string, double>(externalResources).AsReadOnly();
    }

    public string Name { get; }

    /// <summary>How much managed memory is needed, or null if it is unknown.</summary>
    public MemorySize? ManagedMemory { get; }

    /// <summary>How much task heap memory is needed, or null if it is unknown.</summary>
    public MemorySize? TaskHeapMemory { get; }

    /// <summary>How much task off-heap memory is needed, or null if it is unknown.</summary>
    public MemorySize? TaskOffHeapMemory { get; }

    /// <summary>How many cpu cores are needed, or null if it is unknown.</summary>
    public double? CpuCores => (double?)_cpuCores?.Value;

    /// <summary>The user specified resources that are needed, by their names.</summary>
    public IReadOnlyDictionary<string, double> ExternalResources { get; }

    public static Builder NewBuilder(string name) => new(name);

    public override bool Equals(object? obj) =>
        ReferenceEquals(this, obj)
            || (obj is SlotSharingGroup that
                && Equals(_cpuCores, that._cpuCores)
                && Equals(TaskHeapMemory, that.TaskHeapMemory)
                && Equals(TaskOffHeapMemory, that.TaskOffHeapMemory)
                && Equals(ManagedMemory, that.ManagedMemory)
                && JavaPrimitives.ObjectEquals(ExternalResources, that.ExternalResources));

    public override int GetHashCode() =>
        HashCode.Combine(
            _cpuCores,
            TaskHeapMemory,
            TaskOffHeapMemory,
            ManagedMemory,
            JavaPrimitives.ObjectHashCode(ExternalResources));

    /// <summary>Convert a <see cref="Common.SlotSharingGroup"/> to
    /// <see cref="SlotSharingGroup"/>.</summary>
    public static SlotSharingGroup From(Common.SlotSharingGroup group) =>
        new(
            group.Name,
            group.CpuCores is double cpuCores ? new CpuResource(cpuCores) : null,
            group.TaskHeapMemory,
            group.TaskOffHeapMemory,
            group.ManagedMemory,
            group.ExternalResources);

    /// <summary>Builder for the <see cref="SlotSharingGroup"/>.</summary>
    public class Builder
    {
        private readonly string _name;
        private readonly Dictionary<string, double> _externalResources = [];
        private CpuResource? _cpuCores;
        private MemorySize? _taskHeapMemory;
        private MemorySize? _taskOffHeapMemory;
        private MemorySize? _managedMemory;

        internal Builder(string name)
        {
            _name = name;
        }

        /// <summary>Set the CPU cores for this SlotSharingGroup.</summary>
        public Builder SetCpuCores(double cpuCores)
        {
            if (!(cpuCores > 0))
            {
                throw new ArgumentException("The cpu cores should be positive.");
            }
            _cpuCores = new CpuResource(cpuCores);
            return this;
        }

        /// <summary>Set the task heap memory for this SlotSharingGroup.</summary>
        public Builder SetTaskHeapMemory(MemorySize taskHeapMemory)
        {
            if (taskHeapMemory.CompareTo(MemorySize.Zero) <= 0)
            {
                throw new ArgumentException("The task heap memory should be positive.");
            }
            _taskHeapMemory = taskHeapMemory;
            return this;
        }

        /// <summary>Set the task heap memory for this SlotSharingGroup in MB.</summary>
        public Builder SetTaskHeapMemoryMB(int taskHeapMemoryMB)
        {
            if (taskHeapMemoryMB <= 0)
            {
                throw new ArgumentException("The task heap memory should be positive.");
            }
            _taskHeapMemory = MemorySize.OfMebiBytes(taskHeapMemoryMB);
            return this;
        }

        /// <summary>Set the task off-heap memory for this SlotSharingGroup.</summary>
        public Builder SetTaskOffHeapMemory(MemorySize taskOffHeapMemory)
        {
            _taskOffHeapMemory = taskOffHeapMemory;
            return this;
        }

        /// <summary>Set the task off-heap memory for this SlotSharingGroup in MB.</summary>
        public Builder SetTaskOffHeapMemoryMB(int taskOffHeapMemoryMB) =>
            SetTaskOffHeapMemory(MemorySize.OfMebiBytes(taskOffHeapMemoryMB));

        /// <summary>Set the task managed memory for this SlotSharingGroup.</summary>
        public Builder SetManagedMemory(MemorySize managedMemory)
        {
            _managedMemory = managedMemory;
            return this;
        }

        /// <summary>Set the task managed memory for this SlotSharingGroup in MB.</summary>
        public Builder SetManagedMemoryMB(int managedMemoryMB) =>
            SetManagedMemory(MemorySize.OfMebiBytes(managedMemoryMB));

        /// <summary>
        /// Add the given external resource. The old value with the same resource name will be replaced if
        /// present.
        /// </summary>
        public Builder SetExternalResource(string name, double value)
        {
            _externalResources[name] = value;
            return this;
        }

        /// <summary>Build the SlotSharingGroup.</summary>
        /// <exception cref="ArgumentException">If other resources are set without the cpu cores and the task
        /// heap memory.</exception>
        public SlotSharingGroup Build() =>
            new(_name, _cpuCores, _taskHeapMemory, _taskOffHeapMemory, _managedMemory, _externalResources);
    }
}
