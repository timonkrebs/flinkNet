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
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>A <see cref="TypeSerializerUpgradeTestBase"/> for the
/// <see cref="PojoSerializer{T}"/>.</summary>
public class PojoSerializerUpgradeTest : TypeSerializerUpgradeTestBase
{
    // --------------------------------------------------------------------------------------------
    //  Changes of the class
    // --------------------------------------------------------------------------------------------

    [Fact]
    public void TestIdenticalSchema() =>
        AssertUpgrade(
            CreateSerializer<StaticSchemaPojo>(),
            new StaticSchemaPojo { Name = "Gordon", Age = 27, FavoriteColor = "blue" },
            CreateSerializer<StaticSchemaPojo>(),
            Compatibility.AsIs,
            expectedData: new StaticSchemaPojo { Name = "Gordon", Age = 27, FavoriteColor = "blue" },
            newData: new StaticSchemaPojo { Name = "a", Age = 1, FavoriteColor = "red", Married = true });

    [Fact]
    public void TestModifiedSchema() =>
        AssertUpgrade(
            CreateSerializer<Version1.ModifiedPojo>(),
            new Version1.ModifiedPojo { Id = 911108, Name = "Gordon", Age = 27, Height = 172.8 },
            CreateSerializer<Version2.ModifiedPojo>(),
            Compatibility.AfterMigration,
            expectedData: new Version2.ModifiedPojo { Name = "Gordon", Age = 27 },
            newData: new Version2.ModifiedPojo { Name = "a", Age = 1, FavoriteColor = "b", Married = true });

    [Fact]
    public void TestDifferentFieldTypes() =>
        AssertUpgrade(
            CreateSerializer<Version1.PojoWithDifferentFieldType>(),
            new Version1.PojoWithDifferentFieldType { FieldValue = 911108 },
            CreateSerializer<Version2.PojoWithDifferentFieldType>(),
            Compatibility.Incompatible,
            null!,
            null!);

    /// <summary>The change of a POJO in a field requires a migration, too.</summary>
    [Fact]
    public void TestModifiedSchemaOfField() =>
        AssertUpgrade(
            CreateSerializer<Version1.PojoWithModifiedField>(),
            new Version1.PojoWithModifiedField
            {
                Id = 1,
                Field = new Version1.ModifiedPojo { Id = 911108, Name = "Gordon", Age = 27, Height = 172.8 },
            },
            CreateSerializer<Version2.PojoWithModifiedField>(),
            Compatibility.AfterMigration,
            expectedData: new Version2.PojoWithModifiedField
            {
                Id = 1,
                Field = new Version2.ModifiedPojo { Name = "Gordon", Age = 27 },
            },
            newData: new Version2.PojoWithModifiedField
            {
                Id = 2,
                Field = new Version2.ModifiedPojo { Name = "a", FavoriteColor = "b", Married = true },
            });

    /// <summary>In the serialized data, it does not matter whether the value is that of a field or of a
    /// property, whether it can be null, and which class of the hierarchy declares it. PORT NOTE: Java
    /// loses the value if the field moves to a subclass.</summary>
    [Fact]
    public void TestSameSchemaInOtherFields() =>
        AssertUpgrade(
            CreateSerializer<Version1.MovedFields>(),
            new Version1.MovedFields
            {
                Age = 27,
                Name = "Gordon",
                Property = 1.5,
                ToBaseClass = 2,
                ToSubclass = 3,
            },
            CreateSerializer<Version2.MovedFields>(),
            Compatibility.AsIs,
            expectedData: new Version2.MovedFields
            {
                Age = 27,
                Name = "Gordon",
                Property = 1.5,
                ToBaseClass = 2,
                ToSubclass = 3,
            },
            newData: new Version2.MovedFields
            {
                Age = null,
                Name = "a",
                Property = 2.5,
                ToBaseClass = 4,
                ToSubclass = 5,
            });

    /// <summary>The value of a field is dropped if it is not serialized any more. PORT NOTE: Java
    /// fails.</summary>
    [Fact]
    public void TestIgnoredField() =>
        AssertUpgrade(
            CreateSerializer<Version1.PojoWithIgnoredField>(),
            new Version1.PojoWithIgnoredField { Id = 1, Cache = "a" },
            CreateSerializer<Version2.PojoWithIgnoredField>(),
            Compatibility.AfterMigration,
            expectedData: new Version2.PojoWithIgnoredField { Id = 1 },
            newData: new Version2.PojoWithIgnoredField { Id = 2 });

    // --------------------------------------------------------------------------------------------
    //  Changes of registered subclasses
    // --------------------------------------------------------------------------------------------

    [Fact]
    public void TestModifiedSchemaInRegisteredSubclass() =>
        AssertUpgrade<Version1.BasePojo, Version2.BasePojo>(
            CreateSerializer<Version1.BasePojo>(typeof(Version1.SubclassPojo)),
            CreateOldSubclassPojo(),
            CreateSerializer<Version2.BasePojo>(typeof(Version2.SubclassPojo)),
            Compatibility.AfterMigration,
            expectedData: CreateMigratedSubclassPojo(),
            newData: CreateNewSubclassPojo());

    [Fact]
    public void TestDifferentFieldTypesInRegisteredSubclass() =>
        AssertUpgrade<StaticSchemaPojo, StaticSchemaPojo>(
            CreateSerializer<StaticSchemaPojo>(typeof(Version1.SubclassWithDifferentFieldType)),
            new Version1.SubclassWithDifferentFieldType { Name = "gt", Age = 7, FieldValue = 911108 },
            CreateSerializer<StaticSchemaPojo>(typeof(Version2.SubclassWithDifferentFieldType)),
            Compatibility.Incompatible,
            null!,
            null!);

    [Fact]
    public void TestDifferentSubclassRegistrationOrder() =>
        AssertUpgrade<StaticSchemaPojo, StaticSchemaPojo>(
            CreateSerializer<StaticSchemaPojo>(typeof(SubclassA), typeof(SubclassB)),
            new SubclassB { Name = "gt", Age = 7, SubclassField = true },
            // different registration order than before
            CreateSerializer<StaticSchemaPojo>(typeof(SubclassB), typeof(SubclassA)),
            Compatibility.WithReconfiguredSerializer,
            expectedData: new SubclassB { Name = "gt", Age = 7, SubclassField = true },
            newData: new SubclassA { Name = "a", SubclassField = 1 });

    [Fact]
    public void TestMissingRegisteredSubclass() =>
        AssertUpgrade<StaticSchemaPojo, StaticSchemaPojo>(
            CreateSerializer<StaticSchemaPojo>(typeof(SubclassA), typeof(SubclassB)),
            new SubclassB { Name = "gt", Age = 7, SubclassField = true },
            // missing registration for subclass A compared to before
            CreateSerializer<StaticSchemaPojo>(typeof(SubclassB)),
            Compatibility.WithReconfiguredSerializer,
            expectedData: new SubclassB { Name = "gt", Age = 7, SubclassField = true },
            newData: new SubclassA { Name = "a", SubclassField = 1 });

    [Fact]
    public void TestNewAndMissingRegisteredSubclasses() =>
        AssertUpgrade<StaticSchemaPojo, StaticSchemaPojo>(
            CreateSerializer<StaticSchemaPojo>(typeof(SubclassA), typeof(SubclassB)),
            new SubclassB { Name = "gt", Age = 7, SubclassField = true },
            CreateSerializer<StaticSchemaPojo>(typeof(SubclassB), typeof(SubclassC)),
            Compatibility.WithReconfiguredSerializer,
            expectedData: new SubclassB { Name = "gt", Age = 7, SubclassField = true },
            newData: new SubclassC { Name = "a", SubclassField = 1.5 });

    /// <summary>New registrations after the existing ones change nothing for the existing
    /// data.</summary>
    [Fact]
    public void TestAdditionalRegisteredSubclass() =>
        AssertUpgrade<StaticSchemaPojo, StaticSchemaPojo>(
            CreateSerializer<StaticSchemaPojo>(typeof(SubclassA)),
            new SubclassA { Name = "gt", Age = 7, SubclassField = 911108 },
            CreateSerializer<StaticSchemaPojo>(typeof(SubclassA), typeof(SubclassB)),
            Compatibility.AsIs,
            expectedData: new SubclassA { Name = "gt", Age = 7, SubclassField = 911108 },
            newData: new SubclassB { Name = "a", SubclassField = true });

    // --------------------------------------------------------------------------------------------
    //  Changes of other subclasses
    // --------------------------------------------------------------------------------------------

    [Fact]
    public void TestNonRegisteredSubclass() =>
        AssertUpgrade<StaticSchemaPojo, StaticSchemaPojo>(
            CreateSerializer<StaticSchemaPojo>(),
            new SubclassA { Name = "gt", Age = 7, SubclassField = 911108 },
            CreateSerializer<StaticSchemaPojo>(),
            Compatibility.WithReconfiguredSerializer,
            expectedData: new SubclassA { Name = "gt", Age = 7, SubclassField = 911108 },
            newData: new SubclassB { Name = "a", SubclassField = true });

    [Fact]
    public void TestNewRegisteredSubclass() =>
        AssertUpgrade<StaticSchemaPojo, StaticSchemaPojo>(
            CreateSerializer<StaticSchemaPojo>(),
            new SubclassA { Name = "gt", Age = 7, SubclassField = 911108 },
            // new registration for subclass A compared to before
            CreateSerializer<StaticSchemaPojo>(typeof(SubclassA)),
            Compatibility.WithReconfiguredSerializer,
            expectedData: new SubclassA { Name = "gt", Age = 7, SubclassField = 911108 },
            newData: new SubclassA { Name = "a", SubclassField = 1 });

    /// <summary>PORT NOTE: Java keeps the old serializer of the subclass, so the values of its new fields
    /// get lost.</summary>
    [Fact]
    public void TestModifiedSchemaInNonRegisteredSubclass() =>
        AssertUpgrade<Version1.BasePojo, Version2.BasePojo>(
            CreateSerializer<Version1.BasePojo>(),
            CreateOldSubclassPojo(),
            CreateSerializer<Version2.BasePojo>(),
            Compatibility.AfterMigration,
            expectedData: CreateMigratedSubclassPojo(),
            newData: CreateNewSubclassPojo());

    /// <inheritdoc cref="TestModifiedSchemaInNonRegisteredSubclass"/>
    [Fact]
    public void TestModifiedSchemaInMissingRegisteredSubclass() =>
        AssertUpgrade<Version1.BasePojo, Version2.BasePojo>(
            CreateSerializer<Version1.BasePojo>(typeof(Version1.SubclassPojo)),
            CreateOldSubclassPojo(),
            CreateSerializer<Version2.BasePojo>(),
            Compatibility.AfterMigration,
            expectedData: CreateMigratedSubclassPojo(),
            newData: CreateNewSubclassPojo());

    /// <summary>The old serializer still reads the old objects, and the new one writes the new
    /// ones.</summary>
    [Fact]
    public void TestModifiedSchemaInNewRegisteredSubclass() =>
        AssertUpgrade<Version1.BasePojo, Version2.BasePojo>(
            CreateSerializer<Version1.BasePojo>(),
            CreateOldSubclassPojo(),
            CreateSerializer<Version2.BasePojo>(typeof(Version2.SubclassPojo)),
            Compatibility.WithReconfiguredSerializer,
            expectedData: CreateMigratedSubclassPojo(),
            newData: CreateNewSubclassPojo());

    [Fact]
    public void TestDifferentFieldTypesInNonRegisteredSubclass()
    {
        foreach (Type[] registeredSubclasses in new Type[][]
        {
            [], [typeof(Version2.SubclassWithDifferentFieldType)],
        })
        {
            AssertUpgrade<StaticSchemaPojo, StaticSchemaPojo>(
                CreateSerializer<StaticSchemaPojo>(),
                new Version1.SubclassWithDifferentFieldType { Name = "gt", Age = 7, FieldValue = 911108 },
                CreateSerializer<StaticSchemaPojo>(registeredSubclasses),
                Compatibility.Incompatible,
                null!,
                null!);
        }
    }

    /// <summary>The exception tells why the class cannot be used any more. PORT NOTE: Java uses Kryo for the
    /// class then, which is incompatible.</summary>
    [Fact]
    public void TestSubclassThatIsNoPojoAnyMore()
    {
        var exception = Assert.Throws<InvalidTypesException>(
            () => AssertUpgrade<StaticSchemaPojo, StaticSchemaPojo>(
                CreateSerializer<StaticSchemaPojo>(),
                new Version1.FormerPojo { Name = "gt", Id = 1 },
                CreateSerializer<StaticSchemaPojo>(),
                Compatibility.Incompatible,
                null!,
                null!));
        Assert.Equal(
            $"Cannot create type information for type '{typeof(Version2.FormerPojo)}': It cannot be used as a"
                + " POJO, because it has no public parameterless constructor.",
            exception.Message);
    }

    // --------------------------------------------------------------------------------------------

    private static PojoSerializer<T> CreateSerializer<T>(params Type[] registeredSubclasses)
        where T : class
    {
        var config = new SerializerConfigImpl();
        Array.ForEach(registeredSubclasses, config.RegisterPojoType);
        return Assert.IsType<PojoSerializer<T>>(TypeInformation.Of<T>().CreateSerializer(config));
    }

    private static Version1.SubclassPojo CreateOldSubclassPojo() =>
        new() { BaseFieldA = 911108, BaseFieldB = "Gordon", SubclassFieldC = true, SubclassFieldD = 66.7 };

    private static Version2.SubclassPojo CreateMigratedSubclassPojo() =>
        new() { BaseFieldA = 911108, BaseFieldB = "Gordon", SubclassFieldC = true };

    private static Version2.SubclassPojo CreateNewSubclassPojo() =>
        new()
        {
            BaseFieldA = 1,
            BaseFieldB = "a",
            SubclassFieldC = true,
            SubclassFieldE = 2,
            SubclassFieldF = 3.5,
        };

    // --------------------------------------------------------------------------------------------
    //  Test types
    // --------------------------------------------------------------------------------------------

    /// <summary>Compares the values of all fields.</summary>
    public abstract class ComparablePojo
    {
        public override bool Equals(object? obj) =>
            obj?.GetType() == GetType() && GetValues().SequenceEqual(((ComparablePojo)obj).GetValues());

        public override int GetHashCode() => 0;

        public override string ToString() => $"{GetType()}({string.Join(", ", GetValues())})";

        private IEnumerable<object?> GetValues() =>
            GetType().GetFields().OrderBy(field => field.Name).Select(field => field.GetValue(this))
                .Concat(GetType().GetProperties().OrderBy(property => property.Name)
                    .Select(property => property.GetValue(this)));
    }

    public class StaticSchemaPojo : ComparablePojo
    {
        public string? Name;
        public int Age;
        public string? FavoriteColor;
        public bool Married;
    }

    public class SubclassA : StaticSchemaPojo
    {
        public int SubclassField;
    }

    public class SubclassB : StaticSchemaPojo
    {
        public bool SubclassField;
    }

    public class SubclassC : StaticSchemaPojo
    {
        public double SubclassField;
    }

    /// <summary>The classes before the upgrade.</summary>
    public static class Version1
    {
        public class ModifiedPojo
        {
            public int Id;
            public string? Name;
            public int Age;
            public double Height;
        }

        public class PojoWithDifferentFieldType
        {
            public int FieldValue;
        }

        public class PojoWithModifiedField
        {
            public int Id;
            public ModifiedPojo? Field;
        }

        public class BaseOfMovedFields
        {
            public int ToSubclass;
        }

        public class MovedFields : BaseOfMovedFields
        {
            public int Age;
            public string? Name;
            public short ToBaseClass;

            public double Property { get; set; }
        }

        public class PojoWithIgnoredField
        {
            public int Id;
            public string? Cache;
        }

        public class BasePojo
        {
            public int BaseFieldA;
            public string? BaseFieldB;
        }

        public class SubclassPojo : BasePojo
        {
            public bool SubclassFieldC;
            public double SubclassFieldD;
        }

        public class SubclassWithDifferentFieldType : StaticSchemaPojo
        {
            public int FieldValue;
        }

        public class FormerPojo : StaticSchemaPojo
        {
            public int Id;
        }
    }

    /// <summary>The classes after the upgrade.</summary>
    public static class Version2
    {
        public class ModifiedPojo : ComparablePojo
        {
            public string? Name;
            public int Age;
            public string? FavoriteColor;
            public bool Married;
        }

        public class PojoWithDifferentFieldType
        {
            public string? FieldValue;
        }

        public class PojoWithModifiedField : ComparablePojo
        {
            public int Id;
            public ModifiedPojo? Field;
        }

        public class BaseOfMovedFields : ComparablePojo
        {
            public short ToBaseClass;
        }

        public class MovedFields : BaseOfMovedFields
        {
            private int? _age;

            public double Property;
            public int ToSubclass;

            public int? Age
            {
                get => _age;
                set => _age = value;
            }

            public string? Name { get; init; }
        }

        public class PojoWithIgnoredField : ComparablePojo
        {
            public int Id;

            [NonSerialized]
            public string? Cache;
        }

        public class BasePojo : ComparablePojo
        {
            public int BaseFieldA;
            public string? BaseFieldB;
        }

        public class SubclassPojo : BasePojo
        {
            public bool SubclassFieldC;
            public long SubclassFieldE;
            public double SubclassFieldF;
        }

        public class SubclassWithDifferentFieldType : StaticSchemaPojo
        {
            public string? FieldValue;
        }

        public class FormerPojo(int id) : StaticSchemaPojo
        {
            public int Id = id;
        }
    }
}
