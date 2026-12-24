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
using System.Runtime.CompilerServices;
using FlinkNet.Configuration;
using Xunit;

namespace FlinkNet.Tests.Configuration;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>
/// Tests for <see cref="Configuration"/> conversion between types. Extracted from
/// <see cref="ConfigurationTest"/>.
/// </summary>
public class ConfigurationConversionsTest
{
    private const long TooLong = int.MaxValue + 10L;

    private readonly Configuration _pc = new();

    public ConfigurationConversionsTest()
    {
        _pc.Set(ConfigurationUtils.GetIntConfigOption("int"), 5);
        _pc.Set(ConfigurationUtils.GetLongConfigOption("long"), 15L);
        _pc.Set(ConfigurationUtils.GetLongConfigOption("too_long"), TooLong);
        _pc.Set(ConfigurationUtils.GetFloatConfigOption("float"), 2.1456775f);
        _pc.Set(ConfigurationUtils.GetDoubleConfigOption("double"), Math.PI);
        _pc.Set(ConfigurationUtils.GetDoubleConfigOption("negative_double"), -1.0);
        _pc.Set(ConfigurationUtils.GetDoubleConfigOption("zero"), 0.0);
        _pc.Set(ConfigurationUtils.GetDoubleConfigOption("too_long_double"), double.MaxValue);
        _pc.SetString("string", "42");
        _pc.SetString("non_convertible_string", "bcdefg&&");
        _pc.Set(ConfigurationUtils.GetBooleanConfigOption("boolean"), true);
    }

    private static readonly Spec[] Specs =
    [
        // from int
        Returns(c => c.Get(ConfigurationUtils.GetIntConfigOption("int"), 0), 5),
        Returns(c => c.Get(ConfigurationUtils.GetLongConfigOption("int"), 0L), 5L),
        Returns(c => c.Get(ConfigurationUtils.GetFloatConfigOption("int"), 0f), 5f),
        Returns(c => c.Get(ConfigurationUtils.GetDoubleConfigOption("int"), 0.0), 5.0),
        Fails(
            c => c.Get(ConfigurationUtils.GetBooleanConfigOption("int"), true),
            "Could not parse value '5' for key 'int'."),
        Returns(c => c.GetString("int", "0"), "5"),
        Fails(
            c => c.GetBytes("int", []),
            "Configuration cannot evaluate value 5 as a byte[] value"),

        // from long
        Returns(c => c.Get(ConfigurationUtils.GetIntConfigOption("long"), 0), 15),
        Returns(c => c.Get(ConfigurationUtils.GetLongConfigOption("long"), 0L), 15L),
        Returns(c => c.Get(ConfigurationUtils.GetFloatConfigOption("long"), 0f), 15f),
        Returns(c => c.Get(ConfigurationUtils.GetDoubleConfigOption("long"), 0.0), 15.0),
        Fails(
            c => c.Get(ConfigurationUtils.GetBooleanConfigOption("long"), true),
            "Could not parse value '15' for key 'long'."),
        Returns(c => c.GetString("long", "0"), "15"),
        Fails(
            c => c.GetBytes("long", []),
            "Configuration cannot evaluate value 15 as a byte[] value"),

        // from too long
        Fails(
            c => c.Get(ConfigurationUtils.GetIntConfigOption("too_long"), 0),
            "Could not parse value '2147483657' for key 'too_long'."),
        Returns(c => c.Get(ConfigurationUtils.GetLongConfigOption("too_long"), 0L), TooLong),
        Returns(c => c.Get(ConfigurationUtils.GetFloatConfigOption("too_long"), 0f), (float)TooLong),
        Returns(c => c.Get(ConfigurationUtils.GetDoubleConfigOption("too_long"), 0.0), (double)TooLong),
        Fails(
            c => c.Get(ConfigurationUtils.GetBooleanConfigOption("too_long"), true),
            "Could not parse value '2147483657' for key 'too_long'."),
        Returns(c => c.GetString("too_long", "0"), "2147483657"),
        Fails(
            c => c.GetBytes("too_long", []),
            "Configuration cannot evaluate value 2147483657 as a byte[] value"),

        // from float
        Fails(
            c => c.Get(ConfigurationUtils.GetIntConfigOption("float"), 0),
            "Could not parse value '2.1456776' for key 'float'."),
        Fails(
            c => c.Get(ConfigurationUtils.GetLongConfigOption("float"), 0L),
            "Could not parse value '2.1456776' for key 'float'."),
        Returns(c => c.Get(ConfigurationUtils.GetFloatConfigOption("float"), 0f), 2.1456775f),
        Returns(c => c.Get(ConfigurationUtils.GetDoubleConfigOption("float"), 0.0), (double)2.1456775f),
        Fails(
            c => c.Get(ConfigurationUtils.GetBooleanConfigOption("float"), true),
            "Could not parse value '2.1456776' for key 'float'."),
        Returns(c => c.GetString("float", "0"), "2.1456776"),
        Fails(
            c => c.GetBytes("float", []),
            "Configuration cannot evaluate value 2.1456776 as a byte[] value"),

        // from double
        Fails(
            c => c.Get(ConfigurationUtils.GetIntConfigOption("double"), 0),
            "Could not parse value '3.141592653589793' for key 'double'."),
        Fails(
            c => c.Get(ConfigurationUtils.GetLongConfigOption("double"), 0L),
            "Could not parse value '3.141592653589793' for key 'double'."),
        Returns(c => c.Get(ConfigurationUtils.GetFloatConfigOption("double"), 0f), (float)Math.PI),
        Returns(c => c.Get(ConfigurationUtils.GetDoubleConfigOption("double"), 0.0), Math.PI),
        Fails(
            c => c.Get(ConfigurationUtils.GetBooleanConfigOption("double"), true),
            "Could not parse value '3.141592653589793' for key 'double'."),
        Returns(c => c.GetString("double", "0"), "3.141592653589793"),
        Fails(
            c => c.GetBytes("double", []),
            "Configuration cannot evaluate value 3.141592653589793 as a byte[] value"),

        // from negative double
        Fails(
            c => c.Get(ConfigurationUtils.GetIntConfigOption("negative_double"), 0),
            "Could not parse value '-1.0' for key 'negative_double'."),
        Fails(
            c => c.Get(ConfigurationUtils.GetLongConfigOption("negative_double"), 0L),
            "Could not parse value '-1.0' for key 'negative_double'."),
        Returns(c => c.Get(ConfigurationUtils.GetFloatConfigOption("negative_double"), 0f), -1f),
        Returns(c => c.Get(ConfigurationUtils.GetDoubleConfigOption("negative_double"), 0.0), -1.0),
        Fails(
            c => c.Get(ConfigurationUtils.GetBooleanConfigOption("negative_double"), true),
            "Could not parse value '-1.0' for key 'negative_double'."),
        Returns(c => c.GetString("negative_double", "0"), "-1.0"),
        Fails(
            c => c.GetBytes("negative_double", []),
            "Configuration cannot evaluate value -1.0 as a byte[] value"),

        // from zero
        Fails(
            c => c.Get(ConfigurationUtils.GetIntConfigOption("zero"), 0),
            "Could not parse value '0.0' for key 'zero'."),
        Fails(
            c => c.Get(ConfigurationUtils.GetLongConfigOption("zero"), 0L),
            "Could not parse value '0.0' for key 'zero'."),
        Returns(c => c.Get(ConfigurationUtils.GetFloatConfigOption("zero"), 0f), 0f),
        Returns(c => c.Get(ConfigurationUtils.GetDoubleConfigOption("zero"), 0.0), 0.0),
        Fails(
            c => c.Get(ConfigurationUtils.GetBooleanConfigOption("zero"), true),
            "Could not parse value '0.0' for key 'zero'."),
        Returns(c => c.GetString("zero", "0"), "0.0"),
        Fails(
            c => c.GetBytes("zero", []),
            "Configuration cannot evaluate value 0.0 as a byte[] value"),

        // from too long double
        Fails(
            c => c.Get(ConfigurationUtils.GetIntConfigOption("too_long_double"), 0),
            "Could not parse value '1.7976931348623157E308' for key 'too_long_double'."),
        Fails(
            c => c.Get(ConfigurationUtils.GetLongConfigOption("too_long_double"), 0L),
            "Could not parse value '1.7976931348623157E308' for key 'too_long_double'."),
        Fails(
            c => c.Get(ConfigurationUtils.GetFloatConfigOption("too_long_double"), 0f),
            "Could not parse value '1.7976931348623157E308' for key 'too_long_double'."),
        Returns(
            c => c.Get(ConfigurationUtils.GetDoubleConfigOption("too_long_double"), 0.0),
            double.MaxValue),
        Fails(
            c => c.Get(ConfigurationUtils.GetBooleanConfigOption("too_long_double"), true),
            "Could not parse value '1.7976931348623157E308' for key 'too_long_double'."),
        Returns(c => c.GetString("too_long_double", "0"), "1.7976931348623157E308"),
        Fails(
            c => c.GetBytes("too_long_double", []),
            "Configuration cannot evaluate value 1.7976931348623157E308 as a byte[] value"),

        // from string
        Returns(c => c.Get(ConfigurationUtils.GetIntConfigOption("string"), 0), 42),
        Returns(c => c.Get(ConfigurationUtils.GetLongConfigOption("string"), 0L), 42L),
        Returns(c => c.Get(ConfigurationUtils.GetFloatConfigOption("string"), 0f), 42f),
        Returns(c => c.Get(ConfigurationUtils.GetDoubleConfigOption("string"), 0.0), 42.0),
        Fails(
            c => c.Get(ConfigurationUtils.GetBooleanConfigOption("string"), true),
            "Could not parse value '42' for key 'string'."),
        Returns(c => c.GetString("string", "0"), "42"),
        Fails(
            c => c.GetBytes("string", []),
            "Configuration cannot evaluate value 42 as a byte[] value"),

        // from non convertible string
        Fails(
            c => c.Get(ConfigurationUtils.GetIntConfigOption("non_convertible_string"), 0),
            "Could not parse value 'bcdefg&&' for key 'non_convertible_string'."),
        Fails(
            c => c.Get(ConfigurationUtils.GetLongConfigOption("non_convertible_string"), 0L),
            "Could not parse value 'bcdefg&&' for key 'non_convertible_string'."),
        Fails(
            c => c.Get(ConfigurationUtils.GetFloatConfigOption("non_convertible_string"), 0f),
            "Could not parse value 'bcdefg&&' for key 'non_convertible_string'."),
        Fails(
            c => c.Get(ConfigurationUtils.GetDoubleConfigOption("non_convertible_string"), 0.0),
            "Could not parse value 'bcdefg&&' for key 'non_convertible_string'."),
        Fails(
            c => c.Get(ConfigurationUtils.GetBooleanConfigOption("non_convertible_string"), true),
            "Could not parse value 'bcdefg&&' for key 'non_convertible_string'."),
        Returns(c => c.GetString("non_convertible_string", "0"), "bcdefg&&"),
        Fails(
            c => c.GetBytes("non_convertible_string", []),
            "Configuration cannot evaluate value bcdefg&& as a byte[] value"),

        // from boolean
        Fails(
            c => c.Get(ConfigurationUtils.GetIntConfigOption("boolean"), 0),
            "Could not parse value 'true' for key 'boolean'."),
        Fails(
            c => c.Get(ConfigurationUtils.GetLongConfigOption("boolean"), 0L),
            "Could not parse value 'true' for key 'boolean'."),
        Fails(
            c => c.Get(ConfigurationUtils.GetFloatConfigOption("boolean"), 0f),
            "Could not parse value 'true' for key 'boolean'."),
        Fails(
            c => c.Get(ConfigurationUtils.GetDoubleConfigOption("boolean"), 0.0),
            "Could not parse value 'true' for key 'boolean'."),
        Returns(c => c.Get(ConfigurationUtils.GetBooleanConfigOption("boolean"), false), true),
        Returns(c => c.GetString("boolean", "0"), "true"),
        Fails(
            c => c.GetBytes("boolean", []),
            "Configuration cannot evaluate value true as a byte[] value"),
    ];

    public static TheoryData<int, string> SpecNumbers()
    {
        var data = new TheoryData<int, string>();
        for (int i = 0; i < Specs.Length; i++)
        {
            data.Add(i, Specs[i].Description);
        }
        return data;
    }

    [Theory]
    [MemberData(nameof(SpecNumbers))]
    public void TestConversions(int number, string description)
    {
        Spec spec = Specs[number];
        Assert.Equal(spec.Description, description);

        if (spec.ExpectedException is null)
        {
            Assert.Equal(spec.Expected, spec.Access(_pc));
        }
        else
        {
            ArgumentException e = Assert.ThrowsAny<ArgumentException>(() => spec.Access(_pc));
            Assert.Contains(spec.ExpectedException, e.Message);
        }
    }

    /// <summary>The causes of the errors also show the values as in Java (outcomes verified on a
    /// JDK).</summary>
    [Fact]
    public void TestCausesOfErrors()
    {
        AssertCause(
            ConfigurationUtils.GetFloatConfigOption("too_long_double"),
            "Configuration value 1.7976931348623157E308 overflows/underflows the float type.");
        AssertCause(
            ConfigurationUtils.GetBooleanConfigOption("negative_double"),
            "Unrecognized option for boolean: -1.0. Expected either true or false(case insensitive)");

        void AssertCause<T>(ConfigOption<T> option, string message) =>
            Assert.Equal(
                message, Assert.Throws<ArgumentException>(() => _pc.Get(option)).InnerException!.Message);
    }

    [Fact]
    public void TestConversionsAreIndependentOfCulture()
    {
        CultureInfo previous = CultureInfo.CurrentCulture;
        try
        {
            var culture = (CultureInfo)CultureInfo.InvariantCulture.Clone();
            culture.NumberFormat.NegativeSign = "\u2212";
            culture.NumberFormat.NumberDecimalSeparator = ",";
            CultureInfo.CurrentCulture = culture;

            _pc.Set(ConfigurationUtils.GetIntConfigOption("int"), -5);
            Assert.Equal(-5f, _pc.Get(ConfigurationUtils.GetFloatConfigOption("int")));
            Assert.Equal(-5.0, _pc.Get(ConfigurationUtils.GetDoubleConfigOption("int")));
            Assert.Equal("-5", _pc.GetString("int", null));
            Assert.Equal("-1.0", _pc.GetString("negative_double", null));
        }
        finally
        {
            CultureInfo.CurrentCulture = previous;
        }
    }

    private static Spec Returns<T>(
        Func<Configuration, T> access,
        T expected,
        [CallerArgumentExpression(nameof(access))] string name = "") =>
        new(c => access(c), expected, null, name);

    private static Spec Fails<T>(
        Func<Configuration, T> access,
        string message,
        [CallerArgumentExpression(nameof(access))] string name = "") =>
        new(c => access(c), null, message, name);

    private sealed record Spec(
        Func<Configuration, object?> Access, object? Expected, string? ExpectedException, string Description);
}
