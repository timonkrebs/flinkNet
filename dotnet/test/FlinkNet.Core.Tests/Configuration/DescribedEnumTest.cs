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

using FlinkNet.Api.Common;
using FlinkNet.Configuration;
using FlinkNet.Configuration.Description;
using Xunit;
using static FlinkNet.Configuration.Description.TextElement;
using DescriptionDoc = FlinkNet.Configuration.Description.Description;

namespace FlinkNet.Tests.Configuration;

public class DescribedEnumTest
{
    [Fact]
    public void TestDescription()
    {
        Assert.Equal("Default scheduler", Format(JobManagerOptions.SchedulerType.Default.GetDescription()));
        Assert.Equal(
            "Cleans all fields recursively.",
            Format(ExecutionConfig.ClosureCleanerLevel.Recursive.GetDescription()));
    }

    [Fact]
    public void TestDescriptionWithLink()
    {
        Assert.Equal(
            "Adaptive scheduler. More details can be found "
                + "<a href=\"{{.Site.BaseURL}}{{.Site.LanguagePrefix}}/docs/deployment/elastic_scaling"
                + "#adaptive-scheduler\">here</a>.",
            Format(JobManagerOptions.SchedulerType.Adaptive.GetDescription()));
    }

    [Fact]
    public void TestOwnEnum()
    {
        Assert.Equal("The first one", Format(Own.First.GetDescription()));
        Assert.Equal(
            "Same as <code class=\"highlighter-rouge\">First</code>", Format(Own.Second.GetDescription()));
        Assert.Null(Own.Undescribed.GetDescription());
        Assert.Null(((Own)42).GetDescription());
        Assert.Null(RuntimeExecutionMode.Batch.GetDescription());
    }

    [Fact]
    public void TestNullIsRejected()
    {
        Assert.Throws<ArgumentNullException>(() => DescribedEnum.GetDescription(null!));
    }

    private static string Format(IInlineElement? description) =>
        new HtmlFormatter().Format(DescriptionDoc.Builder().Text("%s", description!).Build());

    private enum Own
    {
        [EnumDescription("The first one")]
        First,

        [SameAs(nameof(First))]
        Second,

        Undescribed,
    }

    private sealed class SameAsAttribute(string other) : EnumDescriptionAttribute("Same as")
    {
        public override IInlineElement Description => Wrap(base.Description, Text(" "), Code(other));
    }
}
