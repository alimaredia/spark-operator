/*
Copyright The Kubeflow Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package util_test

import (
	"github.com/kubeflow/spark-operator/v2/pkg/util"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("ParseSparkMemoryString", func() {
	DescribeTable("parses Spark memory strings into quantities",
		func(memory string, expected string) {
			quantity, err := util.ParseSparkMemoryString(memory)
			Expect(err).NotTo(HaveOccurred())
			Expect(quantity.String()).To(Equal(expected))
		},
		Entry("megabytes", "512m", "512Mi"),
		Entry("gigabytes", "1g", "1Gi"),
		Entry("terabytes", "1t", "1Ti"),
		Entry("petabytes", "1p", "1Pi"),
		Entry("exabytes", "1e", "1Ei"),
		Entry("kilobytes", "1024k", "1Mi"),
		Entry("bytes", "1073741824", "1Gi"),
		Entry("zero", "0", "0"),
		Entry("uppercase suffix", "8G", "8Gi"),
		Entry("b suffix", "1024b", "1Ki"),
		Entry("kb suffix", "2kb", "2Ki"),
		Entry("gib suffix", "1gib", "1Gi"),
		Entry("surrounding whitespace", " 2g ", "2Gi"),
	)

	DescribeTable("rejects invalid memory strings",
		func(memory string) {
			_, err := util.ParseSparkMemoryString(memory)
			Expect(err).To(HaveOccurred())
		},
		Entry("empty", ""),
		Entry("negative", "-1g"),
		Entry("decimal", "1.5g"),
		Entry("unknown suffix", "1x"),
		Entry("bare suffix", "g"),
		Entry("bare binary suffix", "ib"),
		Entry("not a number", "many"),
		Entry("overflow", "9999999999999e"),
	)
})
