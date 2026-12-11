/*
Copyright 2025 The Kubeflow Authors.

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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
)

// sparkConnectServerContainerName matches the container of the server pod template that
// the spec server fields map to; it mirrors common.SparkDriverContainerName.
const sparkConnectServerContainerName = "spark-kubernetes-driver"

func addDefaultingFuncs(scheme *runtime.Scheme) error {
	return RegisterDefaults(scheme)
}

// RegisterDefaults adds defaulters functions to the given scheme.
// Public to allow building arbitrary schemes.
// All generated defaulters are covering - they call all nested defaulters.
func RegisterDefaults(scheme *runtime.Scheme) error {
	scheme.AddTypeDefaultingFunc(&SparkConnect{}, func(obj interface{}) { SetSparkConnectDefaults(obj.(*SparkConnect)) })
	return nil
}

// SetSparkConnectDefaults sets default values for certain fields of a SparkConnect.
func SetSparkConnectDefaults(conn *SparkConnect) {
	if conn == nil {
		return
	}

	setServerSpecDefaults(&conn.Spec.Server, conn.Spec.SparkConf)
	setExecutorSpecDefaults(&conn.Spec.Executor, conn.Spec.SparkConf)
}

// setServerSpecDefaults defaults the server cores and memory to the values Spark defaults
// a driver to, unless they are configured through sparkConf or the server pod template.
// The template guard keeps the defaulted spec fields from overriding the resources the
// template sets on the server container.
func setServerSpecDefaults(spec *ServerSpec, sparkConf map[string]string) {
	if _, exists := sparkConf["spark.driver.cores"]; !exists && spec.Cores == nil && !serverTemplateHasCPURequest(spec) {
		spec.Cores = ptr.To(int32(1))
	}
	if _, exists := sparkConf["spark.driver.memory"]; !exists && spec.Memory == nil && !serverTemplateHasMemoryRequest(spec) {
		spec.Memory = ptr.To("1g")
	}
}

// setExecutorSpecDefaults defaults the executor cores and memory to the values Spark
// defaults executors to. They are passed as Spark confs, which Spark merges with the
// executor pod template, and do not override anything the template sets.
func setExecutorSpecDefaults(spec *ExecutorSpec, sparkConf map[string]string) {
	if _, exists := sparkConf["spark.executor.cores"]; !exists && spec.Cores == nil {
		spec.Cores = ptr.To(int32(1))
	}
	if _, exists := sparkConf["spark.executor.memory"]; !exists && spec.Memory == nil {
		spec.Memory = ptr.To("1g")
	}
}

func serverTemplateContainer(spec *ServerSpec) *corev1.Container {
	if spec.Template == nil || len(spec.Template.Spec.Containers) == 0 {
		return nil
	}
	for i := range spec.Template.Spec.Containers {
		if spec.Template.Spec.Containers[i].Name == sparkConnectServerContainerName {
			return &spec.Template.Spec.Containers[i]
		}
	}
	return &spec.Template.Spec.Containers[0]
}

func serverTemplateHasCPURequest(spec *ServerSpec) bool {
	container := serverTemplateContainer(spec)
	if container == nil {
		return false
	}
	request, ok := container.Resources.Requests[corev1.ResourceCPU]
	return ok && !request.IsZero()
}

func serverTemplateHasMemoryRequest(spec *ServerSpec) bool {
	container := serverTemplateContainer(spec)
	if container == nil {
		return false
	}
	request, ok := container.Resources.Requests[corev1.ResourceMemory]
	return ok && !request.IsZero()
}
