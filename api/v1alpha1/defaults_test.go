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
	"testing"

	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func newSparkConnect() *SparkConnect {
	return &SparkConnect{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-spark-connect",
			Namespace: "test-namespace",
		},
		Spec: SparkConnectSpec{
			Server:   ServerSpec{},
			Executor: ExecutorSpec{},
		},
	}
}

func TestSetSparkConnectDefaultsNilSparkConnectShouldNotModifySparkConnect(t *testing.T) {
	var conn *SparkConnect

	SetSparkConnectDefaults(conn)

	assert.Nil(t, conn)
}

func TestSetSparkConnectDefaultsServerCoresAndMemory(t *testing.T) {
	conn := newSparkConnect()

	SetSparkConnectDefaults(conn)

	assert.Equal(t, ptr.To(int32(1)), conn.Spec.Server.Cores)
	assert.Equal(t, ptr.To("1g"), conn.Spec.Server.Memory)
}

func TestSetSparkConnectDefaultsExecutorCoresAndMemory(t *testing.T) {
	conn := newSparkConnect()

	SetSparkConnectDefaults(conn)

	assert.Equal(t, ptr.To(int32(1)), conn.Spec.Executor.Cores)
	assert.Equal(t, ptr.To("1g"), conn.Spec.Executor.Memory)
}

func TestSetSparkConnectDefaultsShouldNotChangeSetValues(t *testing.T) {
	conn := newSparkConnect()
	conn.Spec.Server.Cores = ptr.To(int32(4))
	conn.Spec.Server.Memory = ptr.To("4g")
	conn.Spec.Executor.Cores = ptr.To(int32(2))
	conn.Spec.Executor.Memory = ptr.To("2g")

	SetSparkConnectDefaults(conn)

	assert.Equal(t, ptr.To(int32(4)), conn.Spec.Server.Cores)
	assert.Equal(t, ptr.To("4g"), conn.Spec.Server.Memory)
	assert.Equal(t, ptr.To(int32(2)), conn.Spec.Executor.Cores)
	assert.Equal(t, ptr.To("2g"), conn.Spec.Executor.Memory)
}

func TestSetSparkConnectDefaultsShouldNotDefaultConfiguredSparkConf(t *testing.T) {
	conn := newSparkConnect()
	conn.Spec.SparkConf = map[string]string{
		"spark.driver.cores":    "2",
		"spark.driver.memory":   "2g",
		"spark.executor.cores":  "2",
		"spark.executor.memory": "2g",
	}

	SetSparkConnectDefaults(conn)

	assert.Nil(t, conn.Spec.Server.Cores)
	assert.Nil(t, conn.Spec.Server.Memory)
	assert.Nil(t, conn.Spec.Executor.Cores)
	assert.Nil(t, conn.Spec.Executor.Memory)
}

func TestSetSparkConnectDefaultsShouldNotDefaultServerResourcesFromTemplate(t *testing.T) {
	conn := newSparkConnect()
	conn.Spec.Server.Template = &corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name: sparkConnectServerContainerName,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("2"),
							corev1.ResourceMemory: resource.MustParse("2Gi"),
						},
					},
				},
			},
		},
	}

	SetSparkConnectDefaults(conn)

	assert.Nil(t, conn.Spec.Server.Cores)
	assert.Nil(t, conn.Spec.Server.Memory)
}

func TestSetSparkConnectDefaultsShouldNotDefaultServerResourcesFromFirstTemplateContainer(t *testing.T) {
	conn := newSparkConnect()
	conn.Spec.Server.Template = &corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1"),
							corev1.ResourceMemory: resource.MustParse("1Gi"),
						},
					},
				},
			},
		},
	}

	SetSparkConnectDefaults(conn)

	assert.Nil(t, conn.Spec.Server.Cores)
	assert.Nil(t, conn.Spec.Server.Memory)
}

func TestSetSparkConnectDefaultsShouldNotDefaultServerResourcesFromUnnamedFirstContainer(t *testing.T) {
	// Without a named driver container the first template container is the server
	// container, so its requests suppress the defaults.
	conn := newSparkConnect()
	conn.Spec.Server.Template = &corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name: "metrics",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("1"),
							corev1.ResourceMemory: resource.MustParse("1Gi"),
						},
					},
				},
			},
		},
	}

	SetSparkConnectDefaults(conn)

	assert.Nil(t, conn.Spec.Server.Cores)
	assert.Nil(t, conn.Spec.Server.Memory)
}

func TestSetSparkConnectDefaultsShouldDefaultWhenNamedTemplateContainerHasNoRequests(t *testing.T) {
	// The requests of any other container do not suppress the defaults; only the
	// requests of the server container do.
	conn := newSparkConnect()
	conn.Spec.Server.Template = &corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "metrics", Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")},
				}},
				{Name: sparkConnectServerContainerName},
			},
		},
	}

	SetSparkConnectDefaults(conn)

	assert.Equal(t, ptr.To(int32(1)), conn.Spec.Server.Cores)
	assert.Equal(t, ptr.To("1g"), conn.Spec.Server.Memory)
}
