/*
Copyright 2024 The Kubernetes Authors.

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

package qos

import (
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestGetPodQOS(t *testing.T) {
	tests := []struct {
		name string
		pod  *corev1.Pod
		want corev1.PodQOSClass
	}{
		// Tests with cached QoS in pod status
		{
			name: "besteffort pod with status",
			pod: &corev1.Pod{
				Status: corev1.PodStatus{
					QOSClass: corev1.PodQOSBestEffort,
				},
			},
			want: corev1.PodQOSBestEffort,
		},
		// Tests without status - BestEffort class
		{
			name: "besteffort pod without status",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:      "container1",
							Resources: corev1.ResourceRequirements{},
						},
					},
				},
			},
			want: corev1.PodQOSBestEffort,
		},
		{
			name: "besteffort pod with two containers",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:      "container1",
							Resources: corev1.ResourceRequirements{},
						},
						{
							Name:      "container2",
							Resources: corev1.ResourceRequirements{},
						},
					},
				},
			},
			want: corev1.PodQOSBestEffort,
		},
		{
			name: "besteffort pod with init container",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					InitContainers: []corev1.Container{
						{
							Name:      "init-container",
							Resources: corev1.ResourceRequirements{},
						},
					},
					Containers: []corev1.Container{
						{
							Name:      "container1",
							Resources: corev1.ResourceRequirements{},
						},
					},
				},
			},
			want: corev1.PodQOSBestEffort,
		},
		{
			name: "besteffort pod with only non-QoS resources",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name: "container1",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceEphemeralStorage: resource.MustParse("10Gi"),
								},
								Limits: corev1.ResourceList{
									corev1.ResourceEphemeralStorage: resource.MustParse("20Gi"),
								},
							},
						},
					},
				},
			},
			want: corev1.PodQOSBestEffort,
		},
		{
			name: "besteffort pod with zero CPU and Memory",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name: "container1",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("0"),
									corev1.ResourceMemory: resource.MustParse("0"),
								},
								Limits: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("0"),
									corev1.ResourceMemory: resource.MustParse("0"),
								},
							},
						},
					},
				},
			},
			want: corev1.PodQOSBestEffort,
		},
		// Tests with pod-level resources
		{
			name: "besteffort pod with pod-level resources empty",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Resources: &corev1.ResourceRequirements{},
					Containers: []corev1.Container{
						{
							Name: "container1",
						},
					},
				},
			},
			want: corev1.PodQOSBestEffort,
		},
		{
			name: "besteffort pod with pod-level non-QoS resources only",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Resources: &corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceEphemeralStorage: resource.MustParse("10Gi"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceEphemeralStorage: resource.MustParse("20Gi"),
						},
					},
					Containers: []corev1.Container{
						{
							Name: "container1",
						},
					},
				},
			},
			want: corev1.PodQOSBestEffort,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := GetPodQOS(tt.pod); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("unexpected PodQOSClass actual %s, expected %s", got, tt.want)
			}
		})
	}
}
