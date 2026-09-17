package conformance

import (
	"context"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	discoveryfake "k8s.io/client-go/discovery/fake"
	fakeclientset "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// Unit tests for gang-scheduling mechanism resolution and native-job
// construction. These run against a fake clientset and need no cluster,
// unlike TestGangScheduling.

func TestBuildNativeGangSchedulingJob(t *testing.T) {
	job := buildNativeGangSchedulingJob("ns", "job1", 3, "100m", "128Mi", "job1-pg")

	if job.Namespace != "ns" || job.Name != "job1" {
		t.Fatalf("job identity = %s/%s, want ns/job1", job.Namespace, job.Name)
	}
	if job.Spec.Parallelism == nil || *job.Spec.Parallelism != 3 || job.Spec.Completions == nil || *job.Spec.Completions != 3 {
		t.Fatalf("parallelism/completions = %v/%v, want 3/3", job.Spec.Parallelism, job.Spec.Completions)
	}
	group := job.Spec.Template.Spec.SchedulingGroup
	if group == nil || group.PodGroupName == nil || *group.PodGroupName != "job1-pg" {
		t.Fatalf("schedulingGroup = %+v, want podGroupName=job1-pg", group)
	}
	if len(job.ObjectMeta.Labels) != 0 {
		t.Fatalf("native job must not carry -gang-job-labels labels, got %v", job.ObjectMeta.Labels)
	}
}

func TestBuildGangSchedulingPodGroup(t *testing.T) {
	pg := buildGangSchedulingPodGroup("ns", "job1-pg", 3)

	if pg.Namespace != "ns" || pg.Name != "job1-pg" {
		t.Fatalf("PodGroup identity = %s/%s, want ns/job1-pg", pg.Namespace, pg.Name)
	}
	if pg.Spec.SchedulingPolicy.Gang == nil || pg.Spec.SchedulingPolicy.Gang.MinCount != 3 {
		t.Fatalf("schedulingPolicy.gang = %+v, want minCount=3", pg.Spec.SchedulingPolicy.Gang)
	}
	if pg.Spec.WorkloadRef != nil {
		t.Fatalf("standalone PodGroup must not reference a Workload, got %+v", pg.Spec.WorkloadRef)
	}
}

func TestValidateGangMechanism(t *testing.T) {
	tests := []struct {
		name      string
		requested string
		jobLabels string
		wantErr   string
	}{
		{
			name:      "job-labels default succeeds with no labels",
			requested: gangMechanismJobLabels,
		},
		{
			name:      "job-labels succeeds regardless of labels",
			requested: gangMechanismJobLabels,
			jobLabels: "kueue.x-k8s.io/queue-name=lq",
		},
		{
			name:      "native-api with empty labels succeeds",
			requested: gangMechanismNativeAPI,
		},
		{
			name:      "native-api fails when combined with non-empty gang-job-labels",
			requested: gangMechanismNativeAPI,
			jobLabels: "kueue.x-k8s.io/queue-name=lq",
			wantErr:   "gang-job-labels",
		},
		{
			name:      "unrecognized value is rejected",
			requested: "bogus",
			wantErr:   `invalid -gang-mechanism "bogus"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateGangMechanism(tt.requested, tt.jobLabels)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestGangFitsClusterCPU(t *testing.T) {
	// nodeWith lets a case constrain a specific resource dimension while
	// leaving the others abundant, so each test isolates the dimension it
	// means to exercise.
	nodeWith := func(cpu, pods, mem string) corev1.Node {
		return corev1.Node{
			Status: corev1.NodeStatus{
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse(cpu),
					corev1.ResourcePods:   resource.MustParse(pods),
					corev1.ResourceMemory: resource.MustParse(mem),
				},
			},
		}
	}
	// nodeWithCPU constrains only CPU, with abundant pod slots and memory.
	nodeWithCPU := func(cpu string) corev1.Node {
		return nodeWith(cpu, "1000000", "1000000Gi")
	}

	tests := []struct {
		name        string
		nodes       map[string]corev1.Node
		parallelism int
		cpuReq      string
		memReq      string
		wantCanFit  bool
	}{
		{
			name:        "cluster capacity exactly matches the gang's total request",
			nodes:       map[string]corev1.Node{"n1": nodeWithCPU("100")},
			parallelism: 1000,
			cpuReq:      "100m",
			memReq:      "1Mi",
			wantCanFit:  true,
		},
		{
			name:        "cluster capacity exceeds the gang's total request",
			nodes:       map[string]corev1.Node{"n1": nodeWithCPU("1000")},
			parallelism: 1000,
			cpuReq:      "100m",
			memReq:      "1Mi",
			wantCanFit:  true,
		},
		{
			name:        "cluster capacity is below the gang's total request",
			nodes:       map[string]corev1.Node{"n1": nodeWithCPU("50")},
			parallelism: 1000,
			cpuReq:      "100m",
			memReq:      "1Mi",
			wantCanFit:  false,
		},
		{
			name:        "capacity is summed across multiple nodes",
			nodes:       map[string]corev1.Node{"n1": nodeWithCPU("40"), "n2": nodeWithCPU("40")},
			parallelism: 1000,
			cpuReq:      "100m",
			memReq:      "1Mi",
			wantCanFit:  false,
		},
		{
			name:        "no nodes means no capacity",
			nodes:       map[string]corev1.Node{},
			parallelism: 1000,
			cpuReq:      "100m",
			memReq:      "1Mi",
			wantCanFit:  false,
		},
		{
			name:        "CPU and memory fit but pod slots do not",
			nodes:       map[string]corev1.Node{"n1": nodeWith("1000", "400", "1000000Gi"), "n2": nodeWith("1000", "400", "1000000Gi")},
			parallelism: 1000,
			cpuReq:      "100m",
			memReq:      "128Mi",
			wantCanFit:  false,
		},
		{
			name:        "CPU and pod slots fit but memory does not",
			nodes:       map[string]corev1.Node{"n1": nodeWith("1000", "1000000", "32Gi"), "n2": nodeWith("1000", "1000000", "32Gi")},
			parallelism: 1000,
			cpuReq:      "100m",
			memReq:      "128Mi",
			wantCanFit:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			canFit, _, _ := gangFitsClusterCPU(tt.nodes, tt.parallelism, tt.cpuReq, tt.memReq)
			if canFit != tt.wantCanFit {
				t.Fatalf("canFit = %v, want %v", canFit, tt.wantCanFit)
			}
		})
	}
}

func TestCheckNativeGangSchedulingAPI(t *testing.T) {
	t.Run("present", func(t *testing.T) {
		client := fakeclientset.NewClientset()
		client.Discovery().(*discoveryfake.FakeDiscovery).Resources = []*metav1.APIResourceList{
			{
				GroupVersion: schedulingV1beta1GroupVersion,
				APIResources: []metav1.APIResource{{Name: podGroupsResourceName}},
			},
		}
		if err := checkNativeGangSchedulingAPI(context.Background(), client); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("group version not served", func(t *testing.T) {
		client := fakeclientset.NewClientset()
		if err := checkNativeGangSchedulingAPI(context.Background(), client); err == nil {
			t.Fatal("expected error when scheduling.k8s.io/v1beta1 is not served")
		}
	})

	t.Run("group version served without a podgroups resource", func(t *testing.T) {
		client := fakeclientset.NewClientset()
		client.Discovery().(*discoveryfake.FakeDiscovery).Resources = []*metav1.APIResourceList{
			{
				GroupVersion: schedulingV1beta1GroupVersion,
				APIResources: []metav1.APIResource{{Name: "workloads"}},
			},
		}
		if err := checkNativeGangSchedulingAPI(context.Background(), client); err == nil {
			t.Fatal("expected error when podgroups is not listed")
		}
	})

	t.Run("non-NotFound discovery error fails closed", func(t *testing.T) {
		client := fakeclientset.NewClientset()
		client.PrependReactor("get", "resource", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("etcdserver: request timed out")
		})
		err := checkNativeGangSchedulingAPI(context.Background(), client)
		if err == nil || !strings.Contains(err.Error(), "failed to discover") {
			t.Fatalf("expected fail-closed discovery error, got %v", err)
		}
	})
}
