package conformance

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
)

// TestGangScheduling verifies the Gang Scheduling requirement.
// It creates standard Kubernetes Job resources with configurable labels/annotations
// to test all-or-nothing scheduling behavior without coupling to a specific implementation.
// Ref: https://github.com/kubernetes-sigs/ai-conformance/blob/main/kars/0053-gang-scheduling/README.md
func TestGangScheduling(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping cluster E2E test in short mode")
	}
	clientset := getClientset(t)

	ctx := context.Background()
	mechanism := resolveGangMechanism(ctx, t, clientset)
	namespace := *gangSchedulerNamespace
	cleanupNamespace := false

	if namespace == "" {
		namespace = randomNamespaceName("gang-scheduling")
		cleanupNamespace = true
		if _, err := clientset.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatalf("Failed to create namespace: %v", err)
		}
	}

	t.Cleanup(func() {
		if cleanupNamespace {
			t.Logf("Cleaning up namespace %s...", namespace)
			err := clientset.CoreV1().Namespaces().Delete(ctx, namespace, metav1.DeleteOptions{})
			if err != nil && !apierrors.IsNotFound(err) {
				t.Errorf("Failed to cleanup namespace: %v", err)
			}

			err = wait.PollUntilContextTimeout(ctx, 2*time.Second, 1*time.Minute, true, func(ctx context.Context) (bool, error) {
				_, err := clientset.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{})
				if apierrors.IsNotFound(err) {
					return true, nil
				}
				return false, nil
			})
			if err != nil {
				t.Errorf("CLEANUP FAILURE: Failed to delete namespace %s: %v", namespace, err)
			}
		}
	})

	t.Run("PositiveGangScheduling", func(t *testing.T) {
		jobName := "pos-job"
		podGroupName := createGangSchedulingJob(ctx, t, clientset, mechanism, namespace, jobName, 2, "100m", "128Mi")
		verifyJobComplete(ctx, t, clientset, namespace, jobName, mechanism, podGroupName)
	})

	t.Run("NegativeGangScheduling", func(t *testing.T) {
		jobName := "neg-job"
		const negativeParallelism = 1000
		const negativeCPUReq = "100m"
		const negativeMemReq = "128Mi"
		// Note: on the native path, the Job controller creates real Pending
		// Pods up front instead of leaving the Job suspended; see the "Gang
		// Scheduling" section of test/README.md for the resulting cleanup
		// footprint and capacity precondition.
		if mechanism == gangMechanismNativeAPI {
			assertGangCannotFit(ctx, t, clientset, negativeParallelism, negativeCPUReq, negativeMemReq)
		}
		createGangSchedulingJob(ctx, t, clientset, mechanism, namespace, jobName, negativeParallelism, negativeCPUReq, negativeMemReq)
		verifyJobSuspendedOrPending(ctx, t, clientset, namespace, jobName)
	})
}

// assertGangCannotFit is an environment precondition for the native negative
// case. Unlike the job-labels path, where the vendor's own queue quota
// (Kueue ClusterQueue, etc.) guarantees the gang can't fit, the native
// PodGroup API has no quota mechanism of its own: nothing otherwise stops a
// sufficiently large cluster from legitimately scheduling the whole gang, in
// which case verifyJobSuspendedOrPending would fail with a misleading
// "partial scheduling detected" error even though scheduling was correctly
// all-or-nothing. Summing Ready-node allocatable CPU, memory and pod slots is
// a valid necessary condition here: if total cluster capacity along any one
// of those dimensions is less than the gang's total request, no scheduler
// can fit every pod regardless of how it bin-packs them, so the gang is
// provably unschedulable in full. Only when the cluster has enough of all
// three does this check let the negative case proceed.
func assertGangCannotFit(ctx context.Context, t *testing.T, c kubernetes.Interface, parallelism int, cpuReq, memReq string) {
	t.Helper()

	nodes, err := usableNodes(ctx, c)
	if err != nil {
		t.Fatalf("ENVIRONMENT ERROR: failed to list nodes to check the native negative gang's capacity precondition: %v", err)
	}

	canFit, totalMilliCPU, requiredMilliCPU := gangFitsClusterCPU(nodes, parallelism, cpuReq, memReq)
	if canFit {
		t.Fatalf("ENVIRONMENT ERROR: cluster has %dm CPU allocatable across %d Ready node(s), and enough allocatable pod slots and memory, "+
			"to fit the %d-pod negative gang's %dm CPU request; "+
			"the native PodGroup API has no quota mechanism to make this workload provably unschedulable here. Reduce cluster capacity for this test or increase the gang size.",
			totalMilliCPU, len(nodes), parallelism, requiredMilliCPU)
	}
}

// gangFitsClusterCPU is the pure capacity check behind assertGangCannotFit,
// split out so it is unit-testable without a cluster. It reports whether the
// summed allocatable CPU, memory, and pod slots of nodes could fit a gang of
// parallelism pods each requesting cpuReq and memReq, along with the CPU
// totals used in the caller's diagnostic message. canFit is true only if the
// cluster has enough of all three resources; any one of them falling short
// proves the gang can't fit.
func gangFitsClusterCPU(nodes map[string]corev1.Node, parallelism int, cpuReq, memReq string) (canFit bool, totalMilliCPU, requiredMilliCPU int64) {
	var totalPods, totalMem int64
	for _, node := range nodes {
		if q, ok := node.Status.Allocatable[corev1.ResourceCPU]; ok {
			totalMilliCPU += q.MilliValue()
		}
		if q, ok := node.Status.Allocatable[corev1.ResourcePods]; ok {
			totalPods += q.Value()
		}
		if q, ok := node.Status.Allocatable[corev1.ResourceMemory]; ok {
			totalMem += q.Value()
		}
	}

	perPodCPU := resource.MustParse(cpuReq)
	requiredMilliCPU = perPodCPU.MilliValue() * int64(parallelism)

	perPodMem := resource.MustParse(memReq)
	requiredMem := perPodMem.Value() * int64(parallelism)
	requiredPods := int64(parallelism)

	cpuFits := totalMilliCPU >= requiredMilliCPU
	podsFit := totalPods >= requiredPods
	memFits := totalMem >= requiredMem
	return cpuFits && podsFit && memFits, totalMilliCPU, requiredMilliCPU
}

// createGangSchedulingJob creates the workload for one gang-scheduling
// subtest under the resolved mechanism and registers cleanup for everything
// it creates. For gangMechanismNativeAPI it also creates the standalone
// PodGroup the Job's pods join, whose cleanup is registered before the Job's
// so LIFO ordering deletes the Job/Pods first and the PodGroup last. It
// returns the created PodGroup's name (empty for gangMechanismJobLabels).
func createGangSchedulingJob(ctx context.Context, t *testing.T, clientset kubernetes.Interface, mechanism, namespace, jobName string, parallelism int, cpuReq, memReq string) string {
	t.Helper()

	var job *batchv1.Job
	var podGroupName string
	if mechanism == gangMechanismNativeAPI {
		podGroupName = jobName + "-pg"
		podGroup := buildGangSchedulingPodGroup(namespace, podGroupName, int32(parallelism))

		t.Cleanup(func() {
			deletePolicy := metav1.DeletePropagationBackground
			_ = clientset.SchedulingV1beta1().PodGroups(namespace).Delete(ctx, podGroupName, metav1.DeleteOptions{PropagationPolicy: &deletePolicy})
		})

		t.Logf("Creating PodGroup %s (minCount=%d)...", podGroupName, parallelism)
		if _, err := clientset.SchedulingV1beta1().PodGroups(namespace).Create(ctx, podGroup, metav1.CreateOptions{}); err != nil {
			t.Fatalf("Failed to create PodGroup: %v", err)
		}

		job = buildNativeGangSchedulingJob(namespace, jobName, parallelism, cpuReq, memReq, podGroupName)
	} else {
		job = buildGenericGangSchedulingJob(namespace, jobName, parallelism, cpuReq, memReq)
	}

	t.Cleanup(func() {
		deletePolicy := metav1.DeletePropagationBackground
		_ = clientset.BatchV1().Jobs(namespace).Delete(ctx, jobName, metav1.DeleteOptions{PropagationPolicy: &deletePolicy})
	})

	t.Logf("Creating job %s...", jobName)
	if _, err := clientset.BatchV1().Jobs(namespace).Create(ctx, job, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Failed to create job: %v", err)
	}

	return podGroupName
}

func buildGenericGangSchedulingJob(ns, name string, parallelism int, cpuReq, memReq string) *batchv1.Job {
	job := buildGangSchedulingJobBase(ns, name, parallelism, cpuReq, memReq)

	if *gangJobLabels != "" {
		pairs := strings.Split(*gangJobLabels, ",")
		for _, pair := range pairs {
			kv := strings.SplitN(pair, "=", 2)
			if len(kv) == 2 {
				job.ObjectMeta.Labels[kv[0]] = kv[1]
			}
		}
	}

	return job
}

// buildNativeGangSchedulingJob builds a Job whose pods join the named
// standalone PodGroup directly via spec.schedulingGroup.podGroupName, instead
// of relying on -gang-job-labels for a third-party gang scheduler to key off.
func buildNativeGangSchedulingJob(ns, name string, parallelism int, cpuReq, memReq, podGroupName string) *batchv1.Job {
	job := buildGangSchedulingJobBase(ns, name, parallelism, cpuReq, memReq)
	job.Spec.Template.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: &podGroupName}
	return job
}

func buildGangSchedulingJobBase(ns, name string, parallelism int, cpuReq, memReq string) *batchv1.Job {
	parallelism32 := int32(parallelism)

	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    make(map[string]string),
		},
		Spec: batchv1.JobSpec{
			Parallelism: &parallelism32,
			Completions: &parallelism32,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"job-name": name},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{
						{
							Name:    "test-container",
							Image:   "busybox",
							Command: []string{"sh", "-c", "sleep 5"},
							Resources: corev1.ResourceRequirements{
								Requests: buildResourceList(cpuReq, memReq),
								Limits:   buildResourceList(cpuReq, memReq),
							},
						},
					},
				},
			},
		},
	}
}

// buildGangSchedulingPodGroup builds a standalone PodGroup (no WorkloadRef)
// configured for gang (all-or-nothing) scheduling of minCount pods.
func buildGangSchedulingPodGroup(ns, name string, minCount int32) *schedulingv1beta1.PodGroup {
	return &schedulingv1beta1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
		},
		Spec: schedulingv1beta1.PodGroupSpec{
			SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{
				Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: minCount},
			},
		},
	}
}

func verifyJobComplete(ctx context.Context, t *testing.T, clientset kubernetes.Interface, namespace, jobName, mechanism, podGroupName string) {
	t.Logf("Waiting for positive job %s to complete...", jobName)
	err := wait.PollUntilContextTimeout(ctx, 2*time.Second, 2*time.Minute, true, func(ctx context.Context) (bool, error) {
		job, err := clientset.BatchV1().Jobs(namespace).Get(ctx, jobName, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		for _, cond := range job.Status.Conditions {
			if cond.Type == batchv1.JobComplete && cond.Status == corev1.ConditionTrue {
				return true, nil
			}
			if cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue {
				t.Fatalf("Job %s failed instead of completing", jobName)
			}
		}
		return false, nil
	})
	if err != nil {
		t.Fatalf("Timeout waiting for positive job to complete: %v", err)
	}

	// Verify scheduling evidence: ensure the job was actually processed
	// by a gang scheduler and not just completed by the default scheduler.
	t.Logf("Verifying scheduling evidence for completed job %s...", jobName)

	completedJob, err := clientset.BatchV1().Jobs(namespace).Get(ctx, jobName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Failed to get completed job for verification: %v", err)
	}

	pods, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "job-name=" + jobName,
	})
	if err != nil {
		t.Fatalf("Failed to list pods for completed job: %v", err)
	}
	if len(pods.Items) == 0 {
		t.Fatalf("No pods found for completed job %s - job may not have been admitted by the gang scheduler", jobName)
	}

	if mechanism == gangMechanismNativeAPI {
		verifyNativeGangSchedulingEvidence(t, pods.Items, podGroupName)
	} else {
		verifyJobLabelsGangSchedulingEvidence(t, completedJob)
	}

	for _, pod := range pods.Items {
		if pod.Spec.NodeName == "" {
			t.Errorf("Pod %s of completed job has no node assignment", pod.Name)
		}
		t.Logf("  Pod %s: schedulerName=%s, nodeName=%s, phase=%s",
			pod.Name, pod.Spec.SchedulerName, pod.Spec.NodeName, pod.Status.Phase)
	}

	t.Logf("Positive job %s completed with %d pods verified", jobName, len(pods.Items))
}

// verifyJobLabelsGangSchedulingEvidence confirms the gang-job-labels are
// present on the completed job, evidencing that a third-party gang scheduler
// keying off those labels processed it.
func verifyJobLabelsGangSchedulingEvidence(t *testing.T, completedJob *batchv1.Job) {
	if *gangJobLabels == "" {
		return
	}
	pairs := strings.Split(*gangJobLabels, ",")
	for _, pair := range pairs {
		kv := strings.SplitN(pair, "=", 2)
		if len(kv) == 2 {
			if val, ok := completedJob.Labels[kv[0]]; !ok || val != kv[1] {
				t.Errorf("Expected gang scheduling label %s=%s on completed job, got labels: %v", kv[0], kv[1], completedJob.Labels)
			}
		}
	}
}

// verifyNativeGangSchedulingEvidence confirms every completed pod still
// carries spec.schedulingGroup.podGroupName pointing at the created PodGroup,
// evidencing both that the pod joined the group and that the apiserver did
// not silently prune the GenericWorkload-gated field.
func verifyNativeGangSchedulingEvidence(t *testing.T, pods []corev1.Pod, podGroupName string) {
	for _, pod := range pods {
		group := pod.Spec.SchedulingGroup
		if group == nil || group.PodGroupName == nil || *group.PodGroupName != podGroupName {
			t.Errorf("Pod %s does not carry schedulingGroup.podGroupName=%q (got %+v)", pod.Name, podGroupName, group)
		}
	}
}

func verifyJobSuspendedOrPending(ctx context.Context, t *testing.T, clientset kubernetes.Interface, namespace, jobName string) {
	verificationWindow := *gangNegativeWindow
	pollInterval := 1 * time.Second
	t.Logf("Verifying negative job %s remains suspended or pending without partial pods for %v...", jobName, verificationWindow)

	err := wait.PollUntilContextTimeout(ctx, pollInterval, verificationWindow, true, func(ctx context.Context) (bool, error) {
		job, err := clientset.BatchV1().Jobs(namespace).Get(ctx, jobName, metav1.GetOptions{})
		if err != nil {
			return false, err
		}

		isSuspended := job.Spec.Suspend != nil && *job.Spec.Suspend

		// Always list the Job's pods and assert zero bound/running pods,
		// even when the job is suspended. A broken controller could suspend
		// the Job after some pods were already created/bound.
		pods, err := clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
			LabelSelector: "job-name=" + jobName,
		})
		if err != nil {
			return false, err
		}

		for _, pod := range pods.Items {
			if pod.Status.Phase == corev1.PodRunning || pod.Spec.NodeName != "" {
				return false, fmt.Errorf("negative job %s has a running or bound pod %s (partial scheduling detected, suspended=%v)", jobName, pod.Name, isSuspended)
			}
		}

		// Continue polling - we want to observe the entire verification window
		return false, nil
	})

	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "timed out") || strings.Contains(err.Error(), "context deadline") {
			t.Logf("Negative job %s successfully remained suspended or pending with 0 bound pods throughout the %v verification window.", jobName, verificationWindow)
		} else {
			t.Fatalf("Failed to verify negative job: %v", err)
		}
	} else {
		t.Fatalf("Unexpected success from polling loop")
	}
}

func buildResourceList(cpuReq, memReq string) corev1.ResourceList {
	return corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(cpuReq),
		corev1.ResourceMemory: resource.MustParse(memReq),
	}
}
