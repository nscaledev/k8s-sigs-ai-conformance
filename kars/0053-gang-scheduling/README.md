# KAR-0053: Gang Scheduling

## Description

The platform must allow for the installation and successful operation of at least one gang scheduling solution that ensures all-or-nothing scheduling for distributed AI workloads (e.g. Kueue, Volcano, etc.) To be conformant, the vendor must demonstrate that their platform can successfully run at least one such solution.

## Motivation

Distributed AI workloads such as multi-node training jobs require all of their component pods to be scheduled simultaneously. If only some pods in a group are scheduled while others remain pending, the running pods waste expensive accelerator resources while waiting for the rest. Gang scheduling ensures that either all pods in a job are placed at once, or none are, preventing resource deadlocks and wasted capacity.

This is especially critical for large-scale training jobs that may require dozens or hundreds of coordinated pods across multiple nodes with accelerators.

Vendors may satisfy this requirement with a third-party gang scheduling solution (e.g. Kueue, Volcano) or, starting with Kubernetes 1.37, with the native, in-tree `scheduling.k8s.io/v1beta1` `PodGroup` API (Beta, gated by the `GenericWorkload` feature gate), which lets a Pod join a standalone `PodGroup` directly via `spec.schedulingGroup.podGroupName` and has the kube-scheduler apply gang (all-or-nothing) semantics natively. The native path is an optional alternative alongside the third-party path, not a replacement for it: this KAR's graduation criteria already has "Kubernetes core APIs must be GA" checked, and `scheduling.k8s.io/v1beta1` is Beta, not GA, so the third-party path remains available and unchanged.

## Graduation Criteria

**SHOULD**
- [x] Describe how users can test it for self-attestation with scripts, documentation, etc
- [ ] Starting v1.37, new SHOULDs must include proposed automated tests in the automated tests section below

**MUST**
- [ ] Starting v1.37, new MUSTs must include automated tests that have been added to the AI conformance test suite
- [x] Demonstrate at least two real-world usage of SHOULD before graduating to MUST
- [x] Kubernetes core APIs must be GA

## Test Plan

### How We Might Test It

Install a gang scheduling solution (e.g. Kueue or Volcano) on the cluster. Submit a distributed AI workload that requires multiple pods to be co-scheduled. Verify that all pods are scheduled simultaneously and the workload completes successfully. Then submit a workload that requests more resources than available and verify that no partial scheduling occurs — all pods should remain pending until sufficient resources are available.

### Automated Tests

The test verifies that a gang scheduling solution running on the platform enforces all-or-nothing scheduling for a multi-pod workload.

1. **Positive case**: Submit a workload requiring N co-scheduled pods to a cluster with sufficient resources. Verify that all N pods reach `Running` and the workload completes successfully.

2. **Negative case**: Submit a workload requiring N co-scheduled pods to a cluster with capacity for fewer than N. Verify that no pods reach `Running` within a configurable wait period, confirming no partial scheduling occurs.

3. **Cleanup**: Delete the test workload and verify resources are released.

By default (`-gang-mechanism=job-labels`), the workload is a plain `batch/v1.Job` with vendor-configurable labels (`-gang-job-labels`) in a vendor-preconfigured namespace (`-gang-scheduler-namespace`), mediated by whichever third-party gang scheduler the vendor installed. Passing the explicit `-gang-mechanism=native-api` flag instead exercises the native `scheduling.k8s.io/v1beta1` `PodGroup` API: the test creates a standalone `PodGroup` with a gang scheduling policy and a Job whose pods join it via `spec.schedulingGroup.podGroupName`, and fails with an environment error if the API is not discoverable. See the "Gang Scheduling" section of `test/README.md` for the native path's resource footprint and capacity precondition.

## Implementation History

2026-03-12: KAR created

2026-09-17: Added the native `scheduling.k8s.io/v1beta1` `PodGroup` API (Kubernetes 1.37+, `GenericWorkload` feature gate) as an explicit-opt-in alternative mechanism alongside the existing third-party (Kueue/Volcano/etc.) path, via a new `-gang-mechanism` flag.

## Related KARs

<!--
List KARS that are related. This is in case of additional requirements that come up after a KAR has already graduated to "implemented"
-->
