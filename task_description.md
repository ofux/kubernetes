# Pod QoS Class Computation

## Brief Overview
Computes the Quality of Service (QoS) class for Kubernetes Pods based on CPU and Memory resource requests and limits across containers.

## Available Dependencies
- k8s.io/api/core/v1: v0.0.0
- k8s.io/apimachinery/pkg/api/resource: v0.0.0
- k8s.io/apimachinery/pkg/util/sets: v0.0.0

## Core Requirements

### QoS Class Determination
Three QoS classes exist: BestEffort, Burstable, Guaranteed.

**BestEffort**: No CPU or Memory requests or limits specified across all containers.

**Guaranteed**: All containers must specify both CPU and Memory limits, and requests must equal limits for both resources.

**Burstable**: All other cases.

### Resource Scope
- Only CPU and Memory resources determine QoS class
- Other resource types are ignored
- Zero-value resources are treated as unspecified

### Container Types
- Regular containers (Spec.Containers) and init containers (Spec.InitContainers) are evaluated
- Ephemeral containers are not considered
- Pod-level resources (Spec.Resources) are evaluated if present, taking precedence over container-level resources

### Cached QoS
- If Pod.Status.QOSClass is set, return that value without computation
- If empty, compute from Pod.Spec

### Resource Aggregation
- When computing Guaranteed status, all containers must have both CPU and Memory limits
- Requests and limits are aggregated across containers
- For Guaranteed class, aggregated requests must equal aggregated limits for each resource type
