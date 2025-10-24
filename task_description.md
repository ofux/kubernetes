# Node Affinity Evaluator

## Brief Overview
Evaluates whether nodes match pod affinity requirements based on label selectors, field selectors, and node selector terms.

## Available Dependencies
- k8s.io/api: v0.0.0
- k8s.io/apimachinery: v0.0.0
- k8s.io/client-go: v0.0.0
- k8s.io/klog/v2: v2.130.1
- k8s.io/utils: v0.0.0-20250604170112-4c0f3b243397
- github.com/google/go-cmp: v0.7.0
- github.com/stretchr/testify: v1.11.1

## Core Requirements

### Node Selector Evaluation

#### Term Matching Logic
- NodeSelectorTerms are ORed: any single term matching results in overall match
- Within a term, MatchExpressions and MatchFields are ANDed: both must match
- Empty or nil NodeSelectorTerms match nothing

#### Label Match Expressions
Supported operators:
- In: node label value must be in the provided value list
- NotIn: node label value must not be in the provided value list
- Exists: node must have the label key (values ignored)
  - Validation should ensure values list is empty with error message: "values set must be empty for exists and does not exist"
  - This validation must be performed during construction, not during matching
- DoesNotExist: node must not have the label key (values ignored)
  - Validation should ensure values list is empty with error message: "values set must be empty for exists and does not exist"
  - This validation must be performed during construction, not during matching
- Gt: node label value must be greater than the provided value (string comparison)
- Lt: node label value must be less than the provided value (string comparison)

#### Field Match Expressions
- Support only metadata.name field
- Supported operators: In, NotIn
- In and NotIn operators require exactly one value in the values array
  - Validation should check the length of the values array
- Multiple field requirements within a term are ANDed

### Preferred Scheduling Terms

#### Scoring Behavior
- Each preferred term has a weight (1-100)
- Terms with weight 0 are ignored during parsing
- Score is sum of weights for all matching terms
- Non-matching terms contribute 0 to the score
- When constructing error paths for preferred terms, include the "preference" field in the path

### Required Node Affinity

#### Combined Evaluation
- Pod's nodeSelector (label map) and nodeAffinity selector are both evaluated
- Both must match for overall match success
- Missing nodeSelector or nodeAffinity is treated as matching all nodes

### Error Handling

#### Parse Errors
- Invalid label keys or values return parse errors
- Invalid operators return "not supported" errors
- Field selector with multiple values returns "must have one element" error
- Errors include field path for precise location identification
  - Use the field.Path parameter passed to constructor functions to build error paths
  - Validation functions from apimachinery/pkg/util/validation can be used to validate label keys and values
- Multiple validation errors should be collected and aggregated together
  - All validation errors from all terms should be collected before returning
  - Use aggregation to combine multiple errors into a single error response

#### Lazy Error Mode
- Parse errors reported only when no terms match
- If any term matches successfully, errors are suppressed
- Enables backwards compatibility for pods with partially invalid selectors
- Implementation note: Store parse errors during construction and return them during matching if no terms succeed
